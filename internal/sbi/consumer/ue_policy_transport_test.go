package consumer

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/pkg/factory"
	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/pcf/UEPolCtrl"
)

const (
	uePolicyPeerRefused     = "refused"
	uePolicyPeerGoAway      = "goaway"
	uePolicyPeerUnavailable = "unavailable"
	uePolicyPeerEarlyGoAway = "early-goaway"
	uePolicyPeerOK          = "ok"
)

type uePolicyFrameRequest struct {
	method, path, authorization string
	body                        []byte
}

// Unlike an HTTP Handler, the peer observes HEADERS even for rejected streams.
// Keep accepting connections so a retry on another connection is observed too.
// Shutdown closes the listener first, joins its accept loop, then closes and
// joins every accepted connection, including incomplete prefaces/requests.
type uePolicyFramePeer struct {
	t           *testing.T
	listener    net.Listener
	mode        string
	connections atomic.Int32
	headers     atomic.Int32
	complete    atomic.Int32
	requests    chan uePolicyFrameRequest
	accepted    chan struct{}
	mu          sync.Mutex
	conns       []net.Conn
	workers     sync.WaitGroup
	once        sync.Once
}

func newUePolicyFramePeer(t *testing.T, mode string) *uePolicyFramePeer {
	t.Helper()
	listenConfig := &net.ListenConfig{}
	listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &uePolicyFramePeer{
		t: t, listener: listener, mode: mode,
		requests: make(chan uePolicyFrameRequest, 32), accepted: make(chan struct{}),
	}
	go func() {
		defer close(p.accepted)
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			p.connections.Add(1)
			p.mu.Lock()
			p.conns = append(p.conns, conn)
			p.mu.Unlock()
			p.workers.Add(1)
			go func() { defer p.workers.Done(); defer closeUePolicySocket(conn); p.serve(conn) }()
		}
	}()
	t.Cleanup(p.close)
	return p
}
func (p *uePolicyFramePeer) root() string { return "http://" + p.listener.Addr().String() }

func (p *uePolicyFramePeer) takeRequest() uePolicyFrameRequest {
	p.t.Helper()
	select {
	case request := <-p.requests:
		return request
	default:
		p.t.Fatal("expected buffered frame request after joining peer workers")
		return uePolicyFrameRequest{}
	}
}

func (p *uePolicyFramePeer) close() {
	p.once.Do(func() {
		closeUePolicySocket(p.listener)
		ctx, cancel := context.WithTimeout(context.Background(), testDeadline)
		defer cancel()
		select {
		case <-p.accepted:
		case <-ctx.Done():
			p.t.Error("frame accept loop did not exit")
			return
		}
		p.mu.Lock()
		for _, conn := range p.conns {
			closeUePolicySocket(conn)
		}
		p.mu.Unlock()
		joined := make(chan struct{})
		go func() { p.workers.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-ctx.Done():
			p.t.Error("frame connection workers did not exit")
		}
	})
}

func (p *uePolicyFramePeer) serve(conn net.Conn) {
	if err := conn.SetDeadline(time.Now().Add(2 * testDeadline)); err != nil {
		p.t.Errorf("peer deadline: %v", err)
		return
	}
	if p.mode == uePolicyPeerUnavailable {
		return
	} // No HTTP request can have been processed.
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return
	}
	if string(preface) != http2.ClientPreface {
		p.t.Error("invalid HTTP/2 preface")
		return
	}
	f := http2.NewFramer(conn, conn)
	f.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := f.WriteSettings(); err != nil {
		return
	}
	if p.mode == uePolicyPeerEarlyGoAway {
		if err := f.WriteGoAway(0, http2.ErrCodeNo, nil); err != nil {
			return
		}
	}
	streams := make(map[uint32]uePolicyFrameRequest)
	for {
		frame, err := f.ReadFrame()
		if err != nil {
			return
		}
		switch v := frame.(type) {
		case *http2.SettingsFrame:
			if !v.IsAck() {
				if err = f.WriteSettingsAck(); err != nil {
					return
				}
			}
		case *http2.PingFrame:
			if !v.Flags.Has(http2.FlagPingAck) {
				if err = f.WritePing(true, v.Data); err != nil {
					return
				}
			}
		case *http2.MetaHeadersFrame:
			p.headers.Add(1)
			r := uePolicyFrameRequest{method: v.PseudoValue("method"), path: v.PseudoValue("path")}
			for _, h := range v.Fields {
				if h.Name == "authorization" {
					r.authorization = h.Value
				}
			}
			streams[v.StreamID] = r
			if v.StreamEnded() {
				if !p.finish(f, v.StreamID, r) {
					return
				}
			}
		case *http2.DataFrame:
			r := streams[v.StreamID]
			r.body = append(r.body, v.Data()...)
			streams[v.StreamID] = r
			if v.StreamEnded() {
				if !p.finish(f, v.StreamID, r) {
					return
				}
			}
		}
	}
}

func (p *uePolicyFramePeer) finish(f *http2.Framer, id uint32, r uePolicyFrameRequest) bool {
	p.complete.Add(1)
	select {
	case p.requests <- r:
	default:
		p.t.Error("unexpected frame request overflow")
		return false
	}
	switch p.mode {
	case uePolicyPeerRefused:
		return f.WriteRSTStream(id, http2.ErrCodeRefusedStream) == nil
	case uePolicyPeerGoAway:
		return f.WriteGoAway(0, http2.ErrCodeNo, nil) == nil
	case uePolicyPeerEarlyGoAway:
		return true
	}
	status, body := "201", `{"suppFeat":"0"}`
	if r.path == uePolicyTestTokenPath {
		status = "200"
		body = `{"access_token":"frame-token","token_type":"Bearer","expires_in":60}`
	}
	if r.method == http.MethodDelete {
		status = "204"
		body = ""
	}
	var block bytes.Buffer
	enc := hpack.NewEncoder(&block)
	for _, h := range []hpack.HeaderField{
		{Name: ":status", Value: status},
		{Name: "content-type", Value: "application/json"},
		{Name: "location", Value: p.root() + uePolicyTestCollection + "/frame-association"},
	} {
		if err := enc.WriteField(h); err != nil {
			return false
		}
	}
	if err := f.WriteHeaders(http2.HeadersFrameParam{
		StreamID: id, BlockFragment: block.Bytes(), EndHeaders: true,
		EndStream: body == "",
	}); err != nil {
		return false
	}
	return body == "" || f.WriteData(id, true, []byte(body)) == nil
}

func TestUePolicyTransportNoReplay(t *testing.T) {
	for _, mode := range []string{
		uePolicyPeerRefused, uePolicyPeerGoAway, uePolicyPeerUnavailable, uePolicyPeerEarlyGoAway,
	} {
		for _, operation := range []string{"create", "delete", uePolicyTokenStage} {
			t.Run(mode+"/"+operation, func(t *testing.T) {
				peer := newUePolicyFramePeer(t, mode)
				self := newTestAmfContext()
				self.NrfUri = peer.root()
				c := newTestConsumer(t, self)
				c.Config().Configuration.Ursp = &factory.Ursp{Enabled: true}
				c.Context().OAuth2Required.Store(operation == uePolicyTokenStage)
				pcf := amf_context.UePolicyPCF{NFInstanceID: uePolicyTestPCFID, APIRoot: peer.root()}
				ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
				defer cancel()
				if operation == "delete" {
					out := c.UEPolicyControlDelete(ctx, pcf, uePolicyAssociationRef(pcf, "a"))
					require.Error(t, out.Err)
					require.Equal(t, UePolicyDeleteUnconfirmed, out.Outcome)
					require.Equal(t, amf_context.UePolicyDeleteRetry, out.ContextResult())
				} else {
					out := c.UEPolicyControlCreate(ctx, pcf, uePolicyAssociationRequest(t))
					require.Error(t, out.Err)
					want := amf_context.UePolicyCreateUncertain
					if operation == uePolicyTokenStage {
						want = amf_context.UePolicyCreateFailed
					} // PCF was never called.
					require.Equal(t, want, out.Result.Outcome)
					require.Empty(t, out.Result.Association)
				}
				peer.close() // Observe and join all accepted connections before counting.
				require.EqualValues(t, 1, peer.connections.Load(), "transport must not redial/replay")
				if mode == uePolicyPeerRefused || mode == uePolicyPeerGoAway {
					require.EqualValues(t, 1, peer.headers.Load())
					require.EqualValues(t, 1, peer.complete.Load())
					r := peer.takeRequest()
					if operation == "delete" {
						require.Equal(t, http.MethodDelete, r.method)
					} else {
						require.Equal(t, http.MethodPost, r.method)
					}
					if operation == uePolicyTokenStage {
						require.Equal(t, uePolicyTestTokenPath, r.path)
					}
				} else {
					require.LessOrEqual(t, peer.headers.Load(), int32(1))
					require.LessOrEqual(t, peer.complete.Load(), int32(1))
				}
				t.Logf("connections=%d HEADERS=%d complete requests=%d",
					peer.connections.Load(), peer.headers.Load(), peer.complete.Load())
			})
		}
	}
}

func TestUePolicyTransportFrameSuccess(t *testing.T) {
	peer := newUePolicyFramePeer(t, uePolicyPeerOK)
	self := newTestAmfContext()
	self.NrfUri = peer.root()
	c := newTestConsumer(t, self)
	c.Config().Configuration.Ursp = &factory.Ursp{Enabled: true}
	c.Context().OAuth2Required.Store(true)
	pcf := amf_context.UePolicyPCF{NFInstanceID: uePolicyTestPCFID, APIRoot: peer.root()}
	created := c.UEPolicyControlCreate(t.Context(), pcf, uePolicyAssociationRequest(t))
	require.NoError(t, created.Err)
	deleted := c.UEPolicyControlDelete(t.Context(), pcf, created.Result.Association)
	require.NoError(t, deleted.Err)
	peer.close()
	require.EqualValues(t, 4, peer.connections.Load())
	require.EqualValues(t, 4, peer.headers.Load())
	for range 4 {
		r := peer.takeRequest()
		if r.path != uePolicyTestTokenPath {
			require.Equal(t, "Bearer frame-token", r.authorization)
		}
	}
}

func TestUePolicyTransportTLSAndSettings(t *testing.T) {
	for _, verify := range []bool{false, true} {
		t.Run(map[bool]string{false: "configured skip verify", true: "verify self signed fails"}[verify], func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.ProtoMajor != 2 {
					t.Error("HTTP/2 was not used")
				}
				if r.URL.Path == uePolicyTestTokenPath {
					w.Header().Set("Content-Type", "application/json")
					uePolicyWriteBody(t, w, []byte(`{"access_token":"tls-token","token_type":"Bearer","expires_in":60}`))
					return
				}
				require.Equal(t, "Bearer tls-token", r.Header.Get("Authorization"))
				if r.Method == http.MethodDelete {
					w.WriteHeader(204)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Location", "https://"+r.Host+uePolicyTestCollection+"/tls")
				w.WriteHeader(201)
				uePolicyWriteBody(t, w, []byte(uePolicyResponseWire))
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			t.Cleanup(server.Close)
			self := newTestAmfContext()
			self.NrfUri = server.URL
			c := newTestConsumer(t, self)
			cfg := c.Config()
			cfg.Configuration.Ursp = &factory.Ursp{Enabled: true}
			cfg.Configuration.Sbi = &factory.Sbi{Tls: &factory.Tls{Verify: verify}}
			idle, ping := 3*time.Second, 4*time.Second
			cfg.Configuration.ReadIdleTimeout = &idle
			cfg.Configuration.PingTimeout = &ping
			c.Context().OAuth2Required.Store(true)
			pcf := amf_context.UePolicyPCF{NFInstanceID: uePolicyTestPCFID, APIRoot: server.URL}
			client := c.getUePolicyClient(pcf.APIRoot)
			require.Equal(t, openapi.ClientTimeout, client.configuration.HTTPClient().Timeout)
			var metrics atomic.Int32
			client.configuration.Configuration.(*UEPolCtrl.Configuration).SetMetrics(
				func(_, _ string, _ int, _ float64) { metrics.Add(1) })
			created := c.UEPolicyControlCreate(t.Context(), pcf, uePolicyAssociationRequest(t))
			if verify {
				require.Error(t, created.Err)
				require.Equal(t, amf_context.UePolicyCreateFailed, created.Result.Outcome)
				require.Zero(t, calls.Load())
				return
			}
			require.NoError(t, created.Err)
			deleted := c.UEPolicyControlDelete(t.Context(), pcf, created.Result.Association)
			require.NoError(t, deleted.Err)
			require.EqualValues(t, 4, calls.Load())
			require.EqualValues(t, 2, metrics.Load())
		})
	}
}

// Regression test for the Go 1.27 panic. With Go 1.27 and x/net v0.55.0 (no
// http2legacy tag) a zero-value http2.Transport dereferences a nil
// *net/http.Transport in NewClientConn, so the first UE policy request crashed
// the caller. The single-attempt transport must keep using HTTP/2 with prior
// knowledge on a plain TCP connection (the frame peer rejects anything that
// does not start with the HTTP/2 client preface) and send the request once.
func TestUePolicyTransportPriorKnowledgeNoPanic(t *testing.T) {
	peer := newUePolicyFramePeer(t, uePolicyPeerOK)
	transport := &uePolicySingleAttemptTransport{readIdle: 3 * time.Second, ping: 4 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), testDeadline)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, peer.root()+uePolicyTestCollection,
		bytes.NewReader([]byte(`{}`)))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := roundTripNoPanic(t, transport, request)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, response.StatusCode)
	require.Equal(t, 2, response.ProtoMajor)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.JSONEq(t, `{"suppFeat":"0"}`, string(body))
	require.NoError(t, response.Body.Close())
	peer.close()
	require.EqualValues(t, 1, peer.connections.Load())
	require.EqualValues(t, 1, peer.headers.Load())
	r := peer.takeRequest()
	require.Equal(t, http.MethodPost, r.method)
	require.Equal(t, uePolicyTestCollection, r.path)
	require.JSONEq(t, `{}`, string(r.body))
}

// roundTripNoPanic sends request once and turns a panic inside the transport
// into a test failure instead of crashing the test binary. It returns the
// response directly (not through a closure) so that the caller owns and closes
// the body.
func roundTripNoPanic(t *testing.T, rt http.RoundTripper, request *http.Request) (*http.Response, error) {
	t.Helper()
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("RoundTrip panicked: %v", recovered)
		}
	}()
	return rt.RoundTrip(request)
}

func TestUePolicyHTTP2TransportSettings(t *testing.T) {
	transport, err := newUePolicyHTTP2Transport(3*time.Second, 4*time.Second)
	require.NoError(t, err)
	require.Equal(t, 3*time.Second, transport.ReadIdleTimeout)
	require.Equal(t, 4*time.Second, transport.PingTimeout)
	require.Nil(t, transport.TLSClientConfig, "TLS is negotiated by RoundTrip, not by this transport")
}

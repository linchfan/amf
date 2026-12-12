package consumer

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/net/http2"

	"github.com/free5gc/amf/pkg/factory"
	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/models"
)

// This client is private to Association Create/Delete and their token requests.
// Its settings mirror openapi.NewHttp2Client and AMF startup configuration.
// ClientConn.RoundTrip sends once; Transport.RoundTrip would enter the pool's
// automatic retry loop, including for bodyless DELETE and unusable connections.
func newUePolicyHTTPClient(cfg *factory.Config) *http.Client {
	return &http.Client{
		Timeout: openapi.ClientTimeout,
		Transport: otelhttp.NewTransport(&uePolicySingleAttemptTransport{
			verify: cfg.GetTLSVerify(), readIdle: cfg.GetReadIdleTimeout(), ping: cfg.GetPingTimeout(),
		}),
	}
}

type uePolicySingleAttemptTransport struct {
	verify   bool
	readIdle time.Duration
	ping     time.Duration
}

// Closing an operation socket is best effort; errors cannot undo a request.
func closeUePolicySocket(conn io.Closer) {
	//nolint:errcheck // Abort/cleanup may race cancellation or peer closure.
	_ = conn.Close()
}

func uePolicyTransportError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A socket deadline may fire just before the context timer is scheduled.
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return err
}

func (t *uePolicySingleAttemptTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// RoundTripper owns the request body, including failures before ClientConn.
	handedOff := false
	defer func() {
		if !handedOff && req.Body != nil {
			closeUePolicySocket(req.Body)
		}
	}()
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	port := req.URL.Port()
	switch req.URL.Scheme {
	case string(models.UriScheme_HTTPS):
		if port == "" {
			port = "443"
		}
	case "http":
		if port == "" {
			port = "80"
		}
	default:
		return nil, errors.New("unsupported UE policy transport scheme")
	}
	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(req.Context(), "tcp", net.JoinHostPort(req.URL.Hostname(), port))
	if err != nil {
		return nil, err
	}
	// NewClientConn writes the HTTP/2 preface without a context argument. The
	// socket deadline and AfterFunc cover that write, TLS and response body I/O.
	stop := context.AfterFunc(req.Context(), func() { closeUePolicySocket(conn) })
	cleanup := func() { stop(); closeUePolicySocket(conn) }
	if deadline, ok := req.Context().Deadline(); ok {
		if err = conn.SetDeadline(deadline); err != nil {
			cleanup()
			return nil, err
		}
	}
	wire := conn
	if req.URL.Scheme == string(models.UriScheme_HTTPS) {
		secure := tls.Client(conn, &tls.Config{
			InsecureSkipVerify: !t.verify, // #nosec G402 -- same explicit AMF setting as the SDK
			ServerName:         req.URL.Hostname(), NextProtos: []string{http2.NextProtoTLS},
		})
		if err = secure.HandshakeContext(req.Context()); err != nil {
			cleanup()
			return nil, uePolicyTransportError(req.Context(), err)
		}
		if secure.ConnectionState().NegotiatedProtocol != http2.NextProtoTLS {
			cleanup()
			return nil, errors.New("UE policy peer did not negotiate HTTP/2")
		}
		wire = secure
	}
	transport, err := newUePolicyHTTP2Transport(t.readIdle, t.ping)
	if err != nil {
		cleanup()
		return nil, err
	}
	cc, err := transport.NewClientConn(wire)
	if err != nil {
		cleanup()
		return nil, uePolicyTransportError(req.Context(), err)
	}
	handedOff = true
	response, err := cc.RoundTrip(req) // Exactly one invocation, never a pool retry.
	if err != nil {
		cleanup()
		closeUePolicySocket(cc)
		return nil, uePolicyTransportError(req.Context(), err)
	}
	response.Body = &uePolicyOperationBody{ReadCloser: response.Body, ctx: req.Context(), cleanup: func() {
		cleanup()
		closeUePolicySocket(cc)
	}}
	return response, nil
}

// newUePolicyHTTP2Transport returns an HTTP/2 transport whose NewClientConn
// accepts an already dialed connection: plain TCP for "http" (h2c with prior
// knowledge, RFC 9113 §3.3) or the negotiated TLS connection for "https".
//
// A zero-value http2.Transport must not be used for this. With Go 1.27 and
// golang.org/x/net v0.55.0 (build constraint "go1.27 && !http2legacy") the
// http2.Transport wraps a net/http.Transport, and NewClientConn dereferences
// that wrapped transport without initializing it first, so the first call
// panics with a nil pointer. ConfigureTransports links a fresh net/http
// Transport in both the wrapped and the legacy x/net implementation, so the
// same code works with Go 1.26.x and Go 1.27.x. The connection is still never
// put into a pool: ClientConn.RoundTrip sends the request exactly once.
func newUePolicyHTTP2Transport(readIdle, ping time.Duration) (*http2.Transport, error) {
	transport, err := http2.ConfigureTransports(&http.Transport{})
	if err != nil {
		return nil, err
	}
	transport.ReadIdleTimeout, transport.PingTimeout = readIdle, ping
	return transport, nil
}

type uePolicyOperationBody struct {
	io.ReadCloser
	ctx     context.Context
	cleanup func()
}

func (b *uePolicyOperationBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		return n, uePolicyTransportError(b.ctx, err)
	}
	return n, err
}

func (b *uePolicyOperationBody) Close() error {
	err := b.ReadCloser.Close()
	b.cleanup()
	return err
}

package callback

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/free5gc/openapi/models"
)

// TestNotifyN1N2TransferFailureLog checks what NotifyN1N2TransferFailure returns and logs when the AMF
// tells the SMF that an N1N2 message could not be delivered to the UE (free5gc/free5gc#1276).
//
// The Error line must contain the callback URI, the n1n2MsgDataUri, the cause and the original error,
// so that the log shows which callback failed, for which message and why.
func TestNotifyN1N2TransferFailureLog(t *testing.T) {
	// Values passed to the function; both must show up in the Error line.
	const (
		resource = "http://amf.example:8000/1"
		cause    = models.Amf_Comm_N1N2MessageTransferCause_UE_NOT_RESPONDING
	)

	testCases := []struct {
		name    string
		status  int    // status code the fake SMF returns; 0: nothing is listening on the callback URI
		wantErr string // part of the original error expected in the log; empty: the call must succeed
	}{
		// The SMF accepts the notification: returns true, logs nothing.
		{name: "204", status: http.StatusNoContent},
		// The callback URI has no handler on the SMF: returns false, logs one Error line.
		{name: "404", status: http.StatusNotFound, wantErr: "404"},
		// The SMF is temporarily unavailable: returns false, logs one Error line.
		{name: "503", status: http.StatusServiceUnavailable, wantErr: "503"},
		// The SMF cannot be reached, so there is no HTTP response: returns false, logs one Error line.
		{name: "connection failure", wantErr: "dial tcp"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Fake SMF: answers every callback with tc.status.
			smf := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == http.StatusNoContent {
					w.WriteHeader(tc.status)
					return
				}
				// The generated client decodes a 503 body as ProblemDetails. Without a JSON body it
				// reports a decoding error instead of the status code.
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(tc.status)
				_, err := w.Write([]byte(`{}`))
				assert.NoError(t, err)
			}))
			smf.Config.Protocols = new(http.Protocols)
			smf.Config.Protocols.SetUnencryptedHTTP2(true) // the SBI client uses h2c
			smf.Start()
			defer smf.Close()
			uri := smf.URL + "/failure-notify"
			if tc.status == 0 {
				// Close the server first, so that connecting to its port is refused.
				smf.Close()
			}

			// Replace the package logger with one that records its entries, and restore it afterwards.
			testLogger, hook := logrustest.NewNullLogger()
			prev := HttpLog
			HttpLog = logrus.NewEntry(testLogger)
			defer func() { HttpLog = prev }()

			ok := NotifyN1N2TransferFailure(uri, resource, cause)

			// Success: returns true and logs nothing.
			if tc.wantErr == "" {
				require.True(t, ok)
				require.Empty(t, hook.AllEntries())
				return
			}

			// Failure: returns false and logs exactly one single-line Error entry with all four fields.
			require.False(t, ok)
			require.Len(t, hook.AllEntries(), 1)
			entry := hook.LastEntry()
			require.Equal(t, logrus.ErrorLevel, entry.Level)
			require.NotContains(t, entry.Message, "\n")
			for _, want := range []string{uri, resource, string(cause), tc.wantErr} {
				require.Contains(t, entry.Message, want)
			}
		})
	}
}

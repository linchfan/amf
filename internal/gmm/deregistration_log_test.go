package gmm

import (
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/free5gc/amf/internal/context"
	"github.com/free5gc/openapi/models"
)

// Before ursp/docs-and-logs a failed SMF/PCF/UDM operation during
// deregistration was logged without its ProblemDetails or error.
func TestLogDeregistrationNFFailure(t *testing.T) {
	log, hook := logtest.NewNullLogger()
	ue := &context.AmfUe{GmmLog: logrus.NewEntry(log)}

	logDeregistrationNFFailure(ue, "AM policy association delete",
		&models.ProblemDetails{Status: 404, Cause: "CONTEXT_NOT_FOUND"}, errors.New("not printed"))
	entry := hook.LastEntry()
	require.Equal(t, logrus.WarnLevel, entry.Level)
	require.Contains(t, entry.Message, "AM policy association delete")
	require.Contains(t, entry.Message, "CONTEXT_NOT_FOUND")
	require.NotContains(t, entry.Message, "not printed")

	logDeregistrationNFFailure(ue, "SDM unsubscribe", nil, errors.New("dial tcp: connection refused"))
	require.Contains(t, hook.LastEntry().Message, "SDM unsubscribe failed Error[dial tcp: connection refused]")

	hook.Reset()
	logDeregistrationNFFailure(ue, "UECM purge", nil, nil)
	require.Empty(t, hook.AllEntries())
}

package uepolicy

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/internal/sbi/consumer"
	"github.com/free5gc/openapi/models"
)

// A consumer panic (for example the Go 1.27 x/net/http2 NewClientConn nil
// pointer panic) must not terminate the AMF. The coordinator recovers it, maps
// it to the outcome of the step in flight and keeps the single worker alive so
// that another UE is still served afterwards.
func TestUePolicyCoordinatorConsumerPanicIsRecovered(t *testing.T) {
	for _, phase := range []string{testDiscovery, testCreate, testCleanup} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var panics atomic.Int32
				boom := func() bool { return panics.Add(1) == 1 }
				api := &fakeConsumer{}
				switch phase {
				case testDiscovery:
					api.discover = func(context.Context, consumer.UePolicyPCFDiscoveryRequest,
					) (amf_context.UePolicyPCF, error) {
						if boom() {
							panic("simulated discovery panic")
						}
						return testPCF, nil
					}
				case testCreate:
					api.create = func(context.Context, models.Pcf_UEPolCtrl_PolicyAssociationRequest,
					) consumer.UePolicyCreateResponse {
						if boom() {
							// Same shape as the Go 1.27 x/net/http2 panic.
							panic("runtime error: invalid memory address or nil pointer dereference")
						}
						return succeeded(nil)
					}
				case testCleanup:
					api.remove = func(context.Context, amf_context.UePolicyAssociationRef) consumer.UePolicyDeleteResponse {
						if boom() {
							panic("simulated delete panic")
						}
						return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedDeleted}
					}
				}
				c, amf, ue := fixture(t, api, Options{Workers: 1})
				require.NoError(t, c.Observe(ue, testSUPI, event(1, true)))
				synctest.Wait()
				if phase == testCleanup {
					require.Equal(t, amf_context.UePolicyActive, ue.UePolicyAssociationSnapshot().State)
					amf.RetireUePolicyOwner(ue, testSUPI)
					synctest.Wait()
				}
				require.EqualValues(t, 1, panics.Load())
				status := statusFor(t, c, ue)
				require.ErrorIs(t, status.LastError, ErrPanic)
				require.False(t, status.Running)
				switch phase {
				case testDiscovery:
					// Nothing was reserved, so nothing is left to reconcile.
					require.Equal(t, amf_context.UePolicyIdle, status.Association.State)
					require.Zero(t, status.Association.Generation)
				case testCreate:
					// The request may have reached the PCF: never a definite failure.
					require.Equal(t, amf_context.UePolicyCreateUnknown, status.Association.State)
				case testCleanup:
					require.Equal(t, amf_context.UePolicyDeletePending, status.Association.State)
					require.Equal(t, testRef, status.Association.Association)
				}

				// The only worker survived the panic and serves another UE.
				const otherSUPI = "imsi-208930000000002"
				other := &amf_context.AmfUe{}
				amf.AddAmfUeToUePool(other, otherSUPI)
				input := event(1, true)
				input.Request.Supi = otherSUPI
				require.NoError(t, c.Observe(other, otherSUPI, input))
				synctest.Wait()
				require.Equal(t, amf_context.UePolicyActive, other.UePolicyAssociationSnapshot().State)
			})
		})
	}
}

package uepolicy

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/internal/sbi/consumer"
	"github.com/free5gc/openapi/models"
)

func unconfirmedDelete() consumer.UePolicyDeleteResponse {
	return consumer.UePolicyDeleteResponse{
		Outcome: consumer.UePolicyDeleteUnconfirmed, StatusCode: 502, Err: errors.New("simulated 502"),
	}
}

// An unconfirmed Delete is retried after 1s, 2s and 4s (virtual time). Until the
// budget is used up the old owner keeps the order "delete, then create" for its
// SUPI; afterwards it is kept as an exhausted record and no longer blocks.
func TestUePolicyCoordinatorDeleteRetryBackoff(t *testing.T) {
	for _, failures := range []int{2, 1000} {
		name := map[bool]string{true: "recovers", false: "exhausted"}[failures < 4]
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				api := &fakeConsumer{remove: func(context.Context, amf_context.UePolicyAssociationRef,
				) consumer.UePolicyDeleteResponse {
					if int(calls.Add(1)) <= failures {
						return unconfirmedDelete()
					}
					return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedDeleted}
				}}
				c, amf, old := fixture(t, api, Options{})
				require.NoError(t, c.Observe(old, testSUPI, event(1, true)))
				synctest.Wait()
				newer := &amf_context.AmfUe{}
				amf.AddAmfUeToUePool(newer, testSUPI) // retires old: Active -> DeletePending
				require.NoError(t, c.Observe(newer, testSUPI, event(1, true)))
				synctest.Wait()
				assertCounts(t, api, 1, 1, 1)
				status := statusFor(t, c, old)
				require.Equal(t, amf_context.UePolicyDeletePending, status.Association.State)
				require.True(t, status.RetryPending)
				require.Equal(t, amf_context.UePolicyIdle, newer.UePolicyAssociationSnapshot().State)

				time.Sleep(DefaultRetryBackoff[0] - time.Millisecond)
				synctest.Wait()
				assertCounts(t, api, 1, 1, 1) // not before 1s
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				assertCounts(t, api, 1, 1, 2) // first retry at 1s
				time.Sleep(DefaultRetryBackoff[1])
				synctest.Wait()
				if failures == 2 {
					// Third attempt (at 1s+2s) succeeded; only then the new owner creates.
					require.Equal(t, amf_context.UePolicyClosed, old.UePolicyAssociationSnapshot().State)
					require.Equal(t, amf_context.UePolicyActive, newer.UePolicyAssociationSnapshot().State)
					assertCounts(t, api, 2, 2, 3)
					return
				}
				assertCounts(t, api, 1, 1, 3)
				require.Equal(t, amf_context.UePolicyIdle, newer.UePolicyAssociationSnapshot().State)
				time.Sleep(DefaultRetryBackoff[2])
				synctest.Wait()
				status = statusFor(t, c, old)
				require.Equal(t, amf_context.UePolicyDeletePending, status.Association.State)
				require.Equal(t, testRef, status.Association.Association, "kept for the operator")
				require.True(t, status.Exhausted)
				require.False(t, status.RetryPending)
				require.Equal(t, amf_context.UePolicyActive, newer.UePolicyAssociationSnapshot().State)
				assertCounts(t, api, 2, 2, 1+len(DefaultRetryBackoff))
				time.Sleep(time.Minute)
				synctest.Wait()
				assertCounts(t, api, 2, 2, 1+len(DefaultRetryBackoff)) // no unbounded retries
				// An explicit RetryCleanup still works and starts a new budget.
				api.mu.Lock()
				api.remove = nil
				api.mu.Unlock()
				require.NoError(t, c.RetryCleanup(old))
				synctest.Wait()
				require.Equal(t, amf_context.UePolicyClosed, old.UePolicyAssociationSnapshot().State)
			})
		})
	}
}

// An uncertain Create of the current owner is resolved by replaying the
// identical request after the first backoff; the association is kept.
func TestUePolicyCoordinatorUnknownReconciledForCurrentOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		api := &fakeConsumer{create: func(context.Context, models.Pcf_UEPolCtrl_PolicyAssociationRequest,
		) consumer.UePolicyCreateResponse {
			if calls.Add(1) == 1 {
				return uncertainCreate()
			}
			return succeeded(nil)
		}}
		c, _, ue := fixture(t, api, Options{})
		require.NoError(t, c.Observe(ue, testSUPI, event(1, true)))
		synctest.Wait()
		require.Equal(t, amf_context.UePolicyCreateUnknown, ue.UePolicyAssociationSnapshot().State)
		generation := ue.UePolicyAssociationSnapshot().Generation
		time.Sleep(DefaultRetryBackoff[0] + time.Millisecond)
		synctest.Wait()
		snapshot := ue.UePolicyAssociationSnapshot()
		require.Equal(t, amf_context.UePolicyActive, snapshot.State)
		require.Equal(t, testRef, snapshot.Association)
		require.Equal(t, generation, snapshot.Generation, "the replay resolves the original reservation")
		status := statusFor(t, c, ue)
		require.False(t, status.NeedReconcile)
		require.False(t, status.RetryPending)
		require.Zero(t, status.Attempts)
		assertCounts(t, api, 1, 2, 0) // no new discovery: same PCF as the uncertain POST
		api.mu.Lock()
		defer api.mu.Unlock()
		require.Equal(t, api.creates[0], api.creates[1])
	})
}

// A 409 tells the new owner that the PCF still holds an association for the
// SUPI. If an older, exhausted owner of the same SUPI still knows such an
// association, it is revived for one more Delete before the new owner retries.
func TestUePolicyCoordinatorConflictRevivesOldCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var exists atomic.Bool
		var deletes atomic.Int32
		api := &fakeConsumer{
			create: func(context.Context, models.Pcf_UEPolCtrl_PolicyAssociationRequest) consumer.UePolicyCreateResponse {
				if exists.Load() {
					return associationExists()
				}
				exists.Store(true)
				return succeeded(nil)
			},
			remove: func(context.Context, amf_context.UePolicyAssociationRef,
			) consumer.UePolicyDeleteResponse {
				if int(deletes.Add(1)) <= 1+len(DefaultRetryBackoff) {
					return unconfirmedDelete() // PCF unreachable for the whole first budget
				}
				exists.Store(false)
				return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedDeleted}
			},
		}
		c, amf, old := fixture(t, api, Options{})
		require.NoError(t, c.Observe(old, testSUPI, event(1, true)))
		synctest.Wait()
		newer := &amf_context.AmfUe{}
		amf.AddAmfUeToUePool(newer, testSUPI)
		require.NoError(t, c.Observe(newer, testSUPI, event(1, true)))
		// 1s + 2s + 4s: the old owner exhausts; the new owner's Create gets 409, which
		// revives the old Delete (now confirmed); the new owner retries after 1s.
		time.Sleep(7*time.Second + 500*time.Millisecond)
		synctest.Wait()
		require.Equal(t, amf_context.UePolicyClosed, old.UePolicyAssociationSnapshot().State)
		require.True(t, statusFor(t, c, newer).AssociationConflict)
		assertCounts(t, api, 2, 2, 2+len(DefaultRetryBackoff))
		time.Sleep(DefaultRetryBackoff[0])
		synctest.Wait()
		require.Equal(t, amf_context.UePolicyActive, newer.UePolicyAssociationSnapshot().State)
		require.False(t, statusFor(t, c, newer).AssociationConflict)
		assertCounts(t, api, 3, 3, 2+len(DefaultRetryBackoff))
	})
}

// Shutdown runs a pending backoff retry once instead of waiting for it, and a
// failure during shutdown is not retried again.
func TestUePolicyCoordinatorShutdownExpeditesPendingRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := &fakeConsumer{remove: func(context.Context, amf_context.UePolicyAssociationRef,
		) consumer.UePolicyDeleteResponse {
			return unconfirmedDelete()
		}}
		c, amf, ue := fixture(t, api, Options{})
		require.NoError(t, c.Observe(ue, testSUPI, event(1, true)))
		synctest.Wait()
		amf.RetireUePolicyOwner(ue, testSUPI)
		synctest.Wait()
		require.True(t, statusFor(t, c, ue).RetryPending)
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		require.ErrorIs(t, c.Shutdown(ctx), ErrUnresolved)
		require.Less(t, time.Since(start), DefaultRetryBackoff[0], "shutdown did not wait for the backoff")
		status := statusFor(t, c, ue)
		require.True(t, status.Exhausted)
		require.Equal(t, amf_context.UePolicyDeletePending, status.Association.State)
		assertCounts(t, api, 1, 1, 2)
	})
}

func TestUePolicyCoordinatorAbsentAndUnconfirmed404(t *testing.T) {
	for _, absent := range []bool{true, false} {
		t.Run(map[bool]string{true: "confirmed absent", false: "unconfirmed"}[absent], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := &fakeConsumer{remove: func(context.Context, amf_context.UePolicyAssociationRef,
				) consumer.UePolicyDeleteResponse {
					if absent {
						return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedAbsent, StatusCode: 404}
					}
					return consumer.UePolicyDeleteResponse{
						Outcome: consumer.UePolicyDeleteUnconfirmed, StatusCode: 404, Err: errors.New("unconfirmed 404"),
					}
				}}
				c, amf, old := fixture(t, api, Options{})
				require.NoError(t, c.Observe(old, testSUPI, event(1, true)))
				synctest.Wait()
				amf.RetireUePolicyOwner(old, testSUPI)
				synctest.Wait()
				if absent {
					require.Equal(t, amf_context.UePolicyClosed, old.UePolicyAssociationSnapshot().State)
					time.Sleep(time.Minute)
					synctest.Wait()
					assertCounts(t, api, 1, 1, 1)
				} else {
					require.True(t, statusFor(t, c, old).RetryPending)
					time.Sleep(8 * time.Second)
					synctest.Wait()
					require.True(t, statusFor(t, c, old).Exhausted)
					require.Equal(t, amf_context.UePolicyDeletePending, old.UePolicyAssociationSnapshot().State)
					assertCounts(t, api, 1, 1, 4)
				}
			})
		})
	}
}

func TestUePolicyCoordinatorConflictRevivedDeleteAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var exists atomic.Bool
		var deletes atomic.Int32
		api := &fakeConsumer{
			create: func(context.Context, models.Pcf_UEPolCtrl_PolicyAssociationRequest) consumer.UePolicyCreateResponse {
				if exists.Load() {
					return associationExists()
				}
				exists.Store(true)
				return succeeded(nil)
			},
			remove: func(context.Context, amf_context.UePolicyAssociationRef,
			) consumer.UePolicyDeleteResponse {
				if deletes.Add(1) <= 4 {
					return consumer.UePolicyDeleteResponse{
						Outcome: consumer.UePolicyDeleteUnconfirmed, StatusCode: 404, Err: errors.New("unconfirmed 404"),
					}
				}
				exists.Store(false)
				return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedAbsent, StatusCode: 404}
			},
		}
		c, amf, old := fixture(t, api, Options{})
		require.NoError(t, c.Observe(old, testSUPI, event(1, true)))
		synctest.Wait()
		newer := &amf_context.AmfUe{}
		amf.AddAmfUeToUePool(newer, testSUPI)
		require.NoError(t, c.Observe(newer, testSUPI, event(1, true)))
		time.Sleep(7500 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, amf_context.UePolicyClosed, old.UePolicyAssociationSnapshot().State)
		require.True(t, statusFor(t, c, newer).AssociationConflict)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, amf_context.UePolicyActive, newer.UePolicyAssociationSnapshot().State)
		assertCounts(t, api, 3, 3, 5)
	})
}

func TestUePolicyCoordinatorShutdownDeleteAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		api := &fakeConsumer{remove: func(context.Context, amf_context.UePolicyAssociationRef,
		) consumer.UePolicyDeleteResponse {
			if calls.Add(1) == 1 {
				return consumer.UePolicyDeleteResponse{
					Outcome: consumer.UePolicyDeleteUnconfirmed, StatusCode: 404, Err: errors.New("unconfirmed 404"),
				}
			}
			return consumer.UePolicyDeleteResponse{Outcome: consumer.UePolicyDeleteConfirmedAbsent, StatusCode: 404}
		}}
		c, amf, ue := fixture(t, api, Options{})
		require.NoError(t, c.Observe(ue, testSUPI, event(1, true)))
		synctest.Wait()
		amf.RetireUePolicyOwner(ue, testSUPI)
		synctest.Wait()
		require.True(t, statusFor(t, c, ue).RetryPending)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		require.NoError(t, c.Shutdown(ctx))
		require.Equal(t, amf_context.UePolicyClosed, ue.UePolicyAssociationSnapshot().State)
		assertCounts(t, api, 1, 1, 2)
	})
}

// Package uepolicy coordinates local lifecycle events and the existing UE policy
// consumers. It deliberately contains no GMM hooks or NAS delivery decisions.
package uepolicy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"runtime/debug"
	"sync"
	"time"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/internal/logger"
	"github.com/free5gc/amf/internal/sbi/consumer"
	"github.com/free5gc/amf/pkg/factory"
	"github.com/free5gc/openapi/models"
)

var (
	ErrDisabled   = errors.New("UE policy coordinator is disabled")
	ErrClosed     = errors.New("UE policy coordinator is shutting down")
	ErrEvent      = errors.New("invalid or stale UE policy registration event")
	ErrQueueFull  = errors.New("UE policy queue is full; work remains recorded")
	ErrUnresolved = errors.New("UE policy cleanup or reconciliation remains unresolved")
	// ErrPanic marks an operation whose consumer call panicked. The panic is
	// recovered so that one UE cannot terminate the AMF process.
	ErrPanic = errors.New("UE policy operation panicked")
)

// Consumer must honor cancellation and return an outcome for every call. The
// production *consumer.Consumer implements this interface without an adapter.
// Configuration is immutable for this coordinator's lifetime (no hot-disable).
type Consumer interface {
	DiscoverUePolicyPCF(context.Context, consumer.UePolicyPCFDiscoveryRequest) (amf_context.UePolicyPCF, error)
	UEPolicyControlCreate(context.Context, amf_context.UePolicyPCF,
		models.Pcf_UEPolCtrl_PolicyAssociationRequest) consumer.UePolicyCreateResponse
	UEPolicyControlDelete(context.Context, amf_context.UePolicyPCF,
		amf_context.UePolicyAssociationRef) consumer.UePolicyDeleteResponse
}

// Event is a complete per-access snapshot. Revision strictly orders ALL events
// for this access; RegistrationRevision identifies its registration procedure.
// Exact duplicates are idempotent. Readiness is supplied by a future lifecycle
// producer, not inferred from Complete, GMM state, or the presence of a RanUe.
// Producers must serialize and copy UE fields before calling Observe; do not
// mutate nested Request data concurrently with this call.
type Event struct {
	Access               amf_context.UePolicyAccessMask
	Revision             uint64
	RegistrationRevision uint64
	Demand               bool
	Ready                bool
	AMPolicyPCFID        string
	Request              models.Pcf_UEPolCtrl_PolicyAssociationRequest
}

type Options struct {
	Workers         int
	QueueSize       int
	PipelineTimeout time.Duration
	CleanupTimeout  time.Duration
	// RetryBackoff holds the delay before each automatic recovery retry of one
	// owner: Delete while DeletePending, replay of the uncertain POST while
	// CreateUnknown, and a new Create after 409 ASSOCIATION_EXISTS. nil selects
	// DefaultRetryBackoff; an empty, non-nil slice disables automatic retries.
	// After the last retry fails the owner is marked exhausted: it no longer
	// blocks a new owner of the same SUPI.
	RetryBackoff []time.Duration
}

// DefaultRetryBackoff gives one owner at most 1+3 attempts per recovery episode
// (TS 29.500 V17.16.0 clause 5.2.8: "The number of retry shall be limited").
var DefaultRetryBackoff = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

type ownerWork struct {
	ue       *amf_context.AmfUe
	supi     string
	epoch    uint64
	revision uint64
	events   map[amf_context.UePolicyAccessMask]Event
	retired  bool
	due      bool
	queued   bool
	running  bool
	cancel   context.CancelFunc
	lastErr  error
	conflict bool
	// The reservation and the exact request of an uncertain Create. The
	// coordinator resolves it by sending the identical request again
	// (reconcile); the generation-checked ResolveUePolicyCreate applies the result.
	unknownOperation amf_context.UePolicyOperation
	unknownRequest   *models.Pcf_UEPolCtrl_PolicyAssociationRequest
	// Bounded recovery. attempts counts the retries already scheduled in the
	// current episode; retryTimer is the pending backoff (the owner is not
	// actionable while it runs); exhausted means the budget is used up, so the
	// owner neither retries automatically nor blocks a new owner of its SUPI.
	attempts   int
	retryTimer *time.Timer
	retrySeq   uint64
	exhausted  bool
}

// Status intentionally retains unresolved owners and their canonical refs even
// after Shutdown returns. It contains no request bodies or security material.
type Status struct {
	Owner               *amf_context.AmfUe
	Supi                string
	Epoch               uint64
	Revision            uint64
	Demand              amf_context.UePolicyAccessMask
	Ready               amf_context.UePolicyAccessMask
	Association         amf_context.UePolicyAssociationSnapshot
	NeedDelete          bool
	NeedReconcile       bool
	AssociationConflict bool
	Queued              bool
	Running             bool
	Deferred            bool
	// RetryPending: a backoff timer runs. Exhausted: automatic retries stopped;
	// the record is kept for the operator but no longer blocks its SUPI.
	RetryPending bool
	Exhausted    bool
	Attempts     int
	LastError    error
}

type Coordinator struct {
	callbackRoot string // registration integration only; guarded by mu
	mu           sync.Mutex
	amf          *amf_context.AMFContext
	api          Consumer
	enabled      bool
	options      Options
	owners       map[*amf_context.AmfUe]*ownerWork
	queue        chan *ownerWork
	stop         chan struct{}
	done         chan struct{}
	closed       bool
	prepared     bool
	stopped      bool
	workers      int
}

// New starts only a bounded worker pool. Nothing is wired into registration.
// Exactly one enabled coordinator may observe an AMFContext. Keep it reachable
// after shutdown until any unresolved Status records have been handed off.
func New(amf *amf_context.AMFContext, cfg *factory.Config, api Consumer, options Options) (*Coordinator, error) {
	if amf == nil {
		return nil, ErrEvent
	}
	if options.Workers == 0 {
		options.Workers = 2
	}
	if options.QueueSize == 0 {
		options.QueueSize = 32
	}
	if options.PipelineTimeout == 0 {
		options.PipelineTimeout = 10 * time.Second
	}
	if options.CleanupTimeout == 0 {
		options.CleanupTimeout = 5 * time.Second
	}
	if options.RetryBackoff == nil {
		options.RetryBackoff = DefaultRetryBackoff
	}
	options.RetryBackoff = append([]time.Duration(nil), options.RetryBackoff...)
	if options.Workers < 1 || options.QueueSize < 1 || options.PipelineTimeout <= 0 || options.CleanupTimeout <= 0 {
		return nil, ErrEvent
	}
	for _, delay := range options.RetryBackoff {
		if delay <= 0 {
			return nil, ErrEvent
		}
	}
	c := &Coordinator{
		amf: amf, api: api, enabled: cfg.GetUrspEnabled(), options: options,
		owners: make(map[*amf_context.AmfUe]*ownerWork), queue: make(chan *ownerWork, options.QueueSize),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	if !c.enabled {
		close(c.done)
		return c, nil
	}
	if api == nil {
		return nil, ErrEvent
	}
	if err := amf.SetUePolicyOwnerObserver(c); err != nil {
		return nil, err
	}
	c.workers = options.Workers
	for i := 0; i < options.Workers; i++ {
		go c.worker()
	}
	return c, nil
}

// Observe records intent, demand and readiness without waiting for I/O. A full
// queue returns ErrQueueFull AFTER retaining the event; workers promote deferred
// records when capacity returns. It is not permission to replay a POST.
func (c *Coordinator) Observe(ue *amf_context.AmfUe, supi string, event Event) error {
	if !c.enabled {
		return ErrDisabled
	}
	if ue == nil || supi == "" || event.Revision == 0 || event.RegistrationRevision == 0 ||
		(event.Access != amf_context.UePolicyAccess3GPP && event.Access != amf_context.UePolicyAccessNon3GPP) ||
		(event.Ready && !event.Demand) || (event.Demand && (event.AMPolicyPCFID == "" || event.Request.Supi != supi)) {
		return ErrEvent
	}
	// JSON round-trip isolates every nested pointer, map and slice in the model.
	raw, err := json.Marshal(event.Request)
	if err != nil {
		return ErrEvent
	}
	var request models.Pcf_UEPolCtrl_PolicyAssociationRequest
	if err = json.Unmarshal(raw, &request); err != nil {
		return ErrEvent
	}
	event.Request = request
	return c.amf.WithUePolicyOwner(ue, supi, func(epoch uint64) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.observeLocked(ue, supi, epoch, event)
	})
}

// observeLocked retains the existing admission/bookkeeping contract. Caller holds
// the owner gate and c.mu; callback events are produced under the producer mutex.
func (c *Coordinator) observeLocked(ue *amf_context.AmfUe, supi string, epoch uint64, event Event) error {
	if c.closed {
		return ErrClosed
	}
	w := c.owners[ue]
	if w == nil {
		w = c.newOwnerLocked(ue, supi, epoch)
	}
	old, ok := w.events[event.Access]
	if ok && (event.Revision < old.Revision || event.RegistrationRevision < old.RegistrationRevision) {
		return ErrEvent
	}
	if ok && event.Revision == old.Revision {
		if reflect.DeepEqual(old, event) {
			return nil
		}
		return ErrEvent
	}
	// Reject epoch reuse rather than rebinding an old work record to a new owner.
	if w.epoch != epoch || w.supi != supi || w.retired {
		return amf_context.ErrUePolicyOwner
	}
	// A new registration procedure of the same owner starts a new, bounded
	// recovery episode: an exhausted owner gets another set of retries instead
	// of staying stuck until the AMF restarts.
	if ok && event.Demand && event.RegistrationRevision > old.RegistrationRevision {
		c.resetRecoveryLocked(w)
	}
	add, remove := amf_context.UePolicyAccessMask(0), event.Access
	if event.Demand {
		add, remove = event.Access, 0
	}
	if _, updateErr := ue.UpdateUePolicyAccesses(add, remove); updateErr != nil {
		return updateErr
	}
	w.events[event.Access] = event
	w.revision++
	association := ue.UePolicyAssociationSnapshot()
	if w.cancel != nil && (association.State == amf_context.UePolicyIdle || association.Accesses == 0) {
		w.cancel()
	}
	w.due = true
	c.fillQueueLocked()
	if w.due && !w.running && !w.queued && c.actionableLocked(w) {
		return ErrQueueFull
	}
	return nil
}

func (c *Coordinator) newOwnerLocked(ue *amf_context.AmfUe, supi string, epoch uint64) *ownerWork {
	w := &ownerWork{ue: ue, supi: supi, epoch: epoch, events: make(map[amf_context.UePolicyAccessMask]Event)}
	c.owners[ue] = w
	return w
}

// UePolicyOwnerRetired implements the context observer. The ownership gate is
// already held; never call an ownership API here or perform network I/O.
func (c *Coordinator) UePolicyOwnerRetired(ue *amf_context.AmfUe, supi string, epoch uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.owners[ue]
	if w != nil && w.retired {
		return
	}
	snapshot := ue.UePolicyAssociationSnapshot()
	if w == nil {
		if snapshot.State == amf_context.UePolicyClosed {
			return
		}
		w = c.newOwnerLocked(ue, supi, epoch)
	}
	w.retired = true
	w.revision++
	if w.cancel != nil {
		w.cancel()
	}
	// Retirement is the last event of this owner: give pending cleanup or
	// reconciliation one immediate attempt. The retry budget is not reset, so
	// this adds at most one attempt to an exhausted owner.
	pending := snapshot.State == amf_context.UePolicyDeletePending ||
		snapshot.State == amf_context.UePolicyCreateUnknown
	c.stopRetryLocked(w)
	if pending {
		w.exhausted = false
	}
	w.due = pending
	c.fillQueueLocked()
}

func demandReady(w *ownerWork) (demand, ready amf_context.UePolicyAccessMask) {
	for access, event := range w.events {
		if event.Demand {
			demand |= access
			if event.Ready {
				ready |= access
			}
		}
	}
	if w.retired {
		return 0, 0
	}
	return demand, ready
}

// blockedLocked keeps the order "old association cleaned up, then new Create"
// for one SUPI while the old owner still has an unresolved resource that the
// coordinator is working on. A 409 on another owner does not block (the new
// owner may try itself, with its own bounded retries), and an exhausted owner
// does not block either, so a SUPI is never blocked until the AMF restarts.
func (c *Coordinator) blockedLocked(w *ownerWork) bool {
	for _, other := range c.owners {
		if other == w || other.supi != w.supi || other.exhausted {
			continue
		}
		state := other.ue.UePolicyAssociationSnapshot().State
		if state == amf_context.UePolicyCreateUnknown && other.unknownRequest == nil {
			continue // nothing to replay, so the coordinator cannot resolve it
		}
		if state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed {
			return true
		}
	}
	return false
}

func (c *Coordinator) actionableLocked(w *ownerWork) bool {
	if w.retryTimer != nil || w.exhausted {
		return false
	}
	snapshot := w.ue.UePolicyAssociationSnapshot()
	demand, ready := demandReady(w)
	switch snapshot.State {
	case amf_context.UePolicyDeletePending:
		return true
	case amf_context.UePolicyCreateUnknown:
		// The replay only resolves the existing reservation. If the result will
		// be deleted anyway it needs no readiness; if it will be kept, it waits
		// for the same readiness as a Create (Registration Complete received).
		cleanup := w.retired || snapshot.DeleteAfterCreate || snapshot.Accesses == 0
		return w.unknownRequest != nil && w.unknownOperation.Snapshot().Generation != 0 &&
			(cleanup || (!c.closed && demand&ready != 0))
	case amf_context.UePolicyIdle:
		return !c.closed && !w.retired && demand&ready != 0 && !c.blockedLocked(w)
	}
	return false
}

func (c *Coordinator) fillQueueLocked() {
	if c.stopped {
		return
	}
	for _, w := range c.owners {
		state := w.ue.UePolicyAssociationSnapshot().State
		// A retired, Closed owner holds no resource. A 409 it received is about
		// a PCF resource this AMF does not know, so it is not kept as a liability.
		if w.retired && state == amf_context.UePolicyClosed && !w.queued && !w.running {
			c.stopRetryLocked(w)
			delete(c.owners, w.ue)
			continue
		}
		if state == amf_context.UePolicyActive {
			w.due = false
		}
	}
	// Existing queued work is bounded; newly available slots prefer cleanup so
	// a stream of new registration intent cannot continually displace it.
	for _, cleanup := range []bool{true, false} {
		for _, w := range c.owners {
			pendingDelete := w.ue.UePolicyAssociationSnapshot().State == amf_context.UePolicyDeletePending
			if pendingDelete != cleanup || !w.due || w.queued || w.running || !c.actionableLocked(w) {
				continue
			}
			select {
			case c.queue <- w:
				w.queued = true
			default:
				return
			}
		}
	}
	c.stopIfDrainedLocked()
}

func (c *Coordinator) stopIfDrainedLocked() {
	if !c.closed || !c.prepared || c.stopped {
		return
	}
	for _, w := range c.owners {
		if w.running || w.queued {
			return
		}
	}
	c.stopped = true
	close(c.stop)
}

func (c *Coordinator) worker() {
	defer func() {
		c.mu.Lock()
		c.workers--
		if c.workers == 0 {
			close(c.done)
		}
		c.mu.Unlock()
	}()
	for {
		select {
		case <-c.stop:
			return
		case w := <-c.queue:
			c.mu.Lock()
			w.queued, w.running = false, true
			w.due = false
			revision := w.revision
			state := w.ue.UePolicyAssociationSnapshot().State
			c.mu.Unlock()
			c.run(w, state, revision)
			c.mu.Lock()
			w.running = false
			w.cancel = nil
			c.fillQueueLocked()
			c.mu.Unlock()
		}
	}
}

// run executes one queued operation. The consumer calls below already turn a
// panic into the outcome of the operation in flight; this recover is the last
// safety net for any other panic, so that the worker survives and the owner is
// released (running=false) instead of the panic terminating the AMF.
func (c *Coordinator) run(w *ownerWork, state amf_context.UePolicyAssociationState, revision uint64) {
	defer func() {
		if p := recover(); p != nil {
			logUePolicyPanic("worker", p)
			c.recordError(w, fmt.Errorf("%w in worker: %v", ErrPanic, p))
		}
	}()
	switch state {
	case amf_context.UePolicyDeletePending:
		c.delete(w)
	case amf_context.UePolicyCreateUnknown:
		c.reconcile(w)
	default:
		c.create(w, revision)
	}
}

func logUePolicyPanic(stage string, p any) {
	logger.CtxLog.Errorf("UE policy %s panic recovered: %v\n%s", stage, p, debug.Stack())
}

// discover, createCall and deleteCall isolate consumer panics (for example the
// Go 1.27 x/net/http2 NewClientConn panic). A panic is treated like any other
// failure of that step: discovery fails before anything is reserved, a Create
// whose outcome is unknown becomes CreateUnknown (never a definite failure),
// and a Delete stays DeletePending. The association state therefore converges
// exactly as it does for a timeout.
func (c *Coordinator) discover(ctx context.Context, request consumer.UePolicyPCFDiscoveryRequest,
) (pcf amf_context.UePolicyPCF, err error) {
	defer func() {
		if p := recover(); p != nil {
			logUePolicyPanic("PCF discovery", p)
			pcf, err = amf_context.UePolicyPCF{}, fmt.Errorf("%w in PCF discovery: %v", ErrPanic, p)
		}
	}()
	return c.api.DiscoverUePolicyPCF(ctx, request)
}

func (c *Coordinator) createCall(ctx context.Context, pcf amf_context.UePolicyPCF,
	request models.Pcf_UEPolCtrl_PolicyAssociationRequest,
) (response consumer.UePolicyCreateResponse) {
	defer func() {
		if p := recover(); p != nil {
			logUePolicyPanic("create", p)
			response = consumer.UePolicyCreateResponse{
				Result: amf_context.UePolicyCreateResult{Outcome: amf_context.UePolicyCreateUncertain},
				Err:    fmt.Errorf("%w in create: %v", ErrPanic, p),
			}
		}
	}()
	return c.api.UEPolicyControlCreate(ctx, pcf, request)
}

func (c *Coordinator) deleteCall(ctx context.Context, pcf amf_context.UePolicyPCF,
	association amf_context.UePolicyAssociationRef,
) (response consumer.UePolicyDeleteResponse) {
	defer func() {
		if p := recover(); p != nil {
			logUePolicyPanic("delete", p)
			response = consumer.UePolicyDeleteResponse{
				Outcome: consumer.UePolicyDeleteUnconfirmed,
				Err:     fmt.Errorf("%w in delete: %v", ErrPanic, p),
			}
		}
	}()
	return c.api.UEPolicyControlDelete(ctx, pcf, association)
}

func (c *Coordinator) create(w *ownerWork, revision uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), c.options.PipelineTimeout)
	defer cancel()
	var event Event
	err := c.amf.WithUePolicyOwner(w.ue, w.supi, func(epoch uint64) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if epoch != w.epoch || revision != w.revision || !c.actionableLocked(w) {
			return amf_context.ErrUePolicyOwner
		}
		_, ready := demandReady(w)
		access := amf_context.UePolicyAccess3GPP
		if ready&access == 0 {
			access = amf_context.UePolicyAccessNon3GPP
		}
		event = w.events[access]
		w.cancel = cancel
		return nil
	})
	if err != nil {
		c.recordError(w, err)
		return
	}
	pcf, err := c.discover(ctx, consumer.UePolicyPCFDiscoveryRequest{
		Supi: w.supi, AMPolicyPCFID: event.AMPolicyPCFID,
	})
	if err != nil {
		c.recordError(w, err)
		return
	}
	var op amf_context.UePolicyOperation
	err = w.ue.WithUePolicyCreateAdmission(event.Access, event.RegistrationRevision, func() error {
		return c.amf.WithUePolicyOwner(w.ue, w.supi, func(epoch uint64) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if epoch != w.epoch || revision != w.revision || !c.actionableLocked(w) {
				return amf_context.ErrUePolicyOwner
			}
			var beginErr error
			op, beginErr = w.ue.BeginUePolicyCreate(pcf)
			if beginErr == nil && c.callbackRoot != "" {
				event.Request.NotificationUri, beginErr = w.ue.PublishUePolicyCallback(op, c.callbackRoot+"/ue-policy/")
			}
			return beginErr
		})
	})
	if err != nil {
		if op.Snapshot().Generation != 0 {
			c.finishCreate(w, op, event.Request, consumer.UePolicyCreateResponse{
				Result: amf_context.UePolicyCreateResult{Outcome: amf_context.UePolicyCreateFailed}, Err: err,
			})
		} else {
			c.recordError(w, err)
		}
		return
	}
	response := c.createCall(ctx, pcf, event.Request)
	c.finishCreate(w, op, event.Request, response)
}

func (c *Coordinator) finishCreate(w *ownerWork, op amf_context.UePolicyOperation,
	request models.Pcf_UEPolCtrl_PolicyAssociationRequest, response consumer.UePolicyCreateResponse,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Completion belongs to the ORIGINAL owner even after cancellation/replacement.
	// Err is diagnostic: it must not hide a successful canonical resource ref.
	// Publish the Phase 2A state and the recovery bookkeeping atomically.
	transition, finishErr := w.ue.FinishUePolicyCreate(op, response.Result)
	w.lastErr = errors.Join(response.Err, finishErr)
	c.settleCreateLocked(w, op, request, response, transition)
}

// reconcile resolves an uncertain Create (timeout, transport error, 5xx such as
// the reference PCF's 503 AMF_CLEANUP_PENDING, or a malformed 201). TS 29.525
// V17.11.0 Table 5.3.1-1 offers no lookup by SUPI (GET only by polAssoId), so
// the only way to learn whether the first POST created a resource is to send
// the identical request again. TS 29.500 V17.16.0 clause 5.2.8 warns that
// retrying a non-idempotent request has unspecified behavior unless the API
// provides reconciliation, and requires "The number of retry shall be
// limited": the replay runs only after a backoff and within the retry budget.
// It relies on the reference PCF (AllenHung123/pcf 84be849), which returns the
// existing association, with its Location, when the stored request is
// identical, so the replay either finds the original resource or creates it.
// ResolveUePolicyCreate applies the result to the original reservation (same
// generation, same callback binding).
func (c *Coordinator) reconcile(w *ownerWork) {
	c.mu.Lock()
	op, stored := w.unknownOperation, w.unknownRequest
	c.mu.Unlock()
	if stored == nil || op.Snapshot().Generation == 0 {
		c.recordError(w, ErrEvent)
		return
	}
	request := *stored
	ctx, cancel := context.WithTimeout(context.Background(), c.options.PipelineTimeout)
	defer cancel()
	response := c.createCall(ctx, op.Snapshot().PCF, request)
	c.mu.Lock()
	defer c.mu.Unlock()
	transition, resolveErr := w.ue.ResolveUePolicyCreate(op, response.Result)
	w.lastErr = errors.Join(response.Err, resolveErr)
	c.settleCreateLocked(w, op, request, response, transition)
}

// settleCreateLocked is shared by Create and its replay. It keeps an uncertain
// reservation for reconciliation, retries a 409 ASSOCIATION_EXISTS a bounded
// number of times, and clears the recovery state once the outcome is known.
func (c *Coordinator) settleCreateLocked(w *ownerWork, op amf_context.UePolicyOperation,
	request models.Pcf_UEPolCtrl_PolicyAssociationRequest, response consumer.UePolicyCreateResponse,
	transition amf_context.UePolicyTransition,
) {
	// TS 29.525 V17.11.0 defines no 409 for Create (Table 5.3.2.3.1-3 lists 201
	// and 400, Table 5.7.3-1 no ASSOCIATION_EXISTS). The reference
	// PCF answers 409 ASSOCIATION_EXISTS when it already holds a different
	// association for the SUPI and does not say where it is, so the AMF cannot
	// delete it. A definite rejection of this POST is not proof that the other
	// resource is absent: never treat it as success or take the resource over.
	conflict := response.StatusCode == http.StatusConflict && response.Problem != nil &&
		response.Problem.Cause == "ASSOCIATION_EXISTS"
	switch {
	case transition.NeedReconcile:
		w.unknownOperation, w.unknownRequest = op, &request
		c.retryLaterLocked(w, "create outcome unknown")
	case conflict:
		w.conflict = true
		w.unknownOperation, w.unknownRequest = amf_context.UePolicyOperation{}, nil
		c.reviveSameSupiLocked(w)
		if transition.Snapshot.State == amf_context.UePolicyIdle && !w.retired {
			c.retryLaterLocked(w, "409 ASSOCIATION_EXISTS")
		}
	default:
		w.unknownOperation, w.unknownRequest = amf_context.UePolicyOperation{}, nil
		if response.Result.Outcome == amf_context.UePolicyCreateSucceeded {
			w.conflict = false
			c.resetRecoveryLocked(w)
		}
	}
	if transition.NeedDelete {
		w.due = true
	}
}

func (c *Coordinator) delete(w *ownerWork) {
	c.mu.Lock()
	op, err := w.ue.BeginUePolicyDelete()
	c.mu.Unlock()
	if err != nil {
		c.recordError(w, err)
		return
	}
	// Cleanup never inherits the canceled owner/create context.
	ctx, cancel := context.WithTimeout(context.Background(), c.options.CleanupTimeout)
	defer cancel()
	snapshot := op.Snapshot()
	response := c.deleteCall(ctx, snapshot.PCF, snapshot.Association)
	c.finishDelete(w, op, response)
}

func (c *Coordinator) finishDelete(w *ownerWork, op amf_context.UePolicyOperation,
	response consumer.UePolicyDeleteResponse,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	transition, finishErr := w.ue.FinishUePolicyDelete(op, response.ContextResult())
	w.lastErr = errors.Join(response.Err, finishErr)
	switch {
	case finishErr != nil:
	case transition.Snapshot.State == amf_context.UePolicyDeletePending:
		// DELETE is idempotent (RFC 9110 clause 9.2.2), so an unconfirmed delete
		// is retried with backoff; the reference PCF answers 204 again for an
		// already deleted association.
		c.retryLaterLocked(w, "delete unconfirmed")
	default:
		c.resetRecoveryLocked(w)
		// Sticky teardown completes before re-admitting demand which returned during
		// the old create/delete. This schedules a NEW generation, not a POST replay.
		if transition.Snapshot.State == amf_context.UePolicyIdle {
			w.due = true
		}
	}
}

// retryLaterLocked schedules the next attempt of w after the next backoff
// delay, or marks w exhausted when the budget is used up or the coordinator is
// shutting down. Caller holds c.mu.
func (c *Coordinator) retryLaterLocked(w *ownerWork, reason string) {
	c.stopRetryLocked(w)
	snapshot := w.ue.UePolicyAssociationSnapshot()
	if c.closed || w.attempts >= len(c.options.RetryBackoff) {
		w.exhausted = true
		logger.CtxLog.WithField(logger.FieldSupi, w.supi).Errorf(
			"UE policy %s: giving up (backoff retries used %d/%d, shutting down=%v), state=%s association=%q "+
				"lastErr=%v; the SUPI is no longer blocked, the PCF may still hold this association",
			reason, w.attempts, len(c.options.RetryBackoff), c.closed, StateName(snapshot.State),
			snapshot.Association.URI, w.lastErr)
		return
	}
	delay := c.options.RetryBackoff[w.attempts]
	w.attempts++
	w.retrySeq++
	seq := w.retrySeq
	logger.CtxLog.WithField(logger.FieldSupi, w.supi).Warnf(
		"UE policy %s: retry %d/%d in %v, state=%s lastErr=%v",
		reason, w.attempts, len(c.options.RetryBackoff), delay, StateName(snapshot.State), w.lastErr)
	w.retryTimer = time.AfterFunc(delay, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if w.retrySeq != seq || w.retryTimer == nil {
			return
		}
		w.retryTimer = nil
		w.due = true
		c.fillQueueLocked()
	})
}

// stopRetryLocked cancels a pending backoff; a callback that already fired
// sees a different retrySeq and does nothing. Caller holds c.mu.
func (c *Coordinator) stopRetryLocked(w *ownerWork) {
	if w.retryTimer != nil {
		w.retryTimer.Stop()
		w.retryTimer = nil
	}
	w.retrySeq++
}

// resetRecoveryLocked starts a new recovery episode. Caller holds c.mu.
func (c *Coordinator) resetRecoveryLocked(w *ownerWork) {
	c.stopRetryLocked(w)
	w.attempts, w.exhausted = 0, false
}

// reviveSameSupiLocked runs when owner w got 409 ASSOCIATION_EXISTS. An older,
// exhausted owner of the same SUPI may be the one holding that association
// (a Delete that never got confirmed, or a Create whose outcome stayed
// unknown). Give it one more attempt; while it runs it blocks w again, so the
// order "delete the old association, then create" is kept. Its budget is not
// reset, so this adds at most one attempt per 409. Caller holds c.mu.
func (c *Coordinator) reviveSameSupiLocked(w *ownerWork) {
	for _, other := range c.owners {
		if other == w || other.supi != w.supi || !other.exhausted {
			continue
		}
		state := other.ue.UePolicyAssociationSnapshot().State
		if state == amf_context.UePolicyDeletePending ||
			(state == amf_context.UePolicyCreateUnknown && other.unknownRequest != nil) {
			other.exhausted = false
			other.due = true
		}
	}
}

// StateName names an association state for logs.
func StateName(state amf_context.UePolicyAssociationState) string {
	switch state {
	case amf_context.UePolicyIdle:
		return "Idle"
	case amf_context.UePolicyCreating:
		return "Creating"
	case amf_context.UePolicyActive:
		return "Active"
	case amf_context.UePolicyCreateUnknown:
		return "CreateUnknown"
	case amf_context.UePolicyDeletePending:
		return "DeletePending"
	case amf_context.UePolicyDeleting:
		return "Deleting"
	case amf_context.UePolicyClosed:
		return "Closed"
	}
	return "Unknown"
}

// UePolicyResetReady is a nonblocking observer query under the ownership gate.
// Shutdown must already have stopped admission and joined every worker. This
// method never starts shutdown, waits for I/O, or transfers cleanup implicitly.
func (c *Coordinator) UePolicyResetReady() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed || !c.prepared || !c.stopped || c.workers != 0 {
		return amf_context.ErrUePolicyResetBusy
	}
	for _, w := range c.owners {
		state := w.ue.UePolicyAssociationSnapshot().State
		if state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed {
			return errors.Join(amf_context.ErrUePolicyResetBusy, ErrUnresolved)
		}
	}
	return nil
}

func (c *Coordinator) recordError(w *ownerWork, err error) {
	c.mu.Lock()
	w.lastErr = err
	c.mu.Unlock()
}

// RetryCleanup explicitly retries a known pending resource now, with a fresh
// retry budget. Automatic retries (RetryBackoff) and CreateUnknown
// reconciliation do not need this call.
func (c *Coordinator) RetryCleanup(ue *amf_context.AmfUe) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.enabled {
		return ErrDisabled
	}
	if c.closed {
		return ErrClosed
	}
	w := c.owners[ue]
	if w == nil || w.ue.UePolicyAssociationSnapshot().State != amf_context.UePolicyDeletePending {
		return ErrEvent
	}
	c.resetRecoveryLocked(w)
	w.due = true
	c.fillQueueLocked()
	if !w.queued && !w.running {
		return ErrQueueFull
	}
	return nil
}

func (c *Coordinator) Status() []Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]Status, 0, len(c.owners))
	for _, w := range c.owners {
		demand, ready := demandReady(w)
		association := w.ue.UePolicyAssociationSnapshot()
		result = append(result, Status{
			Owner: w.ue, Supi: w.supi, Epoch: w.epoch, Revision: w.revision,
			Demand: demand, Ready: ready, Association: association,
			NeedDelete:          association.State == amf_context.UePolicyDeletePending,
			NeedReconcile:       w.conflict || association.State == amf_context.UePolicyCreateUnknown,
			AssociationConflict: w.conflict,
			Queued:              w.queued, Running: w.running, Deferred: w.due, LastError: w.lastErr,
			RetryPending: w.retryTimer != nil, Exhausted: w.exhausted, Attempts: w.attempts,
		})
	}
	return result
}

// Shutdown rejects new intent, cancels acquisition, retires owners, and drains
// queued and newly necessary compensation. A pending backoff retry is run once
// immediately; after shutdown starts a failure is not retried again, and an
// exhausted record is retained, not retried. The caller's deadline bounds WAITING;
// cleanup has its own finite budget and may finish after that wait expires.
// ErrUnresolved and Status expose tombstones/pending resources; never discard
// this coordinator on error without handing these records to its operator.
func (c *Coordinator) Shutdown(ctx context.Context) error {
	if ctx == nil {
		return ErrEvent
	}
	if !c.enabled {
		return nil
	}
	c.mu.Lock()
	first := !c.closed
	c.closed = true
	var owners []*ownerWork
	if first {
		for _, w := range c.owners {
			owners = append(owners, w)
			if w.cancel != nil {
				w.cancel()
			}
			if w.retryTimer != nil {
				c.stopRetryLocked(w)
				w.due = true
			}
		}
	}
	c.mu.Unlock()
	for _, w := range owners {
		c.amf.RetireUePolicyOwner(w.ue, w.supi)
	}
	c.mu.Lock()
	if first {
		c.prepared = true
	}
	c.fillQueueLocked()
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return errors.Join(ctx.Err(), ErrUnresolved)
	case <-c.done:
		for _, status := range c.Status() {
			state := status.Association.State
			if state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed {
				return ErrUnresolved
			}
		}
		return nil
	}
}

// Done closes only after all coordinator workers have exited. Lifecycle owners
// can join them even when the caller's Shutdown waiting deadline expired.
func (c *Coordinator) Done() <-chan struct{} { return c.done }

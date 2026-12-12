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
}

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
	// Preserve the original token for a future, explicitly confirmed resolution.
	// This phase provides no automatic reconciliation API.
	unknownOperation amf_context.UePolicyOperation
}

// Status intentionally retains unresolved owners and their canonical refs even
// after Shutdown returns. It contains no request bodies or security material.
type Status struct {
	Owner               *amf_context.AmfUe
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
	LastError           error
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
	if options.Workers < 1 || options.QueueSize < 1 || options.PipelineTimeout <= 0 || options.CleanupTimeout <= 0 {
		return nil, ErrEvent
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
	w.due = snapshot.State == amf_context.UePolicyDeletePending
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

func (c *Coordinator) blockedLocked(w *ownerWork) bool {
	for _, other := range c.owners {
		if other == w || other.supi != w.supi {
			continue
		}
		if other.conflict {
			return true
		}
		state := other.ue.UePolicyAssociationSnapshot().State
		if state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed {
			return true
		}
	}
	return false
}

func (c *Coordinator) actionableLocked(w *ownerWork) bool {
	state := w.ue.UePolicyAssociationSnapshot().State
	if state == amf_context.UePolicyDeletePending {
		return true
	}
	demand, ready := demandReady(w)
	return !c.closed && !w.retired && !w.conflict && state == amf_context.UePolicyIdle &&
		demand&ready != 0 && !c.blockedLocked(w)
}

func (c *Coordinator) fillQueueLocked() {
	if c.stopped {
		return
	}
	for _, w := range c.owners {
		state := w.ue.UePolicyAssociationSnapshot().State
		if w.retired && !w.conflict && state == amf_context.UePolicyClosed && !w.queued && !w.running {
			delete(c.owners, w.ue)
			continue
		}
		if state == amf_context.UePolicyActive || state == amf_context.UePolicyCreateUnknown {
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
	if state == amf_context.UePolicyDeletePending {
		c.delete(w)
	} else {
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
			c.finishCreate(w, op, consumer.UePolicyCreateResponse{
				Result: amf_context.UePolicyCreateResult{Outcome: amf_context.UePolicyCreateFailed}, Err: err,
			})
		} else {
			c.recordError(w, err)
		}
		return
	}
	response := c.createCall(ctx, pcf, event.Request)
	c.finishCreate(w, op, response)
}

func (c *Coordinator) finishCreate(w *ownerWork, op amf_context.UePolicyOperation,
	response consumer.UePolicyCreateResponse,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Completion belongs to the ORIGINAL owner even after cancellation/replacement.
	// Err is diagnostic: it must not hide a successful canonical resource ref.
	// Publish the Phase 2A state and all admission fences atomically. In particular,
	// a 409 must never expose Idle/Closed before its conflict fence is visible.
	transition, finishErr := w.ue.FinishUePolicyCreate(op, response.Result)
	w.lastErr = errors.Join(response.Err, finishErr)
	// Definite rejection of THIS POST is not proof that a pre-existing resource
	// is absent. Quarantine the SUPI without changing the consumer's outcome or
	// inventing a Phase 2A resource ref/state. No automatic takeover is allowed.
	if response.StatusCode == http.StatusConflict && response.Problem != nil &&
		response.Problem.Cause == "ASSOCIATION_EXISTS" {
		w.conflict = true
	}
	if transition.NeedReconcile {
		w.unknownOperation = op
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
	// An unconfirmed delete retains DeletePending but is not automatically retried.
}

func (c *Coordinator) finishDelete(w *ownerWork, op amf_context.UePolicyOperation,
	response consumer.UePolicyDeleteResponse,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	transition, finishErr := w.ue.FinishUePolicyDelete(op, response.ContextResult())
	w.lastErr = errors.Join(response.Err, finishErr)
	// Sticky teardown completes before re-admitting demand which returned during
	// the old create/delete. This schedules a NEW generation, not a POST replay.
	if finishErr == nil && transition.Snapshot.State == amf_context.UePolicyIdle {
		w.due = true
	}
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
		if w.conflict || (state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed) {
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

// RetryCleanup explicitly retries a known pending resource. No CreateUnknown
// reconciliation or automatic POST retry is provided by this coordinator.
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
			Owner: w.ue, Epoch: w.epoch, Revision: w.revision,
			Demand: demand, Ready: ready, Association: association,
			NeedDelete:          association.State == amf_context.UePolicyDeletePending,
			NeedReconcile:       w.conflict || association.State == amf_context.UePolicyCreateUnknown,
			AssociationConflict: w.conflict,
			Queued:              w.queued, Running: w.running, Deferred: w.due, LastError: w.lastErr,
		})
	}
	return result
}

// Shutdown rejects new intent, cancels acquisition, retires owners, and drains
// queued and newly necessary compensation. Previously failed cleanup is retained
// rather than automatically retried. The caller's deadline bounds WAITING;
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
			if status.AssociationConflict || (state != amf_context.UePolicyIdle && state != amf_context.UePolicyClosed) {
				return ErrUnresolved
			}
		}
		return nil
	}
}

// Done closes only after all coordinator workers have exited. Lifecycle owners
// can join them even when the caller's Shutdown waiting deadline expired.
func (c *Coordinator) Done() <-chan struct{} { return c.done }

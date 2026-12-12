package context

import (
	"encoding/base64"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/free5gc/nas/ie"
	nas_message "github.com/free5gc/nas/message"
	"github.com/free5gc/openapi/models"
)

// UePolicyRegistrationEvent is producer-owned, separate from the association
// state machine. Observe must be local/nonblocking; it must never do NF I/O or
// call back into the producer mutex. Registration events are delivered in order.
type UePolicyRegistrationEvent struct {
	Access               UePolicyAccessMask
	Revision             uint64
	RegistrationRevision uint64
	Demand               bool
	Ready                bool
	AMPolicyPCFID        string
	Request              models.Pcf_UEPolCtrl_PolicyAssociationRequest
}

type UePolicyRegistrationObserver interface {
	ObserveRegistration(*AmfUe, string, UePolicyRegistrationEvent)
	CallbackRoot() string
}

type uePolicyRegistrationAccess struct {
	revision               uint64
	registration           uint64
	accepted               bool
	acceptedRevision       uint64
	confirmed              bool
	blocked                bool
	secure                 bool
	demand                 bool
	raw                    []byte
	request                models.Pcf_UEPolCtrl_PolicyAssociationRequest
	pcfID                  string
	deregistration         *uePolicyDeregistrationProcedure
	pendingDeregistrations map[*uePolicyDeregistrationProcedure]uint64
}

type uePolicyRegistration struct {
	deferredRequest        *nas_message.DeregReqUEOrig
	deferredToken          UePolicyDeregistrationToken
	networkToken           UePolicyDeregistrationToken
	timerRevision          atomic.Uint64 // 3GPP Registration revision; other access must not invalidate idle timers
	reachabilityGeneration atomic.Uint64
	revision               uint64 // fences shared RegistrationRequest / T3550 data across accesses
	mu                     sync.Mutex
	accesses               map[models.AccessType]*uePolicyRegistrationAccess
}

func (amf *AMFContext) SetUePolicyRegistrationObserver(observer UePolicyRegistrationObserver) {
	amf.uePolicyRegistrationMu.Lock()
	amf.uePolicyRegistrationObserver = observer
	amf.uePolicyRegistrationMu.Unlock()
}

func (amf *AMFContext) UePolicyRegistrationObserver() UePolicyRegistrationObserver {
	amf.uePolicyRegistrationMu.RLock()
	defer amf.uePolicyRegistrationMu.RUnlock()
	return amf.uePolicyRegistrationObserver
}

func (ue *AmfUe) policyRegistrationObserver() UePolicyRegistrationObserver {
	if ue == nil || ue.servingAMF == nil {
		return nil
	}
	return ue.servingAMF.UePolicyRegistrationObserver()
}

func (ue *AmfUe) policyRegistrationAccess(access models.AccessType) *uePolicyRegistrationAccess {
	if ue.uePolicyRegistration.accesses == nil {
		ue.uePolicyRegistration.accesses = make(map[models.AccessType]*uePolicyRegistrationAccess)
	}
	s := ue.uePolicyRegistration.accesses[access]
	if s == nil {
		s = &uePolicyRegistrationAccess{}
		ue.uePolicyRegistration.accesses[access] = s
	}
	return s
}

func (ue *AmfUe) emitPolicyRegistration(observer UePolicyRegistrationObserver, access models.AccessType,
	s *uePolicyRegistrationAccess,
) {
	event, ok := ue.policyRegistrationEvent(access, s)
	if ok {
		observer.ObserveRegistration(ue, s.request.Supi, event)
	}
}

func (ue *AmfUe) policyRegistrationEvent(access models.AccessType,
	s *uePolicyRegistrationAccess,
) (UePolicyRegistrationEvent, bool) {
	if !s.accepted {
		return UePolicyRegistrationEvent{}, false
	}
	s.revision++
	mask := UePolicyAccess3GPP
	if access != models.AccessType_3_GPP_ACCESS {
		mask = UePolicyAccessNon3GPP
	}
	// Demand-loss callbacks must not acquire UE/RAN locks under the ownership
	// gate. A false local prerequisite needs no state/connectivity inspection.
	ready := s.demand && s.confirmed && s.secure && !s.blocked &&
		len(s.pendingDeregistrations) == 0 && access == models.AccessType_3_GPP_ACCESS
	if ready {
		state := ue.State[access]
		ready = state != nil && state.Is(Registered) && ue.OnGoing(access).Procedure == OnGoingProcedureNothing
		if ran := ue.GetRanUe(access); ran != nil {
			ready = ready && ran.GetAmfUe() == ue && !ran.UEPolicyDeliveryBlocked()
		}
	}
	return UePolicyRegistrationEvent{
		Access: mask, Revision: s.revision, RegistrationRevision: s.registration,
		Demand: s.demand, Ready: ready, AMPolicyPCFID: s.pcfID, Request: s.request,
	}, true
}

func (ue *AmfUe) BeginUePolicyRegistration(access models.AccessType) {
	ue.beginUePolicyRegistration(access, false)
}

// BeginUePolicyRegistrationProcedure fences the old procedure before writing
// its replacement's OnGoing state or request data, including when URSP is off.
func (ue *AmfUe) BeginUePolicyRegistrationProcedure(access models.AccessType) {
	ue.beginUePolicyRegistration(access, true)
}

func (ue *AmfUe) beginUePolicyRegistration(access models.AccessType, procedure bool) {
	observer := ue.policyRegistrationObserver()
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	if ue.UePolicyAssociationSnapshot().Retired {
		return
	}
	s := ue.policyRegistrationAccess(access)
	ue.uePolicyRegistration.revision++
	if access == models.AccessType_3_GPP_ACCESS {
		ue.uePolicyRegistration.timerRevision.Store(ue.uePolicyRegistration.revision)
	}
	s.registration = ue.uePolicyRegistration.revision
	ue.uePolicyRegistration.deferredRequest = nil
	ue.uePolicyRegistration.deferredToken = UePolicyDeregistrationToken{}
	ue.DeferredDeregistrationRequest = nil
	s.confirmed, s.blocked, s.secure = false, false, false
	s.raw = nil
	if procedure {
		ue.StopT3550()
		ue.SetRegistrationAcceptResend(nil)
		ue.SetOnGoing(access, &OnGoing{Procedure: OnGoingProcedureRegistration})
	}
	if observer != nil {
		ue.emitPolicyRegistration(observer, access, s)
	}
}

// CaptureUePolicyRegistrationRequest accepts opaque bytes ONLY from an integrity
// verified request or the inner request of a verified Security Mode Complete.
// Completing security later must not promote an unverified outer request.
func (ue *AmfUe) CaptureUePolicyRegistrationRequest(access models.AccessType, request *nas_message.RegReq,
	verified bool,
) {
	if ue.policyRegistrationObserver() == nil || !verified {
		return
	}
	var raw []byte
	if request != nil && request.PayloadCntrType != nil && request.PayloadCntrType.Value == ie.PayloadCntrType_UEPolicy &&
		request.PayloadCntr != nil {
		raw = request.PayloadCntr.Contents
	}
	ue.SetUePolicyRegistrationRequest(access, raw)
}

func (ue *AmfUe) SetUePolicyRegistrationRequest(access models.AccessType, raw []byte) {
	if ue.policyRegistrationObserver() == nil {
		return
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	ue.policyRegistrationAccess(access).raw = append([]byte(nil), raw...)
}

func (ue *AmfUe) UePolicyRegistrationRequest(access models.AccessType) []byte {
	if ue.policyRegistrationObserver() == nil {
		return nil
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	return append([]byte(nil), ue.policyRegistrationAccess(access).raw...)
}

// AcceptUePolicyRegistration records the successfully encoded Accept committed
// to the existing send path. It does not claim SCTP delivery or UE readiness.
// Capture before sending: a fast Complete may clear RegistrationRequest while
// the baseline send call is still returning.
func (ue *AmfUe) AcceptUePolicyRegistration(access models.AccessType) uint64 {
	observer := ue.policyRegistrationObserver()
	if observer == nil {
		return ue.UePolicyRegistrationRevision(access)
	}
	// The 5G-GUTI of this Accept was selected before it was encoded.
	guti := ue.GetGuti()
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	s := ue.policyRegistrationAccess(access)
	if s.registration == 0 {
		return 0
	}
	self := ue.servingAMF
	guami, ok := uePolicyGuami(self.ServedGuamiList, guti)
	if !ok {
		return 0
	}
	plmn := *guami.PlmnId
	guami.PlmnId = &plmn
	s.request = models.Pcf_UEPolCtrl_PolicyAssociationRequest{
		Supi: ue.Supi, ServingNfId: self.NfId, Guami: &guami, ServingPlmn: &plmn,
		AccessType: access, SuppFeat: "0",
		NotificationUri: observer.CallbackRoot() + "/ue-policy/",
	}
	if len(s.raw) != 0 {
		s.request.UePolReq = base64.StdEncoding.EncodeToString(s.raw)
	}
	s.pcfID = ue.PcfId
	s.secure = ue.SecurityContextIsValid()
	s.accepted = true
	s.acceptedRevision = s.registration
	s.demand = !s.blocked
	ue.emitPolicyRegistration(observer, access, s)
	return s.registration
}

// uePolicyGuami selects the "guami" attribute of the UE policy association
// request (TS 29.525 V17.11.0 clause 4.2.2.1). The PCF may use it to subscribe
// to AMF status changes (TS 29.518 V17.18.0 clause 5.2.2.5.1), so it is the
// served GUAMI that the UE's 5G-GUTI was allocated from (TS 23.003 V17.11.0
// clause 2.10.1: <5G-GUTI> = <GUAMI><5G-TMSI>, 32-bit 5G-TMSI, i.e. 8 hex
// digits in this AMF's string form). Without such a 5G-GUTI it falls back to
// ServedGuamiList[0], the GUAMI that new 5G-GUTIs are allocated from.
func uePolicyGuami(served []models.Guami, guti string) (models.Guami, bool) {
	const tmsiDigits = 8
	for _, guami := range served {
		if guami.PlmnId == nil {
			continue
		}
		prefix := guami.PlmnId.Mcc + guami.PlmnId.Mnc + guami.AmfId
		if len(guti) == len(prefix)+tmsiDigits && strings.EqualFold(guti[:len(prefix)], prefix) {
			return guami, true
		}
	}
	if len(served) == 0 || served[0].PlmnId == nil {
		return models.Guami{}, false
	}
	return served[0], true
}

func (ue *AmfUe) CompleteUePolicyRegistration(access models.AccessType, token uint64, verified bool) {
	observer := ue.policyRegistrationObserver()
	if observer == nil || !verified {
		return
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	s := ue.policyRegistrationAccess(access)
	if token == 0 || token != s.registration || s.acceptedRevision != s.registration || s.blocked {
		return
	}
	s.confirmed = true
	ue.emitPolicyRegistration(observer, access, s)
}

func (ue *AmfUe) UePolicyRegistrationRevision(access models.AccessType) uint64 {
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	return ue.policyRegistrationAccess(access).registration
}

func (ue *AmfUe) UePolicyRegistrationUnconfirmed(access models.AccessType, token uint64) {
	observer := ue.policyRegistrationObserver()
	if observer == nil {
		return
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	s := ue.policyRegistrationAccess(access)
	if token == 0 || token != s.registration {
		return
	}
	s.confirmed = false
	ue.emitPolicyRegistration(observer, access, s)
}

// UePolicyConnectionChanged uses stored security/confirmation evidence. It does
// not read NAS security fields from a timer/NGAP goroutine.
func (ue *AmfUe) UePolicyConnectionChanged(access models.AccessType) {
	observer := ue.policyRegistrationObserver()
	if observer == nil {
		return
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	ue.emitPolicyRegistration(observer, access, ue.policyRegistrationAccess(access))
}

// WithUePolicyCreateAdmission serializes the last live readiness check with
// producer updates and BeginCreate. commit must be local and nonblocking, and
// acquires ownership -> coordinator -> association, never the reverse.
func (ue *AmfUe) WithUePolicyCreateAdmission(access UePolicyAccessMask, revision uint64, commit func() error) error {
	if ue.policyRegistrationObserver() == nil {
		return commit()
	}
	an := models.AccessType_3_GPP_ACCESS
	if access == UePolicyAccessNon3GPP {
		an = models.AccessType_NON_3_GPP_ACCESS
	}
	ue.uePolicyRegistration.mu.Lock()
	defer ue.uePolicyRegistration.mu.Unlock()
	s := ue.policyRegistrationAccess(an)
	e, valid := ue.policyRegistrationEvent(an, s)
	if !valid || s.registration != revision || !e.Ready {
		if valid && s.registration == revision && !e.Ready {
			ue.policyRegistrationObserver().ObserveRegistration(ue, s.request.Supi, e)
		}
		return ErrUePolicyStale
	}
	return commit()
}

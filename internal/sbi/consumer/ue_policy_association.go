package consumer

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/models"
	"github.com/free5gc/openapi/pcf/UEPolCtrl"
	sbi_metrics "github.com/free5gc/util/metrics/sbi"
)

const (
	uePolicyOperationTimeout = 5 * time.Second
	// Match the reference PCF's 128 KiB request limit. Allow room for its echoed
	// request plus response metadata; token and error bodies share this finite cap.
	uePolicyRequestLimit  = 128 << 10
	uePolicyResponseLimit = 256 << 10
	uePolicyJSONMediaType = "application/json"
)

var (
	ErrUePolicyDisabled       = errors.New("URSP association consumer is disabled")
	ErrUePolicyInvalidRequest = errors.New("invalid UE policy request or resource URI")
	ErrUePolicyProtocol       = errors.New("invalid UE policy peer response")
	ErrUePolicyBodyLimit      = errors.New("UE policy body exceeds size limit")
	uePolicyPLMNPattern       = regexp.MustCompile(`^[0-9]{3}$`)
	uePolicyMNCPattern        = regexp.MustCompile(`^[0-9]{2,3}$`)
	uePolicyAMFIDPattern      = regexp.MustCompile(`^[0-9a-fA-F]{6}$`)
	uePolicyFeaturePattern    = regexp.MustCompile(`^[0-9a-fA-F]+$`)
)

// Result, not Err, describes remote resource existence. Even a protocol error
// after 201 can carry a successful result that must be passed to FinishCreate.
// RawBody and Problem are diagnostic data; never log them or the request body.
type UePolicyCreateResponse struct {
	Result     amf_context.UePolicyCreateResult
	Policy     *models.Pcf_UEPolCtrl_PolicyAssociation
	StatusCode int
	Location   string
	RawBody    []byte
	Problem    *models.ProblemDetails
	Err        error
}

type UePolicyDeleteOutcome uint8

const (
	UePolicyDeleteConfirmedDeleted UePolicyDeleteOutcome = iota + 1
	// TS 29.525 V17.11.0 clause 5.7.3 identifies an absent UE policy association.
	UePolicyDeleteConfirmedAbsent
	UePolicyDeleteUnconfirmed
)

type UePolicyDeleteResponse struct {
	Outcome    UePolicyDeleteOutcome
	StatusCode int
	RawBody    []byte
	Problem    *models.ProblemDetails
	Err        error
}

// ContextResult only translates the observed outcome. It neither reserves work
// nor changes any Association Context; the coordinator must still call Finish.
func (r UePolicyDeleteResponse) ContextResult() amf_context.UePolicyDeleteResult {
	if r.Outcome == UePolicyDeleteConfirmedDeleted || r.Outcome == UePolicyDeleteConfirmedAbsent {
		return amf_context.UePolicyDeleteCompleted
	}
	return amf_context.UePolicyDeleteRetry
}

// The wrapper supplies a per-configuration redirect policy to CallAPI, which
// copies the existing HTTP client and preserves startup TLS/HTTP2 settings.
type uePolicyNoRedirectConfiguration struct{ openapi.Configuration }

func (*uePolicyNoRedirectConfiguration) RedirectPolicy() openapi.RedirectPolicy {
	return openapi.RejectRedirects
}

type uePolicyClient struct {
	configuration *uePolicyNoRedirectConfiguration
}

func (s *npcfService) getUePolicyClient(root string) *uePolicyClient {
	s.uePolicyMu.RLock()
	client := s.uePolicyClients[root]
	s.uePolicyMu.RUnlock()
	if client != nil {
		return client
	}
	s.uePolicyMu.Lock()
	defer s.uePolicyMu.Unlock()
	if client = s.uePolicyClients[root]; client != nil {
		return client
	}
	cfg := UEPolCtrl.NewConfiguration()
	cfg.SetBasePath(root)
	cfg.SetMetrics(sbi_metrics.SbiMetricHook)
	cfg.SetHTTPClient(newUePolicyHTTPClient(s.consumer.Config()))
	client = &uePolicyClient{configuration: &uePolicyNoRedirectConfiguration{cfg}}
	s.uePolicyClients[root] = client
	return client
}

func uePolicyValidPLMN(plmn *models.PlmnIdNid) bool {
	return plmn != nil && uePolicyPLMNPattern.MatchString(plmn.Mcc) && uePolicyMNCPattern.MatchString(plmn.Mnc)
}

func validateUePolicyCreate(request *models.Pcf_UEPolCtrl_PolicyAssociationRequest) error {
	// TS 29.525 Rel-17: M fields plus GUAMI and servingNfId for AMF consumers.
	if strings.TrimSpace(request.Supi) == "" || !uePolicyAbsoluteURI(request.NotificationUri) ||
		!uePolicyFeaturePattern.MatchString(request.SuppFeat) || !uePolicyNFInstanceID(request.ServingNfId) ||
		request.Guami == nil || !uePolicyValidPLMN(request.Guami.PlmnId) ||
		!uePolicyAMFIDPattern.MatchString(request.Guami.AmfId) {
		return ErrUePolicyInvalidRequest
	}
	u, err := url.Parse(request.NotificationUri)
	if err != nil || !uePolicyPathSegmentsValid(u.EscapedPath()) {
		return ErrUePolicyInvalidRequest
	}
	for _, segment := range strings.Split(u.Path, "/") {
		if segment == "am-policy" {
			return ErrUePolicyInvalidRequest
		}
	}
	if request.ServingPlmn != nil && !uePolicyValidPLMN(request.ServingPlmn) {
		return ErrUePolicyInvalidRequest
	}
	if request.AccessType != "" && request.AccessType != models.AccessType_3_GPP_ACCESS &&
		request.AccessType != models.AccessType_NON_3_GPP_ACCESS {
		return ErrUePolicyInvalidRequest
	}
	if request.HPcfId != "" && !uePolicyNFInstanceID(request.HPcfId) {
		return ErrUePolicyInvalidRequest
	}
	if request.UePolReq != "" {
		if _, err = base64.StdEncoding.Strict().DecodeString(request.UePolReq); err != nil {
			return ErrUePolicyInvalidRequest
		}
	}
	return nil
}

// Do not expose transport URLs, token responses, SUPIs or peer error text.
func uePolicySafeError(stage string, err error) error {
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("UE policy %s: %w", stage, context.Canceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("UE policy %s: %w", stage, context.DeadlineExceeded)
	}
	return fmt.Errorf("UE policy %s failed", stage)
}

func readUePolicyBody(response *http.Response) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(response.Body, uePolicyResponseLimit+1))
	if len(body) > uePolicyResponseLimit {
		return body[:uePolicyResponseLimit], ErrUePolicyBodyLimit
	}
	if err != nil {
		return body, uePolicySafeError("response read", err)
	}
	return body, nil
}

func uePolicyJSON(response *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.StatusCode == http.StatusCreated || response.StatusCode == http.StatusOK {
		return err == nil && mediaType == uePolicyJSONMediaType
	}
	return err == nil && (mediaType == uePolicyJSONMediaType || mediaType == "application/problem+json")
}

func uePolicyProblem(response *http.Response, body []byte) *models.ProblemDetails {
	var problem *models.ProblemDetails
	if !uePolicyJSON(response) || json.Unmarshal(body, &problem) != nil {
		return nil
	}
	return problem
}

// Only an unambiguous 404 identifying the missing association confirms absence
// (TS 29.525 V17.11.0 clause 5.7.3). The body must already be fully read.
func uePolicyDeleteConfirmedAbsent(status int, problem *models.ProblemDetails, body []byte) bool {
	if status != http.StatusNotFound || problem == nil || problem.Cause != "POLICY_ASSOCIATION_NOT_FOUND" {
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	seenStatus, seenCause := false, false
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return false
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return false
		}
		switch {
		case strings.EqualFold(key.(string), "status"):
			var code int
			if seenStatus || string(value) == "null" || json.Unmarshal(value, &code) != nil || code != http.StatusNotFound {
				return false
			}
			seenStatus = true
		case strings.EqualFold(key.(string), "cause"):
			if seenCause {
				return false
			}
			seenCause = true
		}
	}
	return true
}

// Only explicit rejection causes in the reference PCF contract establish a
// definite rejection. An arbitrary 4xx (including proxy HTML) is not evidence.
func uePolicyCreateRejected(status int, problem *models.ProblemDetails) bool {
	if problem == nil || int(problem.Status) != status {
		return false
	}
	// TS 29.500 V17.16.0 clause 5.2.7.2: an operation the PCF does not support
	// is rejected with 501 Not Implemented (no cause needed). A PCF without
	// Npcf_UEPolicyControl, or with URSP disabled, never created anything; the
	// matching ProblemDetails status shows that the PCF itself answered.
	if status == http.StatusNotImplemented {
		return true
	}
	if status == http.StatusConflict {
		return problem.Cause == "ASSOCIATION_EXISTS"
	}
	if status != http.StatusBadRequest {
		return false
	}
	switch problem.Cause {
	case "MANDATORY_IE_MISSING", "INVALID_MSG_FORMAT", "INVALID_SUPPORTED_FEATURES",
		"INVALID_NOTIFICATION_URI", "INVALID_PLMN", "USER_UNKNOWN", "ERROR_REQUEST_PARAMETERS":
		return true
	default:
		return false
	}
}

func (s *npcfService) UEPolicyControlCreate(
	ctx context.Context, pcf amf_context.UePolicyPCF, request models.Pcf_UEPolCtrl_PolicyAssociationRequest,
) UePolicyCreateResponse {
	out := UePolicyCreateResponse{Result: amf_context.UePolicyCreateResult{Outcome: amf_context.UePolicyCreateFailed}}
	if !s.consumer.Config().GetUrspEnabled() {
		out.Err = ErrUePolicyDisabled
		return out
	}
	path, err := uePolicyCollectionURI(pcf)
	if ctx == nil || err != nil || validateUePolicyCreate(&request) != nil {
		out.Err = ErrUePolicyInvalidRequest
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, uePolicyOperationTimeout)
	defer cancel()
	if err = ctx.Err(); err != nil {
		out.Err = err
		return out
	}
	// Marshal before acquiring a token; the immutable bytes also isolate HTTP I/O
	// from caller-owned nested models. Callers must not mutate inputs during marshal.
	body, err := json.Marshal(request)
	if err != nil {
		out.Err = ErrUePolicyInvalidRequest
		return out
	}
	if len(body) > uePolicyRequestLimit {
		out.Err = ErrUePolicyBodyLimit
		return out
	}
	client := s.getUePolicyClient(pcf.APIRoot)
	ctx, err = uePolicyAssociationTokenContext(ctx, s.consumer.Context(), pcf.NFInstanceID,
		client.configuration.HTTPClient())
	if err != nil {
		out.Err = uePolicySafeError("token", err)
		return out
	}
	if err = ctx.Err(); err != nil {
		out.Err = err
		return out
	}
	httpRequest, err := openapi.PrepareRequest(ctx, client.configuration, path, http.MethodPost, json.RawMessage(body),
		map[string]string{"Content-Type": uePolicyJSONMediaType, "Accept": "application/json, application/problem+json"},
		nil, nil, "", "", nil)
	if err != nil {
		out.Err = uePolicySafeError("request preparation", err)
		return out
	}
	if err = ctx.Err(); err != nil {
		out.Err = err
		return out
	}
	// Once handed to the transport, failures conservatively mean unknown outcome.
	out.Result.Outcome = amf_context.UePolicyCreateUncertain
	response, err := openapi.CallAPI(client.configuration, httpRequest)
	if err != nil || response == nil {
		out.Err = uePolicySafeError("create transport", err)
		return out
	}
	//nolint:errcheck // Close cannot reverse the observed remote resource outcome.
	defer response.Body.Close()
	out.StatusCode, out.Location = response.StatusCode, response.Header.Get("Location")
	if out.StatusCode == http.StatusCreated {
		ref, locationErr := validateUePolicyAssociationURI(pcf, amf_context.UePolicyAssociationRef{URI: out.Location})
		if locationErr == nil {
			out.Result = amf_context.UePolicyCreateResult{Outcome: amf_context.UePolicyCreateSucceeded, Association: ref}
		}
	}
	out.RawBody, err = readUePolicyBody(response)
	if err != nil {
		out.Err = err
		return out
	}
	if out.StatusCode == http.StatusCreated {
		if out.Result.Outcome != amf_context.UePolicyCreateSucceeded || !uePolicyJSON(response) ||
			json.Unmarshal(out.RawBody, &out.Policy) != nil || out.Policy == nil ||
			!uePolicyFeaturePattern.MatchString(out.Policy.SuppFeat) {
			out.Err = ErrUePolicyProtocol
		}
		return out
	}
	out.Problem = uePolicyProblem(response, out.RawBody)
	if uePolicyCreateRejected(out.StatusCode, out.Problem) {
		out.Result.Outcome = amf_context.UePolicyCreateFailed
	}
	out.Err = fmt.Errorf("UE policy create HTTP %d", out.StatusCode)
	return out
}

func (s *npcfService) UEPolicyControlDelete(
	ctx context.Context, pcf amf_context.UePolicyPCF, association amf_context.UePolicyAssociationRef,
) UePolicyDeleteResponse {
	out := UePolicyDeleteResponse{Outcome: UePolicyDeleteUnconfirmed}
	if !s.consumer.Config().GetUrspEnabled() {
		out.Err = ErrUePolicyDisabled
		return out
	}
	ref, err := validateUePolicyAssociationURI(pcf, association)
	if ctx == nil || err != nil {
		out.Err = ErrUePolicyInvalidRequest
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, uePolicyOperationTimeout)
	defer cancel()
	if err = ctx.Err(); err != nil {
		out.Err = err
		return out
	}
	client := s.getUePolicyClient(pcf.APIRoot)
	ctx, err = uePolicyAssociationTokenContext(ctx, s.consumer.Context(), pcf.NFInstanceID,
		client.configuration.HTTPClient())
	if err != nil {
		out.Err = uePolicySafeError("token", err)
		return out
	}
	if err = ctx.Err(); err != nil {
		out.Err = err
		return out
	}
	request, err := openapi.PrepareRequest(ctx, client.configuration, ref.URI, http.MethodDelete, nil,
		map[string]string{"Accept": "application/json, application/problem+json"}, nil, nil, "", "", nil)
	if err != nil {
		out.Err = uePolicySafeError("request preparation", err)
		return out
	}
	response, err := openapi.CallAPI(client.configuration, request)
	if err != nil || response == nil {
		out.Err = uePolicySafeError("delete transport", err)
		return out
	}
	//nolint:errcheck // Close cannot reverse the observed remote resource outcome.
	defer response.Body.Close()
	out.StatusCode = response.StatusCode
	if response.StatusCode == http.StatusNoContent {
		out.Outcome = UePolicyDeleteConfirmedDeleted
	}
	out.RawBody, out.Err = readUePolicyBody(response)
	if out.Err != nil || out.Outcome == UePolicyDeleteConfirmedDeleted {
		return out
	}
	out.Problem = uePolicyProblem(response, out.RawBody)
	if uePolicyDeleteConfirmedAbsent(out.StatusCode, out.Problem, out.RawBody) {
		out.Outcome = UePolicyDeleteConfirmedAbsent
		return out
	}
	out.Err = fmt.Errorf("UE policy delete HTTP %d", out.StatusCode)
	return out
}

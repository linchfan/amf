package context

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/free5gc/openapi/models"
)

func TestUePolicyGuamiFromGuti(t *testing.T) {
	first := models.Guami{AmfId: "cafe00", PlmnId: &models.PlmnIdNid{Mcc: "208", Mnc: "93"}}
	second := models.Guami{AmfId: "cafe01", PlmnId: &models.PlmnIdNid{Mcc: "208", Mnc: "93"}}
	threeDigitMnc := models.Guami{AmfId: "cafe01", PlmnId: &models.PlmnIdNid{Mcc: "208", Mnc: "930"}}
	served := []models.Guami{first, second, threeDigitMnc}
	for _, tc := range []struct {
		name, guti string
		want       models.Guami
	}{
		{"second served GUAMI", "20893cafe010000002a", second},
		{"AMF ID in upper case", "20893CAFE010000002a", second},
		{"three-digit MNC", "208930cafe010000002a", threeDigitMnc},
		{"no 5G-GUTI yet", "", first},
		{"5G-GUTI of another AMF", "20893beef000000002a", first},
		{"not a 5G-GUTI of this length", "20893cafe01", first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := uePolicyGuami(served, tc.guti)
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
	_, ok := uePolicyGuami(nil, "20893cafe000000002a")
	require.False(t, ok)
	_, ok = uePolicyGuami([]models.Guami{{AmfId: "cafe00"}}, "")
	require.False(t, ok, "no PLMN to fall back to")
}

// Before ursp/docs-and-logs the request always carried ServedGuamiList[0],
// also for a UE whose 5G-GUTI was allocated from another served GUAMI.
func TestUePolicyRegistrationGuamiFollowsGuti(t *testing.T) {
	ue, r := policyRegistrationFixture()
	access := models.AccessType_3_GPP_ACCESS
	ue.servingAMF.ServedGuamiList = append(ue.servingAMF.ServedGuamiList,
		models.Guami{AmfId: "cafe01", PlmnId: &models.PlmnIdNid{Mcc: "466", Mnc: "92"}})
	ue.SetGuti("46692cafe0100000001")
	ue.BeginUePolicyRegistration(access)
	require.NotZero(t, ue.AcceptUePolicyRegistration(access))
	request := r.last(t).Request
	require.Equal(t, "cafe01", request.Guami.AmfId)
	require.Equal(t, models.PlmnIdNid{Mcc: "466", Mnc: "92"}, *request.Guami.PlmnId)
	require.Equal(t, request.Guami.PlmnId, request.ServingPlmn)
	ue.servingAMF.ServedGuamiList[1].PlmnId.Mcc = "999"
	require.Equal(t, "466", request.Guami.PlmnId.Mcc, "the request owns a copy")
}

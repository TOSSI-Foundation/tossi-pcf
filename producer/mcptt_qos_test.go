// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-pcf/util"
)

// An MCPTT session (the AF names the MCPTT ID) gets the mission critical 5QIs; any other keeps the media type's.
func TestMcpttSessionsGetTheMissionCritical5QIs(t *testing.T) {
	mcptt := &models.AppSessionContextReqData{McpttId: openapi.PtrString("sip:001010100007488@ims.example")}
	plain := &models.AppSessionContextReqData{}
	comp := func(mt models.MediaType) *models.MediaComponent { return &models.MediaComponent{MedType: &mt} }
	for _, tc := range []struct {
		name string
		asc  *models.AppSessionContextReqData
		mt   models.MediaType
		want int32
	}{
		{"mcptt voice", mcptt, models.MEDIATYPE_AUDIO, 65},
		{"mcptt floor control", mcptt, models.MEDIATYPE_APPLICATION, 65},
		{"mcptt signalling", mcptt, models.MEDIATYPE_CONTROL, 69},
		{"mcvideo video", mcptt, models.MEDIATYPE_VIDEO, 67},
		{"ims voice stays", plain, models.MEDIATYPE_AUDIO, 1},
		{"no request", nil, models.MEDIATYPE_VIDEO, 2},
	} {
		if got := mediaComponent5qi(tc.asc, comp(tc.mt)); got != tc.want {
			t.Errorf("%s: 5QI %d, want %d", tc.name, got, tc.want)
		}
	}
}

// A 5QI 65 rule is a GBR one: its QoS data carries the bit rates the AF asked for (the radio guarantees them), and
// mission critical flows get the highest ARP priority.
func TestAnMcpttVoiceRuleHasBitRatesAndTheHighestArp(t *testing.T) {
	smPolicy := newCombinedMediaTestPolicy()
	ul, dl := 1e6, 1e6
	smPolicy.RemainGbrUL, smPolicy.RemainGbrDL = &ul, &dl
	sub := models.MediaSubComponent{FNum: 1, FDescs: []string{
		"permit out 17 from 192.168.1.111 40004 to 172.250.0.15 51000", "permit in 17 from 172.250.0.15 51000 to 192.168.1.111 40004"}}
	audio := models.MEDIATYPE_AUDIO
	comp := models.MediaComponent{MedCompN: 1, MedType: &audio, MedSubComps: &map[string]models.MediaSubComponent{"1": sub},
		MarBwDl: openapi.PtrString("100 Kbps"), MarBwUl: openapi.PtrString("100 Kbps"),
		MirBwDl: openapi.PtrString("100 Kbps"), MirBwUl: openapi.PtrString("100 Kbps")}
	flows, err := getFlowInfos(&sub)
	if err != nil {
		t.Fatal(err)
	}
	rule, problem := handleCombinedMediaSubComponents(smPolicy, &comp, []models.MediaSubComponent{sub}, util.FiveQIMcpttVoice, flows)
	if problem != nil {
		t.Fatalf("%+v", problem)
	}
	q, ok := (*smPolicy.PolicyDecision.QosDecs)[rule.RefQosData[0]]
	if !ok {
		t.Fatal("no QoS data for the rule")
	}
	if q.GetVar5qi() != 65 || q.GetGbrDl() == "" || q.GetGbrUl() == "" || q.GetMaxbrDl() == "" {
		t.Fatalf("QoS data %+v: want 5QI 65 with GBR and MBR set", q)
	}
	if p := q.Arp.GetPriorityLevel(); p != util.ArpPriorityMission {
		t.Fatalf("ARP priority %d, want %d", p, util.ArpPriorityMission)
	}
	if !util.IsGBR5QI(65) || util.IsGBR5QI(69) || !util.IsGBR5QI(1) || util.IsGBR5QI(9) {
		t.Fatal("GBR table")
	}
}

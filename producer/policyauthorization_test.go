// Copyright (c) 2026 Intel Corporation
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	pcfContext "github.com/TOSSI-Foundation/tossi-pcf/context"
	"github.com/TOSSI-Foundation/tossi-pcf/util"
)

func newCombinedMediaTestPolicy() *pcfContext.UeSmPolicyData {
	return &pcfContext.UeSmPolicyData{
		PolicyDecision: &models.SmPolicyDecision{
			PccRules: make(map[string]models.PccRule),
		},
		PackFiltMapToPccRuleId: make(map[string]string),
		PackFiltIdGenarator:    1,
		PccRuleIdGenarator:     1,
	}
}

func TestSendAppSessionEventNotificationUsesExactCallbackURI(t *testing.T) {
	received := make(chan models.EventsNotification, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/notify" {
			t.Fatalf("unexpected callback path %q", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method %q", r.Method)
		}
		var notification models.EventsNotification
		if err := json.NewDecoder(r.Body).Decode(&notification); err != nil {
			t.Fatalf("failed to decode event notification: %v", err)
		}
		received <- notification
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	appSession := &pcfContext.AppSessionData{
		AppSessionId: "app-session-1",
		EventUri:     server.URL + "/notify",
	}
	request := models.NewEventsNotification("", []models.AfEventNotification{{Event: models.AFEVENTPCF_ACCESS_TYPE_CHANGE}})

	SendAppSessionEventNotification(appSession, *request)

	select {
	case notification := <-received:
		wantEvSubsURI := util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSession.AppSessionId) + "/events-subscription"
		if notification.EvSubsUri != wantEvSubsURI {
			t.Fatalf("unexpected evSubsUri %q", notification.EvSubsUri)
		}
	default:
		t.Fatal("expected callback request")
	}
}

func TestSendAppSessionTerminationUsesExactCallbackURI(t *testing.T) {
	received := make(chan models.TerminationInfo, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/terminate" {
			t.Fatalf("unexpected callback path %q", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method %q", r.Method)
		}
		var terminationInfo models.TerminationInfo
		if err := json.NewDecoder(r.Body).Decode(&terminationInfo); err != nil {
			t.Fatalf("failed to decode termination info: %v", err)
		}
		received <- terminationInfo
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	ascReqData := models.NewAppSessionContextReqData("", "")
	ascReqData.SetNotifUri(server.URL + "/terminate")
	appSessionContext := models.NewAppSessionContext()
	appSessionContext.SetAscReqData(*ascReqData)
	appSession := &pcfContext.AppSessionData{
		AppSessionId:      "app-session-2",
		AppSessionContext: appSessionContext,
	}
	request := *models.NewTerminationInfo(models.TERMINATIONCAUSE_PDU_SESSION_TERMINATION, "")

	SendAppSessionTermination(appSession, request)

	select {
	case terminationInfo := <-received:
		wantResURI := util.GetResourceUri(models.SERVICENAME_NPCF_POLICYAUTHORIZATION, appSession.AppSessionId)
		if terminationInfo.ResUri != wantResURI {
			t.Fatalf("unexpected resUri %q", terminationInfo.ResUri)
		}
	default:
		t.Fatal("expected callback request")
	}
}

func TestHandleCombinedMediaSubComponentsCreatesRuleAndUsesActiveStatus(t *testing.T) {
	smPolicy := newCombinedMediaTestPolicy()
	medComp := &models.MediaComponent{FStatus: models.FLOWSTATUS_REMOVED.Ptr()}
	medSubComps := []models.MediaSubComponent{
		{FNum: 1, FStatus: models.FLOWSTATUS_REMOVED.Ptr()},
		{FNum: 2, FStatus: models.FLOWSTATUS_ENABLED.Ptr()},
	}
	flowInfos := []models.FlowInformation{
		{FlowDescription: openapi.PtrString("permit out ip from any to 10.0.0.1")},
		{FlowDescription: openapi.PtrString("permit in ip from 10.0.0.1 to any")},
	}

	pccRule, problemDetails := handleCombinedMediaSubComponents(smPolicy, medComp, medSubComps, 9, flowInfos)
	if problemDetails != nil {
		t.Fatalf("unexpected problem details: %+v", problemDetails)
	}
	if pccRule == nil {
		t.Fatal("expected a PCC rule to be created")
		return
	}
	if got, want := pccRule.GetPccRuleId(), "1"; got != want {
		t.Fatalf("unexpected PCC rule ID %q, want %q", got, want)
	}
	if got := len(pccRule.FlowInfos); got != len(flowInfos) {
		t.Fatalf("unexpected flow count %d, want %d", got, len(flowInfos))
	}
	for index, flowInfo := range pccRule.FlowInfos {
		if got, want := flowInfo.GetPackFiltId(), util.GetPackFiltId(int32(1+index)); got != want {
			t.Fatalf("unexpected PackFiltId at index %d: %q, want %q", index, got, want)
		}
		if got := smPolicy.PackFiltMapToPccRuleId[flowInfo.GetPackFiltId()]; got != pccRule.GetPccRuleId() {
			t.Fatalf("unexpected PackFilt mapping for %q: %q", flowInfo.GetPackFiltId(), got)
		}
	}
	if smPolicy.PolicyDecision.TraffContDecs == nil {
		t.Fatal("expected Traffic Control data to be created")
	}
	tcData, ok := (*smPolicy.PolicyDecision.TraffContDecs)[pccRule.RefTcData[0]]
	if !ok {
		t.Fatalf("expected Traffic Control data %q to exist", pccRule.RefTcData[0])
	}
	if got, want := tcData.GetFlowStatus(), models.FLOWSTATUS_ENABLED; got != want {
		t.Fatalf("unexpected flow status %q, want %q", got, want)
	}
}

func TestHandleCombinedMediaSubComponentsReusesExistingRuleAndAddsNewFlow(t *testing.T) {
	smPolicy := newCombinedMediaTestPolicy()
	existingRule := util.CreatePccRule(7, 10, []models.FlowInformation{{
		FlowDescription: openapi.PtrString("permit out ip from any to 10.0.0.1"),
		PackFiltId:      openapi.PtrString("77"),
	}}, "")
	smPolicy.PolicyDecision.PccRules[existingRule.GetPccRuleId()] = *existingRule
	smPolicy.PackFiltMapToPccRuleId["77"] = existingRule.GetPccRuleId()
	smPolicy.PackFiltIdGenarator = 5

	flowInfos := []models.FlowInformation{
		{FlowDescription: openapi.PtrString("permit out ip from any to 10.0.0.1")},
		{FlowDescription: openapi.PtrString("permit in ip from 10.0.0.1 to any")},
	}

	pccRule, problemDetails := handleCombinedMediaSubComponents(
		smPolicy,
		&models.MediaComponent{},
		[]models.MediaSubComponent{{FNum: 1, FStatus: models.FLOWSTATUS_ENABLED.Ptr()}},
		9,
		flowInfos,
	)
	if problemDetails != nil {
		t.Fatalf("unexpected problem details: %+v", problemDetails)
	}
	if got, want := pccRule.GetPccRuleId(), existingRule.GetPccRuleId(); got != want {
		t.Fatalf("unexpected reused PCC rule ID %q, want %q", got, want)
	}
	if got := len(pccRule.FlowInfos); got != 2 {
		t.Fatalf("unexpected flow count %d, want 2", got)
	}
	if got, want := pccRule.FlowInfos[1].GetPackFiltId(), "5"; got != want {
		t.Fatalf("unexpected new PackFiltId %q, want %q", got, want)
	}
	if got := smPolicy.PackFiltMapToPccRuleId["5"]; got != existingRule.GetPccRuleId() {
		t.Fatalf("unexpected PackFilt mapping for new flow: %q", got)
	}
	if got := smPolicy.PccRuleIdGenarator; got != 1 {
		t.Fatalf("expected PCC rule generator to remain unchanged, got %d", got)
	}
}

func TestGetMaxPccRuleIdNum(t *testing.T) {
	tests := []struct {
		name     string
		pccRules map[string]models.PccRule
		want     int32
	}{
		{
			name: "prefers highest full numeric id",
			pccRules: map[string]models.PccRule{
				"0":     {},
				"12":    {},
				"1-foo": {},
			},
			want: 12,
		},
		{
			name: "accepts legacy prefixed ids",
			pccRules: map[string]models.PccRule{
				"PccRuleId-0": {},
				"PccRuleId-9": {},
			},
			want: 9,
		},
		{
			name: "falls back when no numeric ids found",
			pccRules: map[string]models.PccRule{
				"rule-a": {},
				"rule-b": {},
			},
			want: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := getMaxPccRuleIdNum(tc.pccRules); got != tc.want {
				t.Fatalf("getMaxPccRuleIdNum() = %d, want %d", got, tc.want)
			}
		})
	}
}

// Live 2026-11-11: the IMS's update of a call's media (PATCH app-session, sent for every video call) has media
// sub-components without an event subscription; the conversion dereferenced it and the PCF answered 500. An update
// shaped like the IMS's converts, with no event subscription and no routing requirement invented.
func TestAnUpdateWithoutEventSubscriptionsConverts(t *testing.T) {
	body := []byte(`{"medComponents":{"1":{"medCompN":1,"medType":"AUDIO","marBwDl":"64 Kbps","marBwUl":"64 Kbps",
		"medSubComps":{"1":{"fNum":1,"fDescs":["permit out 17 from 10.45.0.2 49170 to 10.45.0.3 50000"]}}},
		"2":{"medCompN":2,"medType":"VIDEO","marBwDl":"1 Mbps","marBwUl":"1 Mbps",
		"medSubComps":{"1":{"fNum":1,"fDescs":["permit out 17 from 10.45.0.2 49172 to 10.45.0.3 50002"]}}}}}`)
	var upd models.AppSessionContextUpdateData
	if err := openapi.Decode(&upd, body, "application/json"); err != nil {
		t.Fatal(err)
	}
	for n, rm := range *upd.MedComponents {
		mc := transferMedCompRmToMedComp(&rm)
		sub := (*mc.MedSubComps)["1"]
		if mc.MedCompN != rm.MedCompN || len(sub.FDescs) != 1 || sub.EvSubsc != nil || mc.AfRoutReq != nil {
			t.Fatalf("component %s converted to %+v (sub %+v)", n, mc, sub)
		}
	}
}

// An event subscription that is present is still carried over, its absent parts left nil.
func TestAnUpdatesEventSubscriptionIsCarriedOver(t *testing.T) {
	body := []byte(`{"medComponents":{"1":{"medCompN":1,"medSubComps":{"1":{"fNum":1,
		"evSubsc":{"events":[{"event":"QOS_NOTIF"}],"notifUri":"http://af/notify","usgThres":{"totalVolume":1000}}}}}}}`)
	var upd models.AppSessionContextUpdateData
	if err := openapi.Decode(&upd, body, "application/json"); err != nil {
		t.Fatal(err)
	}
	rm := (*upd.MedComponents)["1"]
	ev := (*transferMedCompRmToMedComp(&rm).MedSubComps)["1"].EvSubsc
	if ev == nil || ev.GetNotifUri() != "http://af/notify" || ev.QosMon != nil || ev.UsgThres == nil ||
		ev.UsgThres.TotalVolume == nil || *ev.UsgThres.TotalVolume != 1000 {
		t.Fatalf("event subscription %+v", ev)
	}
}

// inPlaceSession is an app session as the create procedure leaves it: one AUDIO component (1, sub-component 1) whose
// PCC rule carries the offer's flows.
func inPlaceSession(t *testing.T, id string) (*pcfContext.AppSessionData, string) {
	t.Helper()
	smPolicy := newCombinedMediaTestPolicy()
	smPolicy.PcfUe = &pcfContext.UeContext{Supi: "imsi-001010000000001"}
	smPolicy.PolicyContext = &models.SmPolicyContextData{PduSessionId: 1}
	ul, dl := 1e6, 1e6
	smPolicy.RemainGbrUL, smPolicy.RemainGbrDL = &ul, &dl
	sub := models.MediaSubComponent{FNum: 1, FDescs: []string{
		"permit out 17 from 10.45.0.3 50000 to 10.45.0.2 49170", "permit in 17 from 10.45.0.2 49170 to 10.45.0.3 50000"}}
	audio := models.MEDIATYPE_AUDIO
	comp := models.MediaComponent{MedCompN: 1, MedType: &audio, MedSubComps: &map[string]models.MediaSubComponent{"1": sub}}
	flows, err := getFlowInfos(&sub)
	if err != nil {
		t.Fatal(err)
	}
	rule, problem := handleCombinedMediaSubComponents(smPolicy, &comp, []models.MediaSubComponent{sub}, mediaType5qi(&comp), flows)
	if problem != nil {
		t.Fatalf("%+v", problem)
	}
	req := models.AppSessionContextReqData{MedComponents: &map[string]models.MediaComponent{"1": comp}}
	s := &pcfContext.AppSessionData{
		AppSessionContext:    &models.AppSessionContext{AscReqData: *models.NewNullableAppSessionContextReqData(&req)},
		RelatedPccRuleIds:    map[string]string{"1-1": rule.GetPccRuleId()},
		PccRuleIdMapToCompId: map[string]string{rule.GetPccRuleId(): "1-1"},
		SmPolicyData:         smPolicy,
		AppSessionId:         id,
	}
	pcfContext.PCF_Self().AppSessionPool.Store(id, s)
	t.Cleanup(func() { pcfContext.PCF_Self().AppSessionPool.Delete(id) })
	return s, rule.GetPccRuleId()
}

func update(t *testing.T, medType, flows string) models.AppSessionContextUpdateData {
	t.Helper()
	var u models.AppSessionContextUpdateData
	body := `{"medComponents":{"1":{"medCompN":1,"medType":"` + medType + `","medSubComps":{"1":{"fNum":1,"fDescs":[` + flows + `]}}}}}`
	if err := openapi.Decode(&u, []byte(body), "application/json"); err != nil {
		t.Fatal(err)
	}
	return u
}

// Live 2026-11-11: the IMS's update at answer replaced the call's PCC rules; the SMF released the QoS flows and made
// new ones in one radio reconfiguration, the phones did not answer it and both were dropped. The update moves the
// existing rule's packet filters to the answer's ports and keeps the rule, its QoS and nothing deleted.
func TestAnUpdateMovesTheExistingRulesFiltersInPlace(t *testing.T) {
	s, ruleID := inPlaceSession(t, "inplace-1")
	smPolicy := s.SmPolicyData
	qos := smPolicy.PolicyDecision.PccRules[ruleID].RefQosData
	oldFilters := map[string]bool{}
	for _, f := range smPolicy.PolicyDecision.PccRules[ruleID].FlowInfos {
		oldFilters[f.GetPackFiltId()] = true
	}

	answer := `"permit out 17 from 10.45.0.3 50002 to 10.45.0.2 49170","permit in 17 from 10.45.0.2 49170 to 10.45.0.3 50002"`
	if problem, _ := ModAppSessionContextProcedure("inplace-1", update(t, "AUDIO", answer)); problem != nil {
		t.Fatalf("%+v", problem)
	}
	rules := smPolicy.PolicyDecision.PccRules
	rule, ok := rules[ruleID]
	if !ok || len(rules) != 1 {
		t.Fatalf("rules %v: want only %s, kept", rules, ruleID)
	}
	if len(rule.RefQosData) != 1 || rule.RefQosData[0] != qos[0] {
		t.Fatalf("QoS data %v, want %v kept", rule.RefQosData, qos)
	}
	for _, f := range rule.FlowInfos {
		if smPolicy.PackFiltMapToPccRuleId[f.GetPackFiltId()] != ruleID || oldFilters[f.GetPackFiltId()] {
			t.Fatalf("filter %s (%s) not a new filter of rule %s", f.GetPackFiltId(), f.GetFlowDescription(), ruleID)
		}
	}
	for id := range oldFilters {
		if _, still := smPolicy.PackFiltMapToPccRuleId[id]; still {
			t.Fatalf("old filter %s still mapped", id)
		}
	}
	if s.RelatedPccRuleIds["1-1"] != ruleID {
		t.Fatalf("related rules %v", s.RelatedPccRuleIds)
	}

	// the same update again changes nothing: the filters keep their ids
	before := rules[ruleID].FlowInfos
	ModAppSessionContextProcedure("inplace-1", update(t, "AUDIO", answer))
	if after := smPolicy.PolicyDecision.PccRules[ruleID].FlowInfos; after[0].GetPackFiltId() != before[0].GetPackFiltId() {
		t.Fatal("an unchanged update moved the filters")
	}
}

// A component whose media type now needs another 5QI is still removed and re-created.
func TestAnUpdateThatChangesTheMediaTypeRecreatesTheRule(t *testing.T) {
	s, ruleID := inPlaceSession(t, "inplace-2")
	video := `"permit out 17 from 10.45.0.3 50010 to 10.45.0.2 49180","permit in 17 from 10.45.0.2 49180 to 10.45.0.3 50010"`
	if problem, _ := ModAppSessionContextProcedure("inplace-2", update(t, "VIDEO", video)); problem != nil {
		t.Fatalf("%+v", problem)
	}
	if _, still := s.SmPolicyData.PolicyDecision.PccRules[ruleID]; still {
		t.Fatalf("rule %s kept for a media type change", ruleID)
	}
	if len(s.SmPolicyData.PolicyDecision.PccRules) != 1 {
		t.Fatalf("rules %v, want one new rule", s.SmPolicyData.PolicyDecision.PccRules)
	}
}

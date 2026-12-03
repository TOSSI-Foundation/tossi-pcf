// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

// A rule removed when a call ends is named in the notification as an empty entry, with its QoS
// data, so the SMF withdraws the rule and the flow. The rules that stay are sent unchanged.
func TestWithDeletionsNamesRemovedRulesAsEmptyEntries(t *testing.T) {
	qosDecs := map[string]models.QosData{"1": {QosId: "1"}}
	decision := &models.SmPolicyDecision{
		PccRules: map[string]models.PccRule{"1": {PccRuleId: "1"}},
		QosDecs:  &qosDecs,
	}
	deletedQos := map[string]models.QosData{"3": {}}
	deleted := &models.SmPolicyDecision{
		PccRules: map[string]models.PccRule{"3": {}},
		QosDecs:  &deletedQos,
	}

	out := withDeletions(decision, deleted)

	if rule, ok := out.PccRules["3"]; !ok || rule.GetPccRuleId() != "" {
		t.Errorf("removed rule 3 is not an empty entry: %+v (present %v)", rule, ok)
	}
	if rule := out.PccRules["1"]; rule.GetPccRuleId() != "1" {
		t.Errorf("kept rule 1 changed: %+v", rule)
	}
	if qos, ok := out.GetQosDecs()["3"]; !ok || qos.GetQosId() != "" {
		t.Errorf("removed QoS data 3 is not an empty entry: %+v (present %v)", qos, ok)
	}
	if len(decision.PccRules) != 1 || len(decision.GetQosDecs()) != 1 {
		t.Errorf("the stored decision was modified: %+v", decision)
	}
}

// A new rule that took a removed rule's identifier is sent as the new rule, not as a deletion.
func TestWithDeletionsKeepsAReusedIdentifier(t *testing.T) {
	decision := &models.SmPolicyDecision{PccRules: map[string]models.PccRule{"3": {PccRuleId: "3"}}}
	deleted := &models.SmPolicyDecision{PccRules: map[string]models.PccRule{"3": {}}}

	if rule := withDeletions(decision, deleted).PccRules["3"]; rule.GetPccRuleId() != "3" {
		t.Fatalf("reused rule 3 was sent as a deletion: %+v", rule)
	}
}

// Only audio and video sessions replace one another: a session created through the NEF without a
// media type must survive a call.
func TestCarriesVoiceOrVideo(t *testing.T) {
	cases := []struct {
		name  string
		comps map[string]models.MediaComponent
		want  bool
	}{
		{"audio", map[string]models.MediaComponent{"1": {MedType: models.MEDIATYPE_AUDIO.Ptr()}}, true},
		{"video", map[string]models.MediaComponent{"1": {MedType: models.MEDIATYPE_VIDEO.Ptr()}}, true},
		{"no media type", map[string]models.MediaComponent{"1": {MedCompN: 1}}, false},
		{"data", map[string]models.MediaComponent{"1": {MedType: models.MEDIATYPE_DATA.Ptr()}}, false},
		{"no components", nil, false},
	}
	for _, c := range cases {
		if got := carriesVoiceOrVideo(c.comps); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"fmt"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

func ueWithSession(supi, ipv4 string) *UeContext {
	ctx := models.SmPolicyContextData{Supi: supi, Dnn: "internet", PduSessionId: 1}
	ctx.SetIpv4Address(ipv4)
	return &UeContext{
		Supi: supi,
		SmPolicyData: map[string]*UeSmPolicyData{
			supi + "-1": {PolicyContext: &ctx},
		},
	}
}

// TB-003: an AF request that carries only the UE IPv4 address must find the
// owning UE no matter where it sits in the pool.
func TestSessionBindingByIpv4AmongManyUEs(t *testing.T) {
	c := &PCFContext{}
	for i := 0; i < 20; i++ {
		supi := fmt.Sprintf("imsi-00101010000750%02d", i)
		c.UePool.Store(supi, ueWithSession(supi, fmt.Sprintf("192.168.100.%d", i+1)))
	}

	for _, ip := range []string{"192.168.100.1", "192.168.100.10", "192.168.100.20"} {
		req := &models.AppSessionContextReqData{}
		req.SetUeIpv4(ip)
		policy, err := c.SessionBinding(req)
		if err != nil || policy == nil {
			t.Fatalf("SessionBinding(%s) = %v, %v; want the UE's policy", ip, policy, err)
		}
		if got := policy.PolicyContext.GetIpv4Address(); got != ip {
			t.Fatalf("SessionBinding(%s) returned the policy for %s", ip, got)
		}
	}

	req := &models.AppSessionContextReqData{}
	req.SetUeIpv4("10.0.0.1")
	if policy, err := c.SessionBinding(req); policy != nil || err == nil {
		t.Fatalf("SessionBinding(unknown) = %v, %v; want an error", policy, err)
	}
}

func TestPcfUeFindByIPv6ReturnsNilWhenUnknown(t *testing.T) {
	c := &PCFContext{}
	c.UePool.Store("imsi-001010100007501", ueWithSession("imsi-001010100007501", "192.168.100.1"))
	if ue := c.PcfUeFindByIPv6("2001:db8::1/64"); ue != nil {
		t.Fatalf("PcfUeFindByIPv6 returned %s for an unknown prefix", ue.Supi)
	}
}

// An address no UE holds finds no UE (2026-11-12: the UE looked at last was returned).
func TestPcfUeFindByIPv4ReturnsNilWhenUnknown(t *testing.T) {
	c := &PCFContext{}
	c.UePool.Store("imsi-001010100007501", ueWithSession("imsi-001010100007501", "192.168.100.1"))
	c.UePool.Store("imsi-001010100007502", ueWithSession("imsi-001010100007502", "192.168.100.2"))
	if ue := c.PcfUeFindByIPv4("192.168.100.9"); ue != nil {
		t.Fatalf("PcfUeFindByIPv4 returned %s for an unknown address", ue.Supi)
	}
	if ue := c.PcfUeFindByIPv4("192.168.100.2"); ue == nil || ue.Supi != "imsi-001010100007502" {
		t.Fatalf("PcfUeFindByIPv4 did not find the holder of 192.168.100.2: %v", ue)
	}
}

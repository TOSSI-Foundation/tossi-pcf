// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

// StatusNumbers gives the PCF's numbers for its status line: the UE policy contexts it holds.
func (c *PCFContext) StatusNumbers() []any {
	n := 0
	c.UePool.Range(func(_, _ any) bool {
		n++
		return true
	})
	return []any{"ue_contexts", n}
}

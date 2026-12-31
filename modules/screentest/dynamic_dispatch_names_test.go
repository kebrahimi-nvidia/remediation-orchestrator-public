// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"slices"
	"testing"
)

// TestLegacyWorkflowNames pins the bare workflow names the dynamic dispatcher
// routes to screentest. The expectations are literal wire names on purpose:
// these strings are frozen in Temporal history, so a change to a
// workflow-name constant that alters the wire name must fail this test rather
// than silently break routing or in-flight replay.
func TestLegacyWorkflowNames(t *testing.T) {
	want := []string{
		"prism-agent-classification-fanout-workflow",
		"prism-agent-classification-workflow",
		"prism-screentest-run-analysis-workflow",
		"screen_test_orchestration",
		"screen_test_phase",
		"screentest_clean_up_node_locks",
		"screentest_regenerate_thresholds",
		"screentest_release_node",
		"screentest_sync_node_health_history",
	}

	got := slices.Sorted(slices.Values(ModuleConfig{}.LegacyWorkflowNames()))
	if !slices.Equal(got, want) {
		t.Fatalf("LegacyWorkflowNames() = %v, want %v", got, want)
	}
}

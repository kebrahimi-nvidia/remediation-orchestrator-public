// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// nicoSpecDict is a spec for the nico platform: its one testing role binds the
// data hall, graduation is a release, and no failure role exists
func nicoSpecDict() map[string]any {
	raw := rootDict()
	raw["bindings"] = map[string]any{
		"role_bindings":        map[string]any{"screening": "dh1"},
		"release_roles":        []any{"healthy"},
		"role_intake_policy":   map[string]any{"healthy": "none"},
		"notification_channel": "#pipeline-alerts",
	}
	raw["phases"].([]any)[1].(map[string]any)["on_pass"] = map[string]any{"to_role": "healthy"}
	return raw
}

func parseNicoSpec(raw map[string]any) (*pipelineSpec, error) {
	return parsePipelineSpec(raw, PlatformNico)
}

func TestParseNicoBindingsTakesTheHallFromTheTestingRole(t *testing.T) {
	t.Parallel()
	spec, err := parseNicoSpec(nicoSpecDict())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	got, ok := spec.bindings.platform.(nicoBindings)
	if !ok || got.dataHall != "dh1" || got.role != "screening" {
		t.Errorf("platform bindings = %#v, want the screening role's hall dh1", spec.bindings.platform)
	}
	if !spec.bindings.releaseRoles["healthy"] || len(spec.bindings.roleBindings) != 1 {
		t.Errorf("bindings = %+v, want a release role and the one testing placement, with no failure role", spec.bindings)
	}
}

func TestParseNicoBindingsAcceptsAnEmptyBlock(t *testing.T) {
	t.Parallel()
	raw := nicoSpecDict()
	raw["bindings"].(map[string]any)["nico"] = map[string]any{}
	spec, err := parseNicoSpec(raw)
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if got, _ := spec.bindings.platform.(nicoBindings); got.dataHall != "dh1" {
		t.Errorf("platform bindings = %#v, want hall dh1", spec.bindings.platform)
	}
}

// a failed node leaves the hall by a release role whose intake asks for repair
func TestParseNicoBindingsAcceptsARepairRequestFailureRole(t *testing.T) {
	t.Parallel()
	raw := nicoSpecDict()
	bindings := raw["bindings"].(map[string]any)
	bindings["release_roles"] = []any{"healthy", "failed"}
	bindings["role_intake_policy"].(map[string]any)["failed"] = string(IntakeRepairRequest)
	raw["hold_policy"] = map[string]any{"failed": "never"}
	for _, phase := range raw["phases"].([]any) {
		phase.(map[string]any)["on_fail"] = map[string]any{"node": map[string]any{"to_role": "failed"}}
	}
	spec, err := parseNicoSpec(raw)
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if !spec.bindings.releaseRoles["failed"] || spec.bindings.roleIntakePolicy["failed"] != IntakeRepairRequest {
		t.Errorf("bindings = %+v, want failed released with a repair request", spec.bindings)
	}
	if got := nicoReleaseOutcome(spec.bindings.roleIntakePolicy["failed"]); got != pipeline.ReleaseOutcomeFailed {
		t.Errorf("failed role outcome = %q, want %q", got, pipeline.ReleaseOutcomeFailed)
	}
	if got := nicoReleaseOutcome(spec.bindings.roleIntakePolicy["healthy"]); got != pipeline.ReleaseOutcomePassed {
		t.Errorf("healthy role outcome = %q, want %q", got, pipeline.ReleaseOutcomePassed)
	}
}

func TestParseNicoBindingsRefusals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(bindings map[string]any)
		want   string
	}{
		{"empty hall", func(b map[string]any) { b["role_bindings"].(map[string]any)["screening"] = " " }, `bindings.role_bindings["screening"] is empty`},
		{"data_hall key", func(b map[string]any) { b["nico"] = map[string]any{"data_hall": "dh1"} }, "unknown key \"data_hall\""},
		{"unknown key", func(b map[string]any) { b["nico"] = map[string]any{"reservation": "r"} }, "unknown key \"reservation\""},
		{"slurm block", func(b map[string]any) { b["slurm"] = map[string]any{} }, "unknown key \"slurm\""},
		{"maintenance request intake", func(b map[string]any) {
			b["role_intake_policy"].(map[string]any)["healthy"] = string(IntakeMaintenanceRequest)
		}, `role "healthy" has a maintenance_request role_intake_policy, which the nico platform cannot deliver`},
		{"repair request on the graduation role", func(b map[string]any) {
			b["role_intake_policy"].(map[string]any)["healthy"] = string(IntakeRepairRequest)
		}, `graduation role "healthy" has a repair_request role_intake_policy`},
		{"second bound role", func(b map[string]any) {
			b["role_bindings"].(map[string]any)["healthy"] = "other"
			delete(b, "release_roles")
		}, "binds 2 roles"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := nicoSpecDict()
			tc.mutate(raw["bindings"].(map[string]any))
			_, err := parseNicoSpec(raw)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

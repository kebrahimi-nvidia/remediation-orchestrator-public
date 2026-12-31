// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"strings"
	"testing"
)

// kubeSpecDict is a spec for the kubernetes platform: the testing role and
// quarantine bind role label values, breakfix is released by maintenance
// request, and graduation is a plain release
func kubeSpecDict() map[string]any {
	raw := releaseSpec()
	bindings := raw["bindings"].(map[string]any)
	bindings["kubernetes"] = map[string]any{"fence_taint_key": testKubeFenceKey}
	roleBindings := map[string]any{}
	for role := range bindings["role_bindings"].(map[string]any) {
		if role != "breakfix" {
			roleBindings[role] = role
		}
	}
	bindings["role_bindings"] = roleBindings
	bindings["release_roles"] = []any{"healthy", "breakfix"}
	intake := map[string]any{}
	for role, state := range bindings["role_intake_policy"].(map[string]any) {
		if state == string(IntakeQuiesced) {
			state = string(IntakeNone)
		}
		intake[role] = state
	}
	intake["breakfix"] = string(IntakeMaintenanceRequest)
	bindings["role_intake_policy"] = intake
	return raw
}

// tolerate declares bindings.kubernetes.tolerated_taint_keys
func tolerate(keys ...string) func(map[string]any) {
	list := make([]any, len(keys))
	for i, key := range keys {
		list[i] = key
	}
	return kubeBlock("tolerated_taint_keys", list)
}

// kubeBlock sets one bindings.kubernetes key, keeping the fixture's fence key
func kubeBlock(key string, value any) func(map[string]any) {
	return func(b map[string]any) { b["kubernetes"].(map[string]any)[key] = value }
}

func parseKubeSpec(raw map[string]any) (*pipelineSpec, error) {
	return parsePipelineSpec(raw, PlatformKubernetes)
}

// every accepted spec inverts its role values
func TestParseKubernetesBindingsAccepts(t *testing.T) {
	t.Parallel()
	bind := func(value string) func(map[string]any) {
		return func(b map[string]any) { b["role_bindings"].(map[string]any)["screening"] = value }
	}
	tests := []struct {
		name   string
		mutate func(bindings map[string]any)
	}{
		{"plain spec", func(map[string]any) {}},
		{"another fence key", kubeBlock("fence_taint_key", "fence")},
		{"longest value", bind(strings.Repeat("a", 63))},
		{"single character", bind("a")},
		{"every separator", bind("a-b_c.d")},
		{"mixed case", bind("A1")},
		{"tolerated taint keys", tolerate("nvidia.com/gpu", "dedicated", "a.b-c/"+strings.Repeat("x", 63), strings.Repeat("a", 253)+"/x")},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := kubeSpecDict()
			tc.mutate(raw["bindings"].(map[string]any))
			spec, err := parseKubeSpec(raw)
			if err != nil {
				t.Fatalf("parsePipelineSpec: %v", err)
			}
			got, ok := spec.bindings.platform.(kubernetesBindings)
			if !ok || len(got.roleByValue) != len(spec.bindings.roleBindings) {
				t.Fatalf("platform bindings = %#v, want one entry per bound role", spec.bindings.platform)
			}
			block := raw["bindings"].(map[string]any)["kubernetes"].(map[string]any)
			if got.fenceTaintKey != block["fence_taint_key"] {
				t.Errorf("fence taint key = %q, want %q", got.fenceTaintKey, block["fence_taint_key"])
			}
			for role, value := range spec.bindings.roleBindings {
				if got.roleByValue[value] != role {
					t.Errorf("roleByValue[%q] = %q, want %q", value, got.roleByValue[value], role)
				}
			}
			wantTolerated, _ := block["tolerated_taint_keys"].([]any)
			if len(got.toleratedTaintKeys) != len(wantTolerated) {
				t.Errorf("tolerated taint keys = %v, want %v", got.toleratedTaintKeys, wantTolerated)
			}
			for _, key := range wantTolerated {
				if !got.toleratedTaintKeys[key.(string)] {
					t.Errorf("tolerated taint keys = %v, want %q among them", got.toleratedTaintKeys, key)
				}
			}
			if !spec.bindings.releaseRoles["healthy"] {
				t.Errorf("release roles = %v, want healthy", spec.bindings.releaseRoles)
			}
		})
	}
}

// breakfix loads as a release failure destination with a maintenance_request
// intake: the request hands the node off, so the release does not strip it
// into the production pool
func TestParseKubernetesBindingsAcceptsAMaintenanceRequestRelease(t *testing.T) {
	t.Parallel()
	spec, err := parseKubeSpec(kubeSpecDict())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if !spec.bindings.releaseRoles["breakfix"] || spec.bindings.roleIntakePolicy["breakfix"] != IntakeMaintenanceRequest {
		t.Errorf("bindings = %+v, want breakfix released by maintenance request", spec.bindings)
	}
}

func TestParseKubernetesBindingsRefusals(t *testing.T) {
	t.Parallel()
	bind := func(role, value string) func(map[string]any) {
		return func(b map[string]any) { b["role_bindings"].(map[string]any)[role] = value }
	}
	intake := func(role string, state IntakeState) func(map[string]any) {
		return func(b map[string]any) { b["role_intake_policy"].(map[string]any)[role] = string(state) }
	}
	tests := []struct {
		name   string
		mutate func(bindings map[string]any)
		want   string
	}{
		{"empty value", bind("screening", " "), `bindings.role_bindings["screening"] is empty`},
		{"too long", bind("screening", strings.Repeat("a", 64)), "not a Kubernetes label value"},
		{"bad character", bind("screening", "screen/ing"), "not a Kubernetes label value"},
		{"leading separator", bind("screening", "-screening"), "not a Kubernetes label value"},
		{"trailing separator", bind("screening", "screening."), "not a Kubernetes label value"},
		{"shared value", func(b map[string]any) {
			b["role_bindings"].(map[string]any)["breakfix"] = "quarantine"
			b["release_roles"] = []any{"healthy"}
			b["role_intake_policy"].(map[string]any)["breakfix"] = string(IntakeNone)
		}, "a node carries one role label value"},
		{"release role bound", bind("healthy", "healthy"), `release role "healthy" is also in bindings.role_bindings`},
		{"quiesced intake", intake("quarantine", IntakeQuiesced), "cannot deliver"},
		{"repair request intake", intake("breakfix", IntakeRepairRequest), `role "breakfix" has a repair_request role_intake_policy, which the kubernetes platform cannot deliver`},
		{"maintenance request on a bound role", intake("quarantine", IntakeMaintenanceRequest), `role "quarantine" has a maintenance_request role_intake_policy but binds a role value`},
		{"maintenance request on the testing role", intake("screening", IntakeMaintenanceRequest), `testing role "screening" carries a role_intake_policy entry`},
		{"unknown key", kubeBlock("role_key", "x"), `unknown key "role_key"`},
		{"no kubernetes block", func(b map[string]any) { delete(b, "kubernetes") }, "fence_taint_key is required; the validator's pods must tolerate the same key"},
		{"missing fence key", func(b map[string]any) { delete(b["kubernetes"].(map[string]any), "fence_taint_key") }, "fence_taint_key is required"},
		{"fence key not a string", kubeBlock("fence_taint_key", 1), "fence_taint_key must be a string"},
		{"empty fence key", kubeBlock("fence_taint_key", ""), "not a Kubernetes taint key"},
		{"fence key with a bad name", kubeBlock("fence_taint_key", "example.com/-x"), "not a Kubernetes taint key"},
		{"empty tolerated taint keys", tolerate(), "tolerated_taint_keys is empty"},
		{"duplicate tolerated taint key", tolerate("dedicated", "dedicated"), `lists "dedicated" twice`},
		{"tolerated fence", tolerate(testKubeFenceKey), `lists the fence_taint_key "example.com/fence"`},
		{"tolerated key with a bad name", tolerate("example.com/-x"), "not a Kubernetes taint key"},
		{"tolerated key with an empty name", tolerate("example.com/"), "not a Kubernetes taint key"},
		{"tolerated key with an empty prefix", tolerate("/x"), "not a Kubernetes taint key"},
		{"tolerated key with an uppercase prefix", tolerate("Example.com/x"), "not a Kubernetes taint key"},
		{"tolerated key with two slashes", tolerate("a/b/c"), "not a Kubernetes taint key"},
		{"tolerated key name too long", tolerate(strings.Repeat("a", 64)), "not a Kubernetes taint key"},
		{"tolerated key prefix too long", tolerate(strings.Repeat("a", 254) + "/x"), "not a Kubernetes taint key"},
		{"tolerated taint keys not a list", kubeBlock("tolerated_taint_keys", "dedicated"), "must be a list of strings"},
		{"slurm block", func(b map[string]any) { b["slurm"] = map[string]any{} }, `unknown key "slurm"`},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := kubeSpecDict()
			tc.mutate(raw["bindings"].(map[string]any))
			_, err := parseKubeSpec(raw)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Tests for the spec's bindings section: parsing and the coverage rules
package touchless

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// validBindings is the mutation base for the wrapper-construction tests
// (launcher, notifier, evidence, placement): each rejection case changes
// exactly one thing, so every case fails on the rule it names
func validBindings() pipelineBindings {
	return pipelineBindings{
		roleBindings:        map[string]string{"screening": "r", "breakfix": "b"},
		roleIntakePolicy:    map[string]IntakeState{"breakfix": IntakeQuiesced},
		notificationChannel: "#pipeline-alerts",
		maxParallelTests:    defaultMaxParallelTests,
	}
}

// validSlurmBindings is the slurm-parsed-half counterpart to validBindings,
// for the wrapper-construction tests that need both halves
func validSlurmBindings() slurmBindings {
	return slurmBindings{
		transientDrainReasonPrefix: "[M]",
		removableReservations:      []string{"maint_ok"},
	}
}

// rootBindingsDict is the raw spec dict parseBindings reads, covering
// exactly rootDict's role (screening only, no failure destinations). It
// authors no bindings.slurm block, so the Slurm placement knobs take their
// defaults
func rootBindingsDict() map[string]any {
	return map[string]any{
		"role_bindings":        map[string]any{"screening": "r"},
		"notification_channel": "#pipeline-alerts",
	}
}

func TestParseBindingsRefusals(t *testing.T) {
	base := rootDict
	tests := []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{
			name:   "missing role binding",
			mutate: func(raw map[string]any) { raw["bindings"].(map[string]any)["role_bindings"] = map[string]any{} },
			want:   `role "screening" has no entry`,
		},
		{
			name: "binding names an undeclared role",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["role_bindings"] = map[string]any{"screening": "r", "ghost": "g"}
			},
			want: `role "ghost", which the spec's phases and routing never declare`,
		},
		{
			name: "empty placement",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["role_bindings"] = map[string]any{"screening": " "}
			},
			want: `role_bindings["screening"] is empty`,
		},
		{
			name: "declared pipeline_tags",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["pipeline_tags"] = []any{"e2e_touchless_pipeline"}
			},
			want: `unknown key "pipeline_tags"`,
		},
		{
			name:   "missing notification_channel",
			mutate: func(raw map[string]any) { delete(raw["bindings"].(map[string]any), "notification_channel") },
			want:   "no notification_channel",
		},
		{
			name:   "wrong-typed notification_channel",
			mutate: func(raw map[string]any) { raw["bindings"].(map[string]any)["notification_channel"] = 7 },
			want:   "notification_channel must be a string",
		},
		{
			name: "an unwired platform's block is refused like any unknown key",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["unsupported_platform"] = map[string]any{"anything": true}
			},
			want: "unknown key",
		},
		{
			name: "intake policy for an undeclared role",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["role_intake_policy"] = map[string]any{"ghost": "quiesced"}
			},
			want: `role "ghost", which the spec's phases and routing never declare`,
		},
		{
			name: "intake policy for an empty role name",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["role_intake_policy"] = map[string]any{" ": "quiesced"}
			},
			want: "names an empty role",
		},
		{
			name: "unknown intake state",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["role_intake_policy"] = map[string]any{"screening": "DRAIN"}
			},
			want: "unknown intake state",
		},
		{
			name: "zero max_parallel_tests",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["max_parallel_tests"] = 0
			},
			want: "cannot run zero or a negative number",
		},
		{
			name: "negative max_parallel_tests",
			mutate: func(raw map[string]any) {
				raw["bindings"].(map[string]any)["max_parallel_tests"] = -1
			},
			want: "cannot run zero or a negative number",
		},
		{
			name:   "wrong-typed check_bcm",
			mutate: func(raw map[string]any) { raw["bindings"].(map[string]any)["check_bcm"] = "yes" },
			want:   "check_bcm must be a bool",
		},
		{
			name:   "unknown bindings key",
			mutate: func(raw map[string]any) { raw["bindings"].(map[string]any)["bogus"] = true },
			want:   "unknown key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := base()
			tt.mutate(raw)
			if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("parseTestSpec() error = %v, want it naming %q", err, tt.want)
			}
		})
	}
}

// TestParseBindingsKeyTypesAreEachValidated: a key accept-listed in
// sharedBindingsKeys or as the platform block but unchecked by parseBindings
// would pass a wrong-typed value silently. An int trips every dict/list/string
// check; a non-numeric string trips max_parallel_tests, which accepts an int
func TestParseBindingsKeyTypesAreEachValidated(t *testing.T) {
	wrongValue := map[string]any{
		"role_bindings":        42,
		"release_roles":        42,
		"role_intake_policy":   42,
		"notification_channel": 42,
		"max_parallel_tests":   "not a number",
		"check_bcm":            42,
		"slurm":                42,
	}
	accepted := append(slices.Clone(sharedBindingsKeys), PlatformSlurm)
	if len(wrongValue) != len(accepted) {
		t.Fatalf("wrongValue covers %d keys, the bindings accept %d; add the missing key's wrong-type case", len(wrongValue), len(accepted))
	}
	for _, key := range accepted {
		t.Run(key, func(t *testing.T) {
			raw := rootDict()
			raw["bindings"].(map[string]any)[key] = wrongValue[key]
			if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("parseTestSpec() error = %v, want it naming %q", err, key)
			}
		})
	}
}

// TestParseSlurmBindingsKeyTypesAreEachValidated is
// TestParseBindingsKeyTypesAreEachValidated's sibling for the bindings.slurm
// keys: the same drift a top-level accept-listed but unvalidated key would
// hide is possible one level down, in the slurm assembly's own parse
func TestParseSlurmBindingsKeyTypesAreEachValidated(t *testing.T) {
	wrongValue := map[string]any{
		"transient_drain_reason_prefix":          42,
		"additional_safe_reservations_to_remove": 42,
	}
	if len(wrongValue) != len(slurmBindingsKeys) {
		t.Fatalf("wrongValue covers %d keys, slurmBindingsKeys has %d; add the missing key's wrong-type case", len(wrongValue), len(slurmBindingsKeys))
	}
	for _, key := range slurmBindingsKeys {
		t.Run(key, func(t *testing.T) {
			_, err := parseSlurmBindings(map[string]any{key: wrongValue[key]}, "test-spec", pipelineBindings{})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("parseSlurmBindings() error = %v, want it naming %q", err, key)
			}
		})
	}
}

// TestParseSlurmBindingsRefusals pins the Slurm registry entry's own parse:
// core only checks bindings.slurm is a dict, so these shapes are refused by
// the platform's parser, and the refusal still lands at spec load
func TestParseSlurmBindingsRefusals(t *testing.T) {
	tests := []struct {
		name string
		raw  map[string]any
		want string
	}{
		{
			name: "wrong-typed transient_drain_reason_prefix",
			raw:  map[string]any{"transient_drain_reason_prefix": 7},
			want: "transient_drain_reason_prefix must be a string",
		},
		{
			name: "empty transient_drain_reason_prefix",
			raw:  map[string]any{"transient_drain_reason_prefix": " "},
			want: "omit the key to take the default",
		},
		{
			name: "unknown key inside the slurm block",
			raw:  map[string]any{"bogus": true},
			want: "unknown key",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseSlurmBindings(tt.raw, "test-spec", pipelineBindings{})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("parseSlurmBindings() error = %v, want it naming %q", err, tt.want)
			}
			raw := rootDict()
			raw["bindings"].(map[string]any)["slurm"] = tt.raw
			if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("parseTestSpec() error = %v, want the load to refuse naming %q", err, tt.want)
			}
		})
	}
}

// slurm has no verb that files a maintenance request or a repair request, so
// both intakes are refused at load
func TestParseSlurmBindingsRefusesHandOffRequestIntakes(t *testing.T) {
	t.Parallel()
	for _, intake := range []IntakeState{IntakeMaintenanceRequest, IntakeRepairRequest} {
		intake := intake
		t.Run(string(intake), func(t *testing.T) {
			t.Parallel()
			raw := handoffSpec()
			raw["hold_policy"] = coveredPolicy()
			raw["bindings"].(map[string]any)["role_intake_policy"].(map[string]any)["breakfix"] = string(intake)
			_, err := parseTestSpec(raw)
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf(`role "breakfix" has a %s role_intake_policy, which the slurm platform cannot deliver`, intake)) {
				t.Errorf("error = %v, want the intake refused by the slurm wrapper", err)
			}
		})
	}
}

// the slurm block's own parse path: both keys read, and the parsed values
// reach the wrapper's own struct, not just "no error"
func TestParseSlurmBindingsBlockParses(t *testing.T) {
	raw := rootDict()
	raw["bindings"].(map[string]any)["slurm"] = map[string]any{
		"transient_drain_reason_prefix":          "[T]",
		"additional_safe_reservations_to_remove": []any{"maint_ok", "cordon_ok"},
	}
	spec, err := parseTestSpec(raw)
	if err != nil {
		t.Fatalf("parseTestSpec: %v", err)
	}
	slurmBound, ok := spec.bindings.platform.(slurmBindings)
	if !ok {
		t.Fatalf("bindings.platform = %T, want the Slurm entry's parsed block", spec.bindings.platform)
	}
	if slurmBound.transientDrainReasonPrefix != "[T]" {
		t.Errorf("transientDrainReasonPrefix = %q, want the authored prefix", slurmBound.transientDrainReasonPrefix)
	}
	if fmt.Sprint(slurmBound.removableReservations) != "[cordon_ok maint_ok r]" {
		t.Errorf("removableReservations = %v, want both authored entries united with the bound role's reservation", slurmBound.removableReservations)
	}
}

// absent entirely, bindings.slurm takes the universal breakfix contract
// prefix and no extra removable reservations — a cluster with nothing extra to
// say about Slurm placement authors no block at all
func TestParseSlurmBindingsBlockDefaultsWhenAbsent(t *testing.T) {
	spec, err := parseTestSpec(rootDict())
	if err != nil {
		t.Fatalf("parseTestSpec: %v", err)
	}
	slurmBound, ok := spec.bindings.platform.(slurmBindings)
	if !ok {
		t.Fatalf("bindings.platform = %T, want the Slurm entry's parsed block", spec.bindings.platform)
	}
	if slurmBound.transientDrainReasonPrefix != transientDrainReasonPrefixDefault {
		t.Errorf("transientDrainReasonPrefix = %q, want the default %q", slurmBound.transientDrainReasonPrefix, transientDrainReasonPrefixDefault)
	}
	if fmt.Sprint(slurmBound.removableReservations) != "[r]" {
		t.Errorf("removableReservations = %v, want only the bound role's reservation", slurmBound.removableReservations)
	}
}

// autoBindings derives a bindings section that covers exactly the roles a
// raw spec dict's phases and routing name, for fixtures built by mutating a
// base dict after construction — a fixed bindings section would drift out of
// coverage the moment such a test adds or renames a role
func autoBindings(raw map[string]any) map[string]any {
	testing := map[string]bool{}
	handoff := map[string]bool{}
	phases, _ := raw["phases"].([]any)
	for _, p := range phases {
		phase, ok := p.(map[string]any)
		if !ok {
			continue
		}
		if role, ok := phase["role"].(string); ok && role != "" {
			testing[role] = true
		}
	}
	for _, p := range phases {
		phase, ok := p.(map[string]any)
		if !ok {
			continue
		}
		// finish-in-place (to_role naming the phase's own role) keeps the
		// role testing, like deriveRoles: only a to_role no phase runs in is
		// a handoff
		if onPass, ok := phase["on_pass"].(map[string]any); ok {
			if toRole, ok := onPass["to_role"].(string); ok && toRole != "" && !testing[toRole] {
				handoff[toRole] = true
			}
		}
		if onFail, ok := phase["on_fail"].(map[string]any); ok {
			for _, entry := range onFail {
				table, ok := entry.(map[string]any)
				if !ok {
					continue
				}
				if toRole, ok := table["to_role"].(string); ok && toRole != "" && !testing[toRole] {
					handoff[toRole] = true
				}
			}
		}
	}
	testingRoles := make([]string, 0, len(testing))
	for name := range testing {
		testingRoles = append(testingRoles, name)
	}
	handoffRoles := make([]string, 0, len(handoff))
	for name := range handoff {
		handoffRoles = append(handoffRoles, name)
	}
	return testBindings(testingRoles, handoffRoles)
}

// an actually-empty role_intake_policy dict, not merely an absent one, must
// still parse: a spec that authors the key with nothing in it declares the
// same as a spec that omits it
func TestParseBindingsAcceptsEmptyRoleIntakePolicy(t *testing.T) {
	raw := rootDict()
	raw["bindings"].(map[string]any)["role_intake_policy"] = map[string]any{}
	if _, err := parseTestSpec(raw); err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
}

// check_bcm is a universal knob like max_parallel_tests: a cluster with no
// manager to check (Kubernetes, for instance) authors no bindings entry, and
// absence takes the no-check default rather than erroring
func TestBindingsCheckBCMDefaultsOff(t *testing.T) {
	spec, err := parseTestSpec(rootDict())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if spec.bindings.checkBCM {
		t.Errorf("checkBCM = true, want the unset default false")
	}
}

// an absent max_parallel_tests must resolve to the universal default, not to
// the struct's zero value: 0 is refused at parse, so the field can safely
// carry the default
func TestBindingsMaxParallelTestsDefaultsToUniversalDefault(t *testing.T) {
	spec, err := parseTestSpec(rootDict())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if spec.bindings.maxParallelTests != defaultMaxParallelTests {
		t.Errorf("maxParallelTests = %d, want the unset default %d", spec.bindings.maxParallelTests, defaultMaxParallelTests)
	}
}

// a handoff role — anything a phase does not run in, failure destination or
// graduation target alike — must declare its intake explicitly. A forgotten
// declaration is a named load error, not a mid-tick surprise
func TestValidateRoleContractRequiresIntakeOnHandoffRoles(t *testing.T) {
	raw := handoffSpec()
	raw["hold_policy"] = coveredPolicy()
	delete(raw["bindings"].(map[string]any)["role_intake_policy"].(map[string]any), "healthy")
	_, err := parseTestSpec(raw)
	if err == nil || !strings.Contains(err.Error(), `role "healthy" has no role_intake_policy entry`) || !strings.Contains(err.Error(), "declare a state or none") {
		t.Fatalf("error = %v, want the graduation target without an intake state refused by name", err)
	}
}

// the inverse refusal: an intake policy landing on a testing role would
// drain the pipeline's own nodes under a reason its lift path never touches
func TestValidateRoleContractRefusesIntakeOnTestingRole(t *testing.T) {
	raw := handoffSpec()
	raw["hold_policy"] = coveredPolicy()
	raw["bindings"].(map[string]any)["role_intake_policy"].(map[string]any)["screening"] = "quiesced"
	_, err := parseTestSpec(raw)
	if err == nil || !strings.Contains(err.Error(), `testing role "screening"`) {
		t.Fatalf("error = %v, want the intake policy on a testing role refused by name", err)
	}
}

// two testing roles on one placement would each judge every occupant as
// their own cohort, since NodesInRole answers by placement. Destinations may
// share one: different exits landing in one place is a legal cluster shape
func TestValidateRoleContractRefusesSharedTestingPlacement(t *testing.T) {
	raw := twoRoleDict()
	roleBindings := raw["bindings"].(map[string]any)["role_bindings"].(map[string]any)
	roleBindings["mnst_role"] = roleBindings["snst_role"]
	_, err := parseTestSpec(raw)
	for _, want := range []string{`"snst_role"`, `"mnst_role"`, fmt.Sprintf("%q", roleBindings["snst_role"])} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want the shared testing placement refused naming %s", err, want)
		}
	}
}

// a failure destination on the testing role's placement would read every
// healthy occupant as sitting in repair, so the phase census reports them
// repairing and later overdue; two destinations sharing one stays legal
func TestValidateRoleContractRefusesTestingPlacementSharedWithDestination(t *testing.T) {
	raw := handoffSpec()
	raw["hold_policy"] = coveredPolicy()
	roleBindings := raw["bindings"].(map[string]any)["role_bindings"].(map[string]any)
	roleBindings["quarantine"] = roleBindings["breakfix"]
	if _, err := parseTestSpec(raw); err != nil {
		t.Fatalf("parsePipelineSpec: %v, want two destinations on one placement accepted", err)
	}
	roleBindings["breakfix"] = roleBindings["screening"]
	_, err := parseTestSpec(raw)
	for _, want := range []string{`"breakfix"`, `"screening"`, fmt.Sprintf("%q", roleBindings["screening"])} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want the testing placement shared with a destination refused naming %s", err, want)
		}
	}
}

// releaseSpec is what a cluster with no reservation for its graduation target authors
func releaseSpec() map[string]any {
	raw := handoffSpec()
	raw["hold_policy"] = coveredPolicy()
	bindings := raw["bindings"].(map[string]any)
	roleBindings := bindings["role_bindings"].(map[string]any)
	delete(roleBindings, "healthy")
	bindings["release_roles"] = []any{"healthy"}
	return raw
}

func TestParseBindingsReadsReleaseRoles(t *testing.T) {
	spec, err := parseTestSpec(releaseSpec())
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	got := spec.bindings
	if !got.releaseRoles["healthy"] || len(got.releaseRoles) != 1 {
		t.Errorf("releaseRoles = %v, want healthy alone", got.releaseRoles)
	}
}

func TestParseBindingsRefusesBadReleaseRoles(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(bindings map[string]any)
		want   string
	}{
		{
			name:   "a role in neither list",
			mutate: func(bindings map[string]any) { bindings["release_roles"] = []any{} },
			want:   `role "healthy" has no entry in bindings.role_bindings or bindings.release_roles`,
		},
		{
			name: "a testing role",
			mutate: func(bindings map[string]any) {
				delete(bindings["role_bindings"].(map[string]any), "screening")
				bindings["release_roles"] = []any{"healthy", "screening"}
			},
			want: `testing role "screening"`,
		},
		{
			name:   "an undeclared role",
			mutate: func(bindings map[string]any) { bindings["release_roles"] = []any{"healthy", "ghost"} },
			want:   `role "ghost", which the spec's phases and routing never declare`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := releaseSpec()
			tt.mutate(raw["bindings"].(map[string]any))
			if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

// a release takes the node out of the pipeline, so a release role binds no
// placement on any platform
func TestParseBindingsRefusesABoundReleaseRole(t *testing.T) {
	t.Parallel()
	raw := releaseSpec()
	raw["bindings"].(map[string]any)["role_bindings"].(map[string]any)["healthy"] = "q"
	if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), `release role "healthy" is also in bindings.role_bindings`) {
		t.Fatalf("error = %v, want the bound release role refused", err)
	}
}

// a quiesced release would need a step after the strip, which can strand an
// unreserved node no tick finds
func TestValidateRoleContractRefusesAQuiescedIntakeOnAReleaseRole(t *testing.T) {
	raw := releaseSpec()
	raw["bindings"].(map[string]any)["role_intake_policy"].(map[string]any)["healthy"] = string(IntakeQuiesced)
	if _, err := parseTestSpec(raw); err == nil || !strings.Contains(err.Error(), `release role "healthy" has a quiesced role_intake_policy`) {
		t.Fatalf("error = %v, want the quiesced release refused", err)
	}
}

// a release strips the node into what is usually the production pool, so a
// failure destination is a release only when its intake hands the node off:
// none is refused, quiesced falls to the quiesced-release check, and
// maintenance_request loads on a platform that can deliver it
func TestValidateRoleContractReleaseFailureDestinationNeedsAHandOff(t *testing.T) {
	t.Parallel()
	tests := []struct {
		intake   IntakeState
		platform string
		want     string
	}{
		{IntakeNone, PlatformSlurm, "is a failure destination with a none role_intake_policy; a release failure destination needs an intake that hands the node off"},
		{IntakeQuiesced, PlatformSlurm, "has a quiesced role_intake_policy; a quiesced release would need a step after the strip"},
		{IntakeMaintenanceRequest, PlatformKubernetes, ""},
	}
	for _, tc := range tests {
		tc := tc
		for _, role := range []string{"breakfix", "quarantine"} {
			role := role
			t.Run(string(tc.intake)+"/"+role, func(t *testing.T) {
				t.Parallel()
				raw := releaseSpec()
				if tc.platform == PlatformKubernetes {
					raw = kubeSpecDict()
				}
				bindings := raw["bindings"].(map[string]any)
				delete(bindings["role_bindings"].(map[string]any), role)
				if releases := bindings["release_roles"].([]any); !slices.Contains(releases, any(role)) {
					bindings["release_roles"] = append(releases, role)
				}
				bindings["role_intake_policy"].(map[string]any)[role] = string(tc.intake)
				_, err := parsePipelineSpec(raw, tc.platform)
				if tc.want == "" {
					if err != nil {
						t.Errorf("error = %v, want the release failure destination accepted", err)
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("release role %q ", role)) || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("error = %v, want %q", err, tc.want)
				}
			})
		}
	}
}

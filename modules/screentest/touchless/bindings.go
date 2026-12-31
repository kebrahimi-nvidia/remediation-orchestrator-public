// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The spec's platform-bindings section: how the spec's own roles and knobs
// map onto whatever the wired platform can honor. Everything here is the
// pipeline's own fact, not the cluster's
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

var sharedBindingsKeys = []string{
	"role_bindings", "release_roles", "role_intake_policy", "notification_channel",
	"max_parallel_tests", "check_bcm",
}

// pipelineBindings is the spec's platform-facing half: role placements and
// the knobs the wrappers built over them read. platform is the wired
// platform's parsed block. Core asks it only how placement is checked;
// everything else in it is read only by that platform's wrappers
type pipelineBindings struct {
	roleBindings map[string]string
	// releaseRoles are delivered to by clearing a node's placements, never by
	// adding one; a placement such a role also binds is only read, and never
	// stripped from a node
	releaseRoles        map[string]bool
	roleIntakePolicy    map[string]IntakeState
	notificationChannel string
	maxParallelTests    int
	checkBCM            bool
	platform            platformBindings
}

// deliversTo says the role is one the bindings can deliver to: bound to a
// placement, or a release role
func (b pipelineBindings) deliversTo(role string) bool {
	_, bound := b.roleBindings[role]
	return bound || b.releaseRoles[role]
}

// delivery resolves where a role's nodes land: the placement it binds, which a
// release role has none, and whether delivery clears placements
// instead of adding one. A role that is neither bound nor a release role has no
// place to deliver to
func (b pipelineBindings) delivery(role string) (placement string, release bool, err error) {
	if !b.deliversTo(role) {
		return "", false, fmt.Errorf("role %q has no placement binding; bound roles: %s", role, strings.Join(slices.Sorted(maps.Keys(b.roleBindings)), ", "))
	}
	return b.roleBindings[role], b.releaseRoles[role], nil
}

// parseBindings checks the spec's bindings against the spec's own roles: both
// are declared in the spec, so full coverage is decidable at load. Only the
// wired platform's block is admitted, parsed by that platform's registry entry
func parseBindings(raw map[string]any, spec *pipelineSpec, platform string) (pipelineBindings, error) {
	entry, registered := platforms[platform]
	if !registered {
		return pipelineBindings{}, fmt.Errorf("pipeline spec %s: wired platform %q has no registry entry", spec.Name, platform)
	}
	entries, _, err := optionalDict(raw, "bindings", fmt.Sprintf("pipeline spec %s", spec.Name))
	if err != nil {
		return pipelineBindings{}, err
	}
	context := fmt.Sprintf("pipeline spec %s: bindings", spec.Name)
	if err = rejectUnknownKeys(entries, append(slices.Clone(sharedBindingsKeys), platform), context); err != nil {
		return pipelineBindings{}, err
	}
	b := pipelineBindings{}
	if b.roleBindings, b.releaseRoles, err = parseRoleBindings(entries, spec); err != nil {
		return pipelineBindings{}, err
	}
	if b.roleIntakePolicy, err = parseRoleIntakePolicy(entries, spec); err != nil {
		return pipelineBindings{}, err
	}
	if err = validateRoleContract(spec, b); err != nil {
		return pipelineBindings{}, err
	}
	if rawChannel, present := entries["notification_channel"]; present {
		channel, ok := rawChannel.(string)
		if !ok {
			return pipelineBindings{}, fmt.Errorf("pipeline spec %s: bindings.notification_channel must be a string, got %T", spec.Name, rawChannel)
		}
		b.notificationChannel = strings.TrimSpace(channel)
	}
	if b.notificationChannel == "" {
		return pipelineBindings{}, fmt.Errorf("pipeline spec %s: bindings declares no notification_channel; conditions nobody sees are conditions nobody resolves", spec.Name)
	}
	b.maxParallelTests = defaultMaxParallelTests
	if maxParallel, present := entries["max_parallel_tests"]; present {
		whole, ok := integerValue(maxParallel)
		if !ok {
			return pipelineBindings{}, fmt.Errorf("pipeline spec %s: bindings.max_parallel_tests must be an integer, got %v", spec.Name, maxParallel)
		}
		if whole <= 0 {
			return pipelineBindings{}, fmt.Errorf("pipeline spec %s: bindings.max_parallel_tests %d; a launch cannot run zero or a negative number of tests — omit the key to take the default", spec.Name, whole)
		}
		b.maxParallelTests = whole
	}
	if rawCheckBCM, present := entries["check_bcm"]; present {
		on, ok := rawCheckBCM.(bool)
		if !ok {
			return pipelineBindings{}, fmt.Errorf("pipeline spec %s: bindings.check_bcm must be a bool, got %T", spec.Name, rawCheckBCM)
		}
		b.checkBCM = on
	}
	block, _, err := optionalDict(entries, platform, context)
	if err != nil {
		return pipelineBindings{}, err
	}
	if b.platform, err = entry.parseBindings(block, spec.Name, b); err != nil {
		return pipelineBindings{}, err
	}
	return b, nil
}

// declaredRole is the one reading of a role name a binding key carries, so no
// key can admit a role the spec never declares
func declaredRole(spec *pipelineSpec, key, raw string) (string, error) {
	role := strings.TrimSpace(raw)
	if role == "" {
		return "", fmt.Errorf("pipeline spec %s: bindings.%s names an empty role", spec.Name, key)
	}
	if _, declared := spec.roles[role]; !declared {
		return "", fmt.Errorf("pipeline spec %s: bindings.%s names role %q, which the spec's phases and routing never declare", spec.Name, key, role)
	}
	return role, nil
}

// parseRoleStringMap is the one reader role_bindings and role_intake_policy
// share
//
//workflowcheck:ignore iterates sorted role names; no order is observable in the result
func parseRoleStringMap(entries map[string]any, key string, spec *pipelineSpec) (map[string]string, error) {
	dict, _, err := optionalDict(entries, key, fmt.Sprintf("pipeline spec %s: bindings", spec.Name))
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(dict))
	for _, rawRole := range slices.Sorted(maps.Keys(dict)) {
		value, ok := dict[rawRole].(string)
		if !ok {
			return nil, fmt.Errorf("pipeline spec %s: bindings.%s[%q] must be a string, got %T", spec.Name, key, rawRole, dict[rawRole])
		}
		role, err := declaredRole(spec, key, rawRole)
		if err != nil {
			return nil, err
		}
		value = strings.TrimSpace(value)
		if value == "" {
			return nil, fmt.Errorf("pipeline spec %s: bindings.%s[%q] is empty", spec.Name, key, role)
		}
		out[role] = value
	}
	return out, nil
}

// parseRoleBindings requires role_bindings and release_roles between them to
// cover the spec's roles, so a wiring gap fails at load instead of once
// traffic hits it
//
//workflowcheck:ignore iterates sorted role names; no order is observable in the result
func parseRoleBindings(entries map[string]any, spec *pipelineSpec) (map[string]string, map[string]bool, error) {
	out, err := parseRoleStringMap(entries, "role_bindings", spec)
	if err != nil {
		return nil, nil, err
	}
	names, err := stringSlice(entries, "release_roles", fmt.Sprintf("pipeline spec %s: bindings", spec.Name))
	if err != nil {
		return nil, nil, err
	}
	release := make(map[string]bool, len(names))
	for _, name := range names {
		role, err := declaredRole(spec, "release_roles", name)
		if err != nil {
			return nil, nil, err
		}
		if _, bound := out[role]; bound {
			return nil, nil, fmt.Errorf("pipeline spec %s: release role %q is also in bindings.role_bindings; a release takes the node out of the pipeline, so a release role binds no placement", spec.Name, role)
		}
		release[role] = true
	}
	for _, name := range slices.Sorted(maps.Keys(spec.roles)) {
		if _, bound := out[name]; !bound && !release[name] {
			return nil, nil, fmt.Errorf("pipeline spec %s: role %q has no entry in bindings.role_bindings or bindings.release_roles", spec.Name, name)
		}
	}
	return out, release, nil
}

// IntakeState is the state a receiving workflow's intake requires arriving
// nodes in, named in seam vocabulary — each platform's wrapper translates it
// into its own verbs
type IntakeState string

const (
	// IntakeQuiesced lands the node quiesced, carrying the move's reason
	// where the receiving intake reads it
	IntakeQuiesced IntakeState = "quiesced"
	// IntakeNone is the considered no-requirement: failure destinations must
	// state their intake state explicitly, and "none" is how a forgotten
	// entry stays distinguishable from a decided one
	IntakeNone IntakeState = "none"
	// IntakeMaintenanceRequest hands the node off to the platform's own
	// remediation by filing a maintenance request for it
	IntakeMaintenanceRequest IntakeState = "maintenance_request"
	// IntakeRepairRequest hands a failed node off to the platform's own
	// repair by raising a repair request on its machine
	IntakeRepairRequest IntakeState = "repair_request"
)

func (s IntakeState) quiesces() bool {
	return s == IntakeQuiesced
}

// knownIntakeStates is the vocabulary a binding may declare
var knownIntakeStates = []IntakeState{IntakeQuiesced, IntakeNone, IntakeMaintenanceRequest, IntakeRepairRequest}

//workflowcheck:ignore iterates sorted role names; no order is observable in the result
func parseRoleIntakePolicy(entries map[string]any, spec *pipelineSpec) (map[string]IntakeState, error) {
	raw, err := parseRoleStringMap(entries, "role_intake_policy", spec)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]IntakeState, len(raw))
	for _, role := range slices.Sorted(maps.Keys(raw)) {
		state := raw[role]
		if !slices.Contains(knownIntakeStates, IntakeState(state)) {
			known := make([]string, 0, len(knownIntakeStates))
			for _, s := range knownIntakeStates {
				known = append(known, string(s))
			}
			return nil, fmt.Errorf("pipeline spec %s: bindings.role_intake_policy sets unknown intake state %q for role %q; known: %s", spec.Name, state, role, strings.Join(known, ", "))
		}
		out[role] = IntakeState(state)
	}
	return out, nil
}

// validateRoleContract: intake belongs to handoff roles only, and a testing
// role owns its placement, since placement is how occupants are counted
//
//workflowcheck:ignore iterates sorted role names; no order is observable in the result
func validateRoleContract(spec *pipelineSpec, b pipelineBindings) error {
	roleByPlacement := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(spec.roles)) {
		testing := spec.roles[name].class == roleClassTesting
		if placement, bound := b.roleBindings[name]; bound {
			other, taken := roleByPlacement[placement]
			if taken && (testing || spec.roles[other].class == roleClassTesting) {
				return fmt.Errorf("pipeline spec %s: roles %q and %q are both bound to placement %q; a testing role cannot share its placement", spec.Name, other, name, placement)
			}
			if !taken {
				roleByPlacement[placement] = name
			}
		}
		_, hasIntake := b.roleIntakePolicy[name]
		if testing {
			if b.releaseRoles[name] {
				return fmt.Errorf("pipeline spec %s: bindings.release_roles names testing role %q; a testing role owns a placement, since placement is how occupants are counted", spec.Name, name)
			}
			if hasIntake {
				return fmt.Errorf("pipeline spec %s: testing role %q carries a role_intake_policy entry; intake policies belong to destination roles", spec.Name, name)
			}
			continue
		}
		if !hasIntake {
			return fmt.Errorf("pipeline spec %s: role %q has no role_intake_policy entry; declare a state or none", spec.Name, name)
		}
		// a release strips the node into what is usually the production pool,
		// so a failure destination is released only by an intake that hands
		// the node to an owner
		if class := spec.roles[name].class; b.releaseRoles[name] && class != roleClassGraduationTarget && b.roleIntakePolicy[name] == IntakeNone {
			return fmt.Errorf("pipeline spec %s: release role %q is a failure destination with a %s role_intake_policy; a release failure destination needs an intake that hands the node off, since %s would strip it into what is usually the production pool; declare such an intake, or bind the role in bindings.role_bindings to a reservation someone owns", spec.Name, name, IntakeNone, IntakeNone)
		}
		// a repair request is for a node that failed, so a role that passing
		// nodes graduate to cannot carry it
		if spec.roles[name].class == roleClassGraduationTarget && b.roleIntakePolicy[name] == IntakeRepairRequest {
			return fmt.Errorf("pipeline spec %s: graduation role %q has a %s role_intake_policy; a repair request is for a node that failed, so declare it on a failure destination", spec.Name, name, IntakeRepairRequest)
		}
		// a release is only the strip; a quiesced one would need a step after it,
		// which can strand an unreserved node no tick finds
		if b.releaseRoles[name] && b.roleIntakePolicy[name].quiesces() {
			return fmt.Errorf("pipeline spec %s: release role %q has a quiesced role_intake_policy; a quiesced release would need a step after the strip, which can strand an unreserved node no tick finds; bind the role to a reservation instead", spec.Name, name)
		}
	}
	return nil
}

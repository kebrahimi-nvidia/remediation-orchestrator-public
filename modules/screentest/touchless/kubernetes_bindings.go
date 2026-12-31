// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The Kubernetes half of the bindings: core carries bindings.kubernetes
// opaque, so only this file knows its shape
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

var kubernetesBindingsKeys = []string{"fence_taint_key", "tolerated_taint_keys"}

type kubernetesBindings struct {
	// roleByValue inverts role_bindings; distinct values make it total
	roleByValue map[string]string
	// fenceTaintKey keys the fence. The tenant script defines it once for the
	// validator's tolerations and this binding, so the two cannot drift and
	// choosing or changing it is a script merge
	fenceTaintKey string
	// toleratedTaintKeys are the keys the validator's pods tolerate. The tenant
	// script passes one list to both, so they cannot drift and a change is a
	// script merge rather than a deploy
	toleratedTaintKeys map[string]bool
}

// parseKubernetesBindings refuses a release role's value: a release clears
// the label, so the value could never be read back on a node
//
//workflowcheck:ignore iterates sorted role names; no order is observable in the result
func parseKubernetesBindings(raw map[string]any, specName string, bound pipelineBindings) (kubernetesBindings, error) {
	context := fmt.Sprintf("pipeline spec %s: bindings.kubernetes", specName)
	if err := rejectUnknownKeys(raw, kubernetesBindingsKeys, context); err != nil {
		return kubernetesBindings{}, err
	}
	roleByValue := make(map[string]string, len(bound.roleBindings))
	for _, role := range slices.Sorted(maps.Keys(bound.roleBindings)) {
		value := bound.roleBindings[role]
		if problems := validation.IsValidLabelValue(value); len(problems) > 0 {
			return kubernetesBindings{}, fmt.Errorf("pipeline spec %s: bindings.role_bindings[%q] = %q is not a Kubernetes label value (%s), e.g. \"screening\"", specName, role, value, strings.Join(problems, "; "))
		}
		if other, taken := roleByValue[value]; taken {
			return kubernetesBindings{}, fmt.Errorf("pipeline spec %s: roles %q and %q are both bound to %q; a node carries one role label value, so each role needs its own", specName, other, role, value)
		}
		roleByValue[value] = role
	}
	for _, role := range slices.Sorted(maps.Keys(bound.roleIntakePolicy)) {
		switch {
		// every moved node is fenced, so none can land quiesced
		case bound.roleIntakePolicy[role].quiesces():
			return kubernetesBindings{}, fmt.Errorf("pipeline spec %s: role %q has a %s role_intake_policy, which the kubernetes platform cannot deliver; declare %s or %s", specName, role, IntakeQuiesced, IntakeNone, IntakeMaintenanceRequest)
		// a repair request is a NICo health override; kubernetes has no verb that raises one
		case bound.roleIntakePolicy[role] == IntakeRepairRequest:
			return kubernetesBindings{}, fmt.Errorf("pipeline spec %s: role %q has a %s role_intake_policy, which the kubernetes platform cannot deliver; declare %s or %s", specName, role, IntakeRepairRequest, IntakeNone, IntakeMaintenanceRequest)
		// a bound role would keep the requested node in the pipeline
		case bound.roleIntakePolicy[role] == IntakeMaintenanceRequest && !bound.releaseRoles[role]:
			return kubernetesBindings{}, fmt.Errorf("pipeline spec %s: role %q has a %s role_intake_policy but binds a role value; a kubernetes maintenance request hands the node off by a release, so list the role in bindings.release_roles", specName, role, IntakeMaintenanceRequest)
		}
	}
	fenceKey, err := parseKubeFenceTaintKey(raw, context)
	if err != nil {
		return kubernetesBindings{}, err
	}
	tolerated, err := parseKubeToleratedTaintKeys(raw, fenceKey, context)
	if err != nil {
		return kubernetesBindings{}, err
	}
	return kubernetesBindings{roleByValue: roleByValue, fenceTaintKey: fenceKey, toleratedTaintKeys: tolerated}, nil
}

// placement checks the fence. The engine fences every node it moves into a
// bound role and lifts the fence on release, so the fence spans every role: a
// missing fence means the node left the pipeline, not that it left its role
func (b kubernetesBindings) placement(phaseBindings map[pipeline.PhaseType]string) pipeline.Placement {
	return pipeline.Placement{Predicate: kubernetesFencePlaced{fenceTaintKey: b.fenceTaintKey}, PhaseBindings: phaseBindings}
}

// kubernetesFencePlaced reads the kubernetes sync's table: a node is placed
// while it carries the fence taint. The fence spans every role, so the binding
// goes unread
type kubernetesFencePlaced struct {
	fenceTaintKey string
}

// PlacedSQL matches the node by name only: the pipeline's node ID is the
// node registry's, which is the Kubernetes UID only when the registry is
// populated from Kubernetes, so it cannot stand in for the row's uid
func (kubernetesFencePlaced) PlacedSQL(hostnameExpr, _ string) string {
	// the sync stores taints as its marshalled Taint slice, keyed "key"
	return `EXISTS (
			SELECT 1 FROM kubernetes_nodes AS kn
			WHERE kn.tenant_uuid = @tenant_uuid
				AND kn.name = ` + hostnameExpr + `
				AND kn.taints @> jsonb_build_array(jsonb_build_object('key', @kubernetes_fence_taint_key::text))
		)`
}

func (p kubernetesFencePlaced) Args() map[string]any {
	return map[string]any{"kubernetes_fence_taint_key": p.fenceTaintKey}
}

// Validate refuses a check with no fence taint key, which would read every
// node as gone
func (p kubernetesFencePlaced) Validate(map[pipeline.PhaseType]string) error {
	if p.fenceTaintKey == "" {
		return fmt.Errorf("kubernetes placement check has no fence taint key")
	}
	return nil
}

func parseKubeFenceTaintKey(raw map[string]any, context string) (string, error) {
	const key = "fence_taint_key"
	value, present := raw[key]
	if !present {
		return "", fmt.Errorf("%s: %s is required; the validator's pods must tolerate the same key", context, key)
	}
	fenceKey, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("%s: %s must be a string, got %T", context, key, value)
	}
	if problems := validation.IsQualifiedName(fenceKey); len(problems) > 0 {
		return "", fmt.Errorf("%s: %s = %q is not a Kubernetes taint key (%s), e.g. \"example.com/screentest\"", context, key, fenceKey, strings.Join(problems, "; "))
	}
	return fenceKey, nil
}

// parseKubeToleratedTaintKeys refuses a declared empty list as a typo and our
// fence, which classification judges by role instead
func parseKubeToleratedTaintKeys(raw map[string]any, fenceKey string, context string) (map[string]bool, error) {
	const key = "tolerated_taint_keys"
	keys, err := stringSlice(raw, key, context)
	if err != nil {
		return nil, err
	}
	if _, declared := raw[key]; declared && len(keys) == 0 {
		return nil, fmt.Errorf("%s: %s is empty; omit the key to tolerate no taint", context, key)
	}
	tolerated := make(map[string]bool, len(keys))
	for _, taintKey := range keys {
		if taintKey == fenceKey {
			return nil, fmt.Errorf("%s: %s lists the fence_taint_key %q, which is judged by the node's role", context, key, taintKey)
		}
		if problems := validation.IsQualifiedName(taintKey); len(problems) > 0 {
			return nil, fmt.Errorf("%s: %s lists %q, which is not a Kubernetes taint key (%s), e.g. \"nvidia.com/gpu\"", context, key, taintKey, strings.Join(problems, "; "))
		}
		tolerated[taintKey] = true
	}
	return tolerated, nil
}

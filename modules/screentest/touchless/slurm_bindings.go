// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The Slurm wrapper's own half of bindings.slurm: core carries the block
// opaque, so only this file knows its keys and shape
package touchless

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// slurmBindingsKeys are the knobs the Slurm placement wrapper reads out of
// bindings.slurm
var slurmBindingsKeys = []string{
	"transient_drain_reason_prefix", "additional_safe_reservations_to_remove",
}

// slurmBindings is bindings.slurm parsed: the placement knobs only the
// Slurm wrapper consumes
type slurmBindings struct {
	transientDrainReasonPrefix string
	// removableReservations are the only memberships a move may strip: every
	// reservation a non-release role binds, plus the cutover extras. Never
	// empty: contract validation runs first and requires a bound testing role,
	// and an empty list would make the slurm module strip everything
	removableReservations []string
}

// parseSlurmBindings reads bindings.slurm, already extracted but still
// opaque to core. Absent entirely, the block defaults throughout — a
// cluster with no per-spec Slurm knob to set authors no block at all
func parseSlurmBindings(raw map[string]any, specName string, bound pipelineBindings) (slurmBindings, error) {
	context := fmt.Sprintf("pipeline spec %s: bindings.slurm", specName)
	if err := rejectUnknownKeys(raw, slurmBindingsKeys, context); err != nil {
		return slurmBindings{}, err
	}
	// a maintenance request is a Kubernetes object and a repair request is a
	// NICo one; slurm has no verb that files either
	for _, role := range slices.Sorted(maps.Keys(bound.roleIntakePolicy)) {
		if intake := bound.roleIntakePolicy[role]; intake == IntakeMaintenanceRequest || intake == IntakeRepairRequest {
			return slurmBindings{}, fmt.Errorf("pipeline spec %s: role %q has a %s role_intake_policy, which the slurm platform cannot deliver", specName, role, intake)
		}
	}
	b := slurmBindings{transientDrainReasonPrefix: transientDrainReasonPrefixDefault}
	if rawPrefix, present := raw["transient_drain_reason_prefix"]; present {
		prefix, ok := rawPrefix.(string)
		if !ok {
			return slurmBindings{}, fmt.Errorf("%s.transient_drain_reason_prefix must be a string, got %T", context, rawPrefix)
		}
		trimmed := strings.TrimSpace(prefix)
		if trimmed == "" {
			return slurmBindings{}, fmt.Errorf("%s.transient_drain_reason_prefix is empty; omit the key to take the default %q", context, transientDrainReasonPrefixDefault)
		}
		b.transientDrainReasonPrefix = trimmed
	}
	extras, err := stringSlice(raw, "additional_safe_reservations_to_remove", context)
	if err != nil {
		return slurmBindings{}, err
	}
	removable := slices.Clone(extras)
	for _, role := range slices.Sorted(maps.Keys(bound.roleBindings)) {
		removable = append(removable, bound.roleBindings[role])
	}
	slices.Sort(removable)
	b.removableReservations = slices.Compact(removable)
	return b, nil
}

// placement checks each phase's node is still a member of the reservation its
// role binds
func (slurmBindings) placement(phaseBindings map[pipeline.PhaseType]string) pipeline.Placement {
	return pipeline.Placement{Predicate: slurmReservationPlaced{}, PhaseBindings: phaseBindings}
}

// slurmReservationPlaced reads the slurm sync's tables: a node is placed while
// it is a member of the binding's reservation and the reservation's window is
// open, matching the slurm module's own reader (getNodeByKey), since
// membership in an expired reservation is exactly the stale placement the
// reads exist to catch
type slurmReservationPlaced struct{}

func (slurmReservationPlaced) PlacedSQL(hostnameExpr, bindingExpr string) string {
	return `EXISTS (
			SELECT 1 FROM slurm_nodes_reservations AS snr
			JOIN slurm_reservations AS r
				ON r.tenant_uuid = snr.tenant_uuid
				AND r.name = snr.reservation_name
				AND now() >= r.start_time AND now() < r.end_time
			WHERE snr.tenant_uuid = @tenant_uuid
				AND snr.node_id = ` + hostnameExpr + `
				AND snr.reservation_name = ` + bindingExpr + `
		)`
}

func (slurmReservationPlaced) Args() map[string]any { return nil }

// Validate refuses a placement with no phase bindings: the check reads the
// phase's reservation, so without one every node would read as gone
func (slurmReservationPlaced) Validate(phaseBindings map[pipeline.PhaseType]string) error {
	if len(phaseBindings) == 0 {
		return fmt.Errorf("slurm placement check has no phase bindings to check phases against")
	}
	return nil
}

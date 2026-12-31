// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The NICo placement wrapper: role-addressed placement over a data hall's
// claimed instances. The testing role is the hall itself, and a node leaves it
// by a release workflow, so every edit a Slurm placement performs on nodes
// (drain, strip, add) has no counterpart here
package touchless

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// nicoReleaseStarter is the one screentest call the placement makes. It starts
// one release workflow and does not wait for it to finish. The workflow is
// named from the instance, so a second start while the first is running
// answers pipeline.ErrReleaseOpen. Once the first has closed, a new start is
// accepted
type nicoReleaseStarter interface {
	StartNodeRelease(ctx workflow.Context, release pipeline.NodeRelease) error
}

// nicoPlacement implements PlacementCapability over the tick's population
type nicoPlacement struct {
	population    *nicoPopulation
	releases      nicoReleaseStarter
	eligibleNodes EligibleNodesCapability
	bindings      pipelineBindings
}

var _ PlacementCapability = (*nicoPlacement)(nil)

func newNicoPlacement(population *nicoPopulation, releases nicoReleaseStarter, eligibleNodes EligibleNodesCapability, bindings pipelineBindings) *nicoPlacement {
	return &nicoPlacement{population: population, releases: releases, eligibleNodes: eligibleNodes, bindings: bindings}
}

// NodesInRoles reads the population once per tick: every owned instance in
// the hall is an occupant of the bound testing role. A release role has no
// occupants to read. The unplaced set stays empty because no node is ever
// routed away from the hall into a placement of nothing; a failed node stays
// claimed until an operator acts, so it is in the hall's read. Freshness is
// moot: the read goes to NICo itself, with no synced snapshot to wait for
func (p *nicoPlacement) NodesInRoles(ctx workflow.Context, roles []string, _ []string, _ placementFreshness) (placementRead, error) {
	if len(roles) == 0 {
		return placementRead{}, fmt.Errorf("no roles requested; refusing an empty scope")
	}
	var occupied []string
	for _, role := range roles {
		placement, _, err := p.bindings.delivery(role)
		if err != nil {
			return placementRead{}, err
		}
		if placement != "" {
			occupied = append(occupied, role)
		}
	}
	read := placementRead{byRole: make(map[string][]string, len(roles)), unplaced: unplacedNodes{}}
	scope, err := p.eligibleNodes.EligibleNodes(ctx)
	if err != nil {
		return placementRead{}, err
	}
	if scope.kind == eligibleNone {
		// a pipeline nobody scoped must not touch the whole hall
		return read, nil
	}
	if err = p.population.load(ctx); err != nil {
		return placementRead{}, err
	}
	named, err := scope.matcher()
	if err != nil {
		return placementRead{}, err
	}
	var hostnames []string
	for _, hostname := range slices.Sorted(maps.Keys(p.population.byHost)) {
		if named(hostname) {
			hostnames = append(hostnames, hostname)
		}
	}
	for _, role := range occupied {
		read.byRole[role] = slices.Clone(hostnames)
	}
	return read, nil
}

// QuiesceNodes is a no-op: a claimed instance has no scheduler to drain, and
// work on it is fenced by the node lock instead
func (p *nicoPlacement) QuiesceNodes(_ workflow.Context, hostnames []string, _ string) (placementOutcome, error) {
	return placementOutcome{Succeeded: slices.Clone(hostnames)}, nil
}

// ResumeNodes is a no-op for the same reason
func (p *nicoPlacement) ResumeNodes(_ workflow.Context, hostnames []string) (placementOutcome, error) {
	return placementOutcome{Succeeded: slices.Clone(hostnames)}, nil
}

// EngineQuiescedNodes reports nothing: the pipeline never quiesces a node here,
// so no node carries a marker to lift
func (p *nicoPlacement) EngineQuiescedNodes(_ workflow.Context, _ []string) (map[string]string, error) {
	return nil, nil
}

// MoveGroups delivers a group by releasing each node: one release workflow per
// node, started for the node's claimed instance. The destination role's intake
// picks the outcome the release carries. A move into the
// bound testing role is refused, since nodes arrive there by claim and the
// pipeline has no way to put one in. A duplicate start while a release is open
// counts as delivered, and a node whose last release closed is started anew
func (p *nicoPlacement) MoveGroups(ctx workflow.Context, requests []moveRequest) []moveResult {
	results := make([]moveResult, len(requests))
	var releasing []int
	for i, request := range requests {
		_, release, err := p.bindings.delivery(request.ToRole)
		switch {
		case err != nil:
			results[i].Err = err
		case !release:
			results[i].Err = fmt.Errorf("role %q is bound to a data hall; the nico platform delivers only by release, since nodes enter the hall by claim", request.ToRole)
		default:
			releasing = append(releasing, i)
		}
	}
	if len(releasing) == 0 {
		return results
	}
	if err := p.population.load(ctx); err != nil {
		for _, i := range releasing {
			results[i].Err = err
		}
		return results
	}
	for _, i := range releasing {
		outcome := nicoReleaseOutcome(p.bindings.roleIntakePolicy[requests[i].ToRole])
		results[i].Outcome = p.release(ctx, requests[i].Hostnames, outcome)
	}
	return results
}

// release starts one release per node. A node the read does not hold has no
// claim to hand back, so it is reported missing instead of failing its group.
// The machine ID goes with the instance, so the release refuses a pairing that
// changed since the tick's read
func (p *nicoPlacement) release(ctx workflow.Context, hostnames []string, releaseOutcome string) placementOutcome {
	outcome := placementOutcome{Reasons: map[string]string{}}
	sorted := slices.Compact(slices.Sorted(slices.Values(hostnames)))
	for _, hostname := range sorted {
		member, found := p.population.byHost[hostname]
		if !found {
			outcome.Missing = append(outcome.Missing, hostname)
			continue
		}
		err := p.releases.StartNodeRelease(ctx, pipeline.NodeRelease{
			DataHall:   p.population.dataHall,
			InstanceID: member.InstanceID,
			MachineID:  member.MachineID,
			Outcome:    releaseOutcome,
		})
		switch {
		case err == nil || errors.Is(err, pipeline.ErrReleaseOpen):
			outcome.Succeeded = append(outcome.Succeeded, hostname)
		default:
			outcome.Rejected = append(outcome.Rejected, hostname)
			outcome.Reasons[hostname] = err.Error()
		}
	}
	return outcome
}

// VerifyRoleContract checks the live fact spec load cannot see: the hall is
// readable. The listing routes the testing role's bound hall through the nico
// module, which refuses a hall it is not configured for, so a successful
// listing confirms the binding names a real hall
func (p *nicoPlacement) VerifyRoleContract(ctx workflow.Context, roles []string) error {
	for _, role := range roles {
		if _, _, err := p.bindings.delivery(role); err != nil {
			return err
		}
	}
	return p.population.load(ctx)
}

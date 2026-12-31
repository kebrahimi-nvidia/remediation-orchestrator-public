// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The NICo protocol boundary: the claimed-instance population the wrappers
// read, as the screentest module projects it
//
// A claimed instance is the unit of membership: the pipeline owns the
// instances the claim workflow marked with a request, a node's identity is
// its hardware serial, and a node leaves the pipeline by a release workflow
// handing its claim back, never by a placement edit.
//
// nico_-prefixed files are this package's NICo-specific code
package touchless

import (
	"fmt"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

// assembleNico is the NICo registry entry's assembly
func assembleNico(cfg ModuleConfig, _ scriptrt.Module, deps PlatformDeps) (*Module, error) {
	return assembleNicoWrappedPipeline(cfg, deps.ScreenTest,
		deps.ScreenTest, newCounterMetrics(deps.Metrics), deps.History, deps.ResolveBCM)
}

// assembleNicoWrappedPipeline is the one assembly every NICo module goes
// through. The population is built per tick, so its read never outlives the
// tick
func assembleNicoWrappedPipeline(cfg ModuleConfig, starter nicoReleaseStarter,
	screentestMod screentestModule, metrics MetricsCapability, historyMod historyModule,
	resolveBCM func(pipelineBindings) (BCMCapability, error),
) (*Module, error) {
	if cfg.Platform != PlatformNico {
		return nil, fmt.Errorf("config selects platform %q; this assembly wires the %s wrapper set", cfg.Platform, PlatformNico)
	}
	return &Module{platform: PlatformNico, build: func(spec *pipelineSpec, scope pipeline.ResolvedScope) (Deps, error) {
		bindings := spec.bindings
		bcmHealth, err := resolveBCM(bindings)
		if err != nil {
			return Deps{}, err
		}
		nicoBound, ok := bindings.platform.(nicoBindings)
		if !ok {
			return Deps{}, fmt.Errorf("nico assembly needs nico bindings, got %T; refusing a producer bug", bindings.platform)
		}
		population := newNicoPopulation(screentestMod, nicoBound.role, nicoBound.dataHall)
		eligibility := newPipelineEligibility(screentestMod, scope)
		classifier := newNicoClassifier(population, screentestMod)
		return Deps{
			Placement:      newNicoPlacement(population, starter, eligibility, bindings),
			Eligibility:    eligibility,
			Classifier:     classifier,
			Registry:       newNicoIdentity(population),
			ScreenTest:     newScreentestLauncher(screentestMod, bindings),
			Recorder:       newPipelineRecorder(screentestMod, bindings),
			Notifier:       newPipelineNotifier(screentestMod, bindings),
			Metrics:        metrics,
			Evidence:       newPipelineEvidence(screentestMod, historyMod, classifier.locate),
			Locks:          newScreentestLocks(screentestMod),
			BCM:            bcmHealth,
			Fitness:        newSharedStoreFitness(screentestMod),
			OperatorInputs: newPipelineOperatorInputs(screentestMod),
			Printer:        activityPrinter{},
			Clock:          workflowClock{},
		}, nil
	}}, nil
}

// nicoPopulation is the tick's one read of the hall's claimed instances. It
// is built per tick and holds no state across ticks; every wrapper of the
// tick answers from the same read, so the placement and the classification
// of one tick cannot disagree about who is in the hall
type nicoPopulation struct {
	claims claimLister
	role   string
	// dataHall is the value the testing role binds
	dataHall string

	// byHost is nil until the tick's one read
	byHost map[string]pipeline.ClaimedNode
}

// claimLister is the one screentest call the population makes
type claimLister interface {
	ListClaimedNodes(ctx workflow.Context, dataHall, status string) ([]pipeline.ClaimedNode, error)
}

func newNicoPopulation(claims claimLister, role, dataHall string) *nicoPopulation {
	return &nicoPopulation{claims: claims, role: role, dataHall: dataHall}
}

// load reads the hall once. No status filter: the classifier needs every
// status to judge, and filtering server-side would hide a node mid-repair
func (p *nicoPopulation) load(ctx workflow.Context) error {
	if p.byHost != nil {
		return nil
	}
	claimed, err := p.claims.ListClaimedNodes(ctx, p.dataHall, "")
	if err != nil {
		return fmt.Errorf("read claimed instances of data hall %q bound by role %q (bindings.role_bindings.%s): %w", p.dataHall, p.role, p.role, err)
	}
	byHost := make(map[string]pipeline.ClaimedNode, len(claimed))
	for _, node := range claimed {
		hostname := strings.TrimSpace(node.Hostname)
		if hostname == "" {
			return fmt.Errorf("claimed instance %s (serial %s) carries a screening claim but no registry hostname; the node registry names every node",
				node.InstanceID, node.Serial)
		}
		node.Hostname = hostname
		byHost[hostname] = node
	}
	p.byHost = byHost
	return nil
}

// nicoIdentity looks up a node's serial number by hostname. It reads the
// serial from the claimed-node listing, which already copied it from the node
// registry, so it does not query the registry again. A hostname that is not
// in the claimed set gets no entry in the result.
type nicoIdentity struct {
	population *nicoPopulation
}

var _ NodeRegistryCapability = nicoIdentity{}

func newNicoIdentity(population *nicoPopulation) nicoIdentity {
	return nicoIdentity{population: population}
}

func (i nicoIdentity) LookupNodeIDs(ctx workflow.Context, hostnames []string) (map[string]string, error) {
	if err := i.population.load(ctx); err != nil {
		return nil, err
	}
	ids := make(map[string]string, len(hostnames))
	for _, hostname := range hostnames {
		if member, found := i.population.byHost[hostname]; found {
			ids[hostname] = member.Serial
		}
	}
	return ids, nil
}

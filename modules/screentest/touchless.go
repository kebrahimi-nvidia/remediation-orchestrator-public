// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/bcm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// TouchlessSeam pins every policy knob the touchless seam hides, exported so
// simulator-backed assemblies reuse the pins instead of restating them
type TouchlessSeam struct {
	*Module
}

// ResolveScreenTest resolves a validator into an opaque handle for later launches
// and rejects unsupported dispatch configurations.
func (s TouchlessSeam) ResolveScreenTest(ctx workflow.Context, scriptName, workflowName string) (touchless.ResolvedScreenTest, error) {
	validator, err := s.Module.ResolveScreenTest(ctx, scriptName, workflowName)
	if err != nil {
		return touchless.ResolvedScreenTest{}, err
	}
	declaredLaunchArgs := validator.DeclaredLaunchArgNames()
	acceptsDispatch := slices.Contains(declaredLaunchArgs, sharedresultstore.DispatchContractLaunchArg)
	declaresDispatch := validator.Contract() == ContractDispatch
	// Recorded ticks can resolve validators registered before protocol declarations.
	if acceptsDispatch != declaresDispatch && sharedStoreExecutionEnabled(ctx) {
		if acceptsDispatch {
			return touchless.ResolvedScreenTest{}, fmt.Errorf("validator %s/%s declares launch argument %q but requires contract=%q for dispatch suites", scriptName, workflowName, sharedresultstore.DispatchContractLaunchArg, ContractDispatch)
		}
		return touchless.ResolvedScreenTest{}, fmt.Errorf("dispatch validator %s/%s must declare launch argument %q", scriptName, workflowName, sharedresultstore.DispatchContractLaunchArg)
	}
	if acceptsDispatch &&
		(len(validator.phaseConfigs) != 1 || validator.phaseConfigs[0] == nil || validator.phaseConfigs[0].PhaseType != fixedPhaseTypeSingle) {
		return touchless.ResolvedScreenTest{}, fmt.Errorf("dispatch validator %s/%s requires one single-group phase", scriptName, workflowName)
	}
	return touchless.NewResolvedScreenTest(validator, declaredLaunchArgs), nil
}

func (s TouchlessSeam) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.PipelineScope) (int64, error) {
	return s.Module.GetOrCreatePipelineRun(ctx, scope)
}

// ListClaimedNodes converts the module's claimed-node projection into the
// pipeline contract type, which the touchless package can name
func (s TouchlessSeam) ListClaimedNodes(ctx workflow.Context, dataHall, status string) ([]pipeline.ClaimedNode, error) {
	claimed, err := s.Module.ListClaimedNodes(ctx, dataHall, status)
	if err != nil {
		return nil, err
	}
	nodes := make([]pipeline.ClaimedNode, len(claimed))
	for i, node := range claimed {
		// Conversion rather than field copying, so a field added to one side
		// fails to compile until the other follows
		nodes[i] = pipeline.ClaimedNode(node)
	}
	return nodes, nil
}

// StartNodeRelease converts the pipeline contract type into the release
// workflow's arguments. A conversion keeps the two types in step: a field
// added to one side fails to compile until the other follows
func (s TouchlessSeam) StartNodeRelease(ctx workflow.Context, release pipeline.NodeRelease) error {
	return s.Module.StartNodeRelease(ctx, ReleaseNodeWorkflowArgs(release))
}

// touchless registers here because it reaches screentest only through this
// seam, which keeps the touchless package free of the screentest module.
func init() {
	// An empty registration offers touchless in onboarding.
	modules.RegisterModuleDescriptor("touchless", modules.ModuleRegistration{})
	modules.RegisterConstruct("touchless", func(cfg *touchless.ModuleConfig, l *modules.Loader, _ modules.Infra, _ worker.Worker) (scriptrt.Module, error) {
		platformName, err := cfg.PlatformModule()
		if err != nil {
			return nil, err
		}
		platformMod, err := modules.LoadDependency[scriptrt.Module](l, platformName)
		if err != nil {
			return nil, err
		}
		screentestMod, err := modules.LoadDependency[*Module](l, ModuleName)
		if err != nil {
			return nil, err
		}
		registryMod, err := modules.LoadDependency[*noderegistry.Module](l, "noderegistry")
		if err != nil {
			return nil, err
		}
		metricsMod, err := modules.LoadDependency[*metrics.Module](l, "metrics")
		if err != nil {
			return nil, err
		}
		historyMod, err := modules.LoadDependency[*history.Module](l, "history")
		if err != nil {
			return nil, err
		}
		seam := TouchlessSeam{screentestMod}
		// whether any resolved spec's check_bcm can be honored is a per-spec
		// question the module answers at each tick; this cluster's own
		// question is only whether it names an instance at all
		var bcmMod *bcm.Module
		if cfg.BCMModule != "" {
			if bcmMod, err = modules.LoadDependency[*bcm.Module](l, cfg.BCMModule); err != nil {
				return nil, fmt.Errorf("touchless bcm_module %q is unavailable: %w", cfg.BCMModule, err)
			}
		}
		pipelineMod, err := touchless.NewPipeline(*cfg, platformMod, touchless.PlatformDeps{
			ScreenTest: seam,
			Registry:   registryMod,
			Metrics:    metricsMod,
			History:    historyMod,
			ResolveBCM: touchless.NewBCMResolver(bcmMod),
		})
		if err != nil {
			return nil, err
		}
		// the pipeline page reports touchless available from this platform, so
		// it is recorded only once the tenant's touchless module exists
		screentestMod.setTouchlessPlatform(cfg.Platform)
		return pipelineMod, nil
	})
}

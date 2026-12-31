// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The screentest module boundary: the slice of the parent module the
// wrappers perform against, with every policy knob already pinned — the
// wiring-side adapter binds *screentest.Module to this interface, because it
// lives where the screentest package is importable and this one does not. Contract
// types live in the pipeline subpackage, the one home both sides can import
package touchless

import (
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

// ResolvedScreenTest is a test's registered configuration, resolved once and
// carried opaquely: only the wiring-side adapter that minted it opens it
type ResolvedScreenTest struct {
	handle             any
	declaredLaunchArgs []string
}

func NewResolvedScreenTest(handle any, declaredLaunchArgs []string) ResolvedScreenTest {
	return ResolvedScreenTest{handle: handle, declaredLaunchArgs: slices.Clone(declaredLaunchArgs)}
}

func (r ResolvedScreenTest) Handle() any {
	return r.handle
}

// DeclaresLaunchArg reports whether the resolved validator accepts name.
// Keeping this metadata beside the opaque handle lets the engine reject a
// mismatched spec before any gate or launch side effects occur.
func (r ResolvedScreenTest) DeclaresLaunchArg(name string) bool {
	return slices.Contains(r.declaredLaunchArgs, name)
}

type screentestModule interface {
	ApplyTransitionRecords(ctx workflow.Context, args pipeline.ApplyTransitionRecordsArgs) (*pipeline.ApplyTransitionRecordsResult, error)

	// ResolveScreenTest looks up a test's registered configuration; the
	// lookup records the test's whole script in history, so a tick resolves
	// each test once rather than at every launch
	ResolveScreenTest(ctx workflow.Context, scriptName, workflowName string) (ResolvedScreenTest, error)

	// LaunchScreenTests gates and starts a phase's tests from one activity per
	// chunk, answering every request in request order
	LaunchScreenTests(ctx workflow.Context, call pipeline.LaunchScreenTestsCall) []pipeline.LaunchScreenTestResult

	// SendPipelineNotifications raises or clears keyed conditions in one
	// activity; empty hostnames clear a key without posting. Action is the
	// one-sentence operator ask the message renders; DomainName is set only
	// when the group really is a domain, associating the key with the domains
	// summary
	SendPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64, notifications []pipeline.PipelineNotification) error

	// ListRaisedPipelineNotifications reads the channel's currently raised (not
	// yet cleared) pipeline conditions for the scope, in key order
	ListRaisedPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope) ([]pipeline.RaisedPipelineNotification, error)

	// GetPipelineEligibleNodesFilter reads the scope's operator-set
	// eligible-node filter
	GetPipelineEligibleNodesFilter(ctx workflow.Context, args pipeline.GetPipelineEligibleNodesFilterArgs) (*pipeline.GetPipelineEligibleNodesFilterResult, error)

	// GetPipelineTestStatuses reads one test's latest per-node statuses with
	// the pipeline read semantics already pinned (reset epochs applied, no
	// age horizon)
	GetPipelineTestStatuses(ctx workflow.Context, args pipeline.GetPipelineTestStatusesArgs) (*pipeline.GetPipelineTestStatusesResult, error)

	// GetNodeLastTransitions reads each node's current projection and the
	// transition it points at
	GetNodeLastTransitions(ctx workflow.Context, args pipeline.GetNodeLastTransitionsArgs) (*pipeline.GetNodeLastTransitionsResult, error)

	// GetTestRunParticipants reads every hostname one test's runs have
	// touched, reset epochs applied; a node that left every placement is
	// still visible here
	GetTestRunParticipants(ctx workflow.Context, args pipeline.GetPipelineRunParticipantsArgs) ([]history.RunParticipant, error)

	// GetLockedNodes reports which of the hostnames hold a screen-test node
	// lock and the run holding each
	GetLockedNodes(ctx workflow.Context, hostnames []string) ([]pipeline.PipelineNodeLock, error)

	// GetActivePipelineDomainThresholdOverrides reads one scope's active
	// threshold overrides in a single snapshot
	GetActivePipelineDomainThresholdOverrides(ctx workflow.Context, args pipeline.GetActivePipelineDomainThresholdOverridesArgs) (*pipeline.GetActivePipelineDomainThresholdOverridesResult, error)

	// MarkPipelineDomainThresholdOverridesUsed consumes threshold overrides by id
	MarkPipelineDomainThresholdOverridesUsed(ctx workflow.Context, scope pipeline.PipelineScope, thresholdOverrideIDs []int64) error

	// GetE2EDynamicThresholdLaunchTags returns the operator-set hw/sw config
	// run tags; empty when unset
	GetE2EDynamicThresholdLaunchTags(ctx workflow.Context) ([]string, error)

	// GetOrCreatePipelineRun gets or creates the run row for a scope's
	// script/entrypoint identity
	GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.PipelineScope) (int64, error)

	// RegisterPipeline records a pipeline and the spec it ticks with
	RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error

	// ResetPipelineTests resets the given screen tests for the given nodes in one transaction
	ResetPipelineTests(ctx workflow.Context, args pipeline.ResetPipelineTestsArgs) error

	// GetPipelineRetestMarks reads each node's newest reset at one phase and its newest routing out of it
	GetPipelineRetestMarks(ctx workflow.Context, args pipeline.GetPipelineRetestMarksArgs) (*pipeline.GetPipelineRetestMarksResult, error)

	// ListClaimedNodes reads the validated claimed instances of one data hall
	// with registry-resolved hostnames; an empty status keeps every one
	ListClaimedNodes(ctx workflow.Context, dataHall, status string) ([]pipeline.ClaimedNode, error)

	// StartNodeRelease starts the release workflow for one claimed instance
	// and returns once it has started. It answers pipeline.ErrReleaseOpen
	// when a release for the instance is still running
	StartNodeRelease(ctx workflow.Context, release pipeline.NodeRelease) error

	// NodeLocations places every hostname in one read; a hostname the
	// deployment's topology provider cannot place is absent from the answer
	NodeLocations(ctx workflow.Context, hostnames []string) (map[string]topology.NodeLocation, error)

	// SharedResultStoreConfigured lets begin_tick refuse a spec that names a
	// fitness policy before any effect, rather than lose every decision
	SharedResultStoreConfigured(ctx workflow.Context) (bool, error)

	// DecideSharedResultStoreFitness goes through the screentest module
	// because it owns the shared result store's configuration and HTTP profile
	DecideSharedResultStoreFitness(ctx workflow.Context, policyID, policyVersion string, subject sharedresultstore.FitnessSubject) (sharedresultstore.FitnessDecision, error)
}

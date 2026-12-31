// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Shared capability fakes: one configurable stand-in per capability seam,
// so failure and refusal shapes are dialed per test instead of per fake
package touchless

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

// fakeScreentest stands in for the parent screentest module behind the
// recorder and launcher wrappers
type fakeScreentest struct {
	// calls flattens every record written; writes counts activity calls
	calls  []pipeline.BatchApplyNodeTransitionArgs
	writes int
	// batches keeps each activity call's records apart
	batches [][]pipeline.BatchApplyNodeTransitionArgs
	// result answers each record of a call
	result pipeline.BatchApplyNodeTransitionResult
	// resultOnWrite answers result only on the numbered activity call
	// (1-based) and lands every other call; 0 answers it on every call
	resultOnWrite int
	err           error
	// errOnWrite fails the numbered activity call (1-based) instead of err
	// failing every call
	errOnWrite int

	// launchable is the can-launch gate's verdict; nil echoes the request
	launchable []string

	// locations seeds NodeLocations; locationReads records each call's hostnames
	locations     map[string]topology.NodeLocation
	locationsErr  error
	locationReads [][]string
	launchErr     error
	// batchCalls logs each batch launch call; batchResults, when set, is
	// every call's answer as given
	batchCalls   []pipeline.LaunchScreenTestsCall
	batchResults []pipeline.LaunchScreenTestResult
	resolveErr   error
	resolves     []string
	// declaredLaunchArgs models the immutable argument declarations carried by
	// a resolved validator, keyed by its script/workflow identity.
	declaredLaunchArgs map[testIdentity][]string

	notifications     []notifyCall
	notifyErr         error
	sendActivityCalls int

	// raisedNotifications is the durable dedup's stateful view: a resolved
	// send erases its key's row and anything else (re)writes it, the same as
	// the store; a caller can still seed it directly for a Standing-only
	// fixture that never calls Send first
	raisedNotifications []pipeline.RaisedPipelineNotification

	eligibleFilter string
	eligibleErr    error
	eligibleReads  int

	testStatuses []pipeline.PipelineTestStatus
	statusCalls  []pipeline.GetPipelineTestStatusesArgs
	statusErr    error

	lastTransitions []pipeline.NodeLastTransition

	storyCalls       []pipeline.GetNodeLastTransitionsArgs
	storyErr         error
	runParticipants  []history.RunParticipant
	participantCalls []pipeline.GetPipelineRunParticipantsArgs

	lockedNodes []pipeline.PipelineNodeLock
	lockErr     error

	// nilResults models a broken seam partner answering (nil, nil) from
	// every pointer-returning method
	nilResults bool

	activeThresholdOverrides    []pipeline.PipelineDomainThresholdOverride
	thresholdOverrideReadScopes []pipeline.PipelineScope
	markedUsed                  [][]int64
	dynamicTags                 []string
	thresholdOverrideErr        error
	markUsedErr                 error
	dynamicTagsErr              error

	// pipelineRunID is the minted run id GetOrCreatePipelineRun answers with
	pipelineRunID  int64
	pipelineRunErr error

	storeResetCalls []pipeline.ResetPipelineTestsArgs

	storeRetestMarks    []pipeline.PipelineRetestMarks
	storeRetestMarksErr error

	sharedStoreConfigured bool
	fitnessRequests       []fitnessRequest
	fitnessErr            error
}

type fitnessRequest struct {
	policyID, policyVersion string
	subject                 sharedresultstore.FitnessSubject
}

func (f *fakeScreentest) SharedResultStoreConfigured(workflow.Context) (bool, error) {
	return f.sharedStoreConfigured, nil
}

func (f *fakeScreentest) DecideSharedResultStoreFitness(_ workflow.Context, policyID, policyVersion string, subject sharedresultstore.FitnessSubject) (sharedresultstore.FitnessDecision, error) {
	f.fitnessRequests = append(f.fitnessRequests, fitnessRequest{policyID: policyID, policyVersion: policyVersion, subject: subject})
	if f.fitnessErr != nil {
		return sharedresultstore.FitnessDecision{}, f.fitnessErr
	}
	return sharedresultstore.FitnessDecision{RecordID: fmt.Sprintf("fdr-%d", len(f.fitnessRequests)), Verdict: v3.FitnessVerdictFit}, nil
}

func (f *fakeScreentest) GetPipelineTestStatuses(_ workflow.Context, args pipeline.GetPipelineTestStatusesArgs) (*pipeline.GetPipelineTestStatusesResult, error) {
	f.statusCalls = append(f.statusCalls, args)
	if f.nilResults {
		return nil, nil
	}
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	return &pipeline.GetPipelineTestStatusesResult{Statuses: f.testStatuses}, nil
}

func (f *fakeScreentest) GetTestRunParticipants(_ workflow.Context, args pipeline.GetPipelineRunParticipantsArgs) ([]history.RunParticipant, error) {
	f.participantCalls = append(f.participantCalls, args)
	if f.storyErr != nil {
		return nil, f.storyErr
	}
	return f.runParticipants, nil
}

func (f *fakeScreentest) GetNodeLastTransitions(_ workflow.Context, args pipeline.GetNodeLastTransitionsArgs) (*pipeline.GetNodeLastTransitionsResult, error) {
	f.storyCalls = append(f.storyCalls, args)
	if f.nilResults {
		return nil, nil
	}
	if f.storyErr != nil {
		return nil, f.storyErr
	}
	return &pipeline.GetNodeLastTransitionsResult{Transitions: f.lastTransitions}, nil
}

func (f *fakeScreentest) GetActivePipelineDomainThresholdOverrides(_ workflow.Context, args pipeline.GetActivePipelineDomainThresholdOverridesArgs) (*pipeline.GetActivePipelineDomainThresholdOverridesResult, error) {
	f.thresholdOverrideReadScopes = append(f.thresholdOverrideReadScopes, args.Scope)
	if f.thresholdOverrideErr != nil {
		return nil, f.thresholdOverrideErr
	}
	if f.nilResults {
		return nil, nil
	}
	return &pipeline.GetActivePipelineDomainThresholdOverridesResult{Overrides: f.activeThresholdOverrides}, nil
}

func (f *fakeScreentest) MarkPipelineDomainThresholdOverridesUsed(_ workflow.Context, _ pipeline.PipelineScope, thresholdOverrideIDs []int64) error {
	if f.markUsedErr != nil {
		return f.markUsedErr
	}
	f.markedUsed = append(f.markedUsed, thresholdOverrideIDs)
	return nil
}

func (f *fakeScreentest) GetE2EDynamicThresholdLaunchTags(_ workflow.Context) ([]string, error) {
	if f.dynamicTagsErr != nil {
		return nil, f.dynamicTagsErr
	}
	return f.dynamicTags, nil
}

func (f *fakeScreentest) GetLockedNodes(_ workflow.Context, _ []string) ([]pipeline.PipelineNodeLock, error) {
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	return f.lockedNodes, nil
}

// ListClaimedNodes answers an empty hall; NICo tests wrap the fake to seed claims
func (f *fakeScreentest) ListClaimedNodes(_ workflow.Context, _, _ string) ([]pipeline.ClaimedNode, error) {
	return nil, nil
}

// StartNodeRelease refuses; NICo tests pass a fakeReleaseStarter instead
func (f *fakeScreentest) StartNodeRelease(_ workflow.Context, _ pipeline.NodeRelease) error {
	return errors.New("fakeScreentest starts no release")
}

func (f *fakeScreentest) RegisterPipeline(_ workflow.Context, _ pipeline.RegisterPipelineArgs) error {
	return nil
}

// NodeLocations answers the seeded placements; a hostname not seeded is absent
func (f *fakeScreentest) NodeLocations(_ workflow.Context, hostnames []string) (map[string]topology.NodeLocation, error) {
	f.locationReads = append(f.locationReads, hostnames)
	if f.locationsErr != nil {
		return nil, f.locationsErr
	}
	placed := map[string]topology.NodeLocation{}
	for _, hostname := range hostnames {
		if location, ok := f.locations[hostname]; ok {
			placed[hostname] = location
		}
	}
	return placed, nil
}

func (f *fakeScreentest) GetOrCreatePipelineRun(_ workflow.Context, _ pipeline.PipelineScope) (int64, error) {
	if f.pipelineRunErr != nil {
		return 0, f.pipelineRunErr
	}
	return f.pipelineRunID, nil
}

func (f *fakeScreentest) ResetPipelineTests(_ workflow.Context, args pipeline.ResetPipelineTestsArgs) error {
	f.storeResetCalls = append(f.storeResetCalls, args)
	return nil
}

func (f *fakeScreentest) GetPipelineRetestMarks(_ workflow.Context, args pipeline.GetPipelineRetestMarksArgs) (*pipeline.GetPipelineRetestMarksResult, error) {
	if f.nilResults {
		return nil, nil
	}
	if f.storeRetestMarksErr != nil {
		return nil, f.storeRetestMarksErr
	}
	return &pipeline.GetPipelineRetestMarksResult{Marks: f.storeRetestMarks}, nil
}

type notifyCall struct {
	Channel  string
	Scope    pipeline.PipelineScope
	RunID    int64
	Phase    string
	TestName string
	Hosts    []string
	Status   string
	Reason   string
	Action   string
	Key      string
	Group    string
	Domain   string
}

func (f *fakeScreentest) ApplyTransitionRecords(_ workflow.Context, args pipeline.ApplyTransitionRecordsArgs) (*pipeline.ApplyTransitionRecordsResult, error) {
	f.writes++
	f.calls = append(f.calls, args.Records...)
	f.batches = append(f.batches, args.Records)
	if f.nilResults {
		return nil, nil
	}
	if f.err != nil && (f.errOnWrite == 0 || f.errOnWrite == f.writes) {
		return nil, f.err
	}
	results := make([]pipeline.UnwrittenNodes, len(args.Records))
	if f.resultOnWrite == 0 || f.resultOnWrite == f.writes {
		for i := range results {
			results[i] = f.result.UnwrittenNodes
		}
	}
	return &pipeline.ApplyTransitionRecordsResult{Records: results}, nil
}

func (f *fakeScreentest) SendPipelineNotifications(_ workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64, notifications []pipeline.PipelineNotification) error {
	f.sendActivityCalls++
	if f.notifyErr != nil {
		return f.notifyErr
	}
	for _, notification := range notifications {
		f.notifications = append(f.notifications, notifyCall{
			Channel: channel, Scope: scope, RunID: pipelineRunID,
			Phase: notification.Phase, TestName: notification.Condition, Hosts: append([]string(nil), notification.Hostnames...),
			Status: notification.Status, Reason: notification.Reason, Action: notification.Action,
			Key: notification.NotificationKey, Group: notification.Group, Domain: notification.DomainName,
		})
		// a resolved send clears its key's raised row; anything else (re)writes
		// it, so ListRaisedPipelineNotifications answers from what actually sent
		// instead of a fixture the test set up by hand
		kept := f.raisedNotifications[:0]
		for _, row := range f.raisedNotifications {
			if row.NotificationKey != notification.NotificationKey {
				kept = append(kept, row)
			}
		}
		f.raisedNotifications = kept
		if notification.Status != pipeline.NotificationStatusResolved {
			f.raisedNotifications = append(f.raisedNotifications, pipeline.RaisedPipelineNotification{NotificationKey: notification.NotificationKey, Phase: notification.Phase, Hostnames: notification.Hostnames})
		}
	}
	return nil
}

func (f *fakeScreentest) ListRaisedPipelineNotifications(_ workflow.Context, _ string, _ pipeline.PipelineScope) ([]pipeline.RaisedPipelineNotification, error) {
	return f.raisedNotifications, nil
}

func (f *fakeScreentest) GetPipelineEligibleNodesFilter(_ workflow.Context, _ pipeline.GetPipelineEligibleNodesFilterArgs) (*pipeline.GetPipelineEligibleNodesFilterResult, error) {
	f.eligibleReads++
	if f.nilResults {
		return nil, nil
	}
	if f.eligibleErr != nil {
		return nil, f.eligibleErr
	}
	return &pipeline.GetPipelineEligibleNodesFilterResult{NodeIDFilter: f.eligibleFilter}, nil
}

// fakeResolved is the handle the fake mints, standing in for the validator's test identity
type fakeResolved struct{ scriptName, workflowName string }

func (f *fakeScreentest) ResolveScreenTest(_ workflow.Context, scriptName, workflowName string) (ResolvedScreenTest, error) {
	if f.resolveErr != nil {
		return ResolvedScreenTest{}, f.resolveErr
	}
	f.resolves = append(f.resolves, scriptName+"/"+workflowName)
	identity := testIdentity{scriptName: scriptName, workflowName: workflowName}
	return NewResolvedScreenTest(
		fakeResolved{scriptName: scriptName, workflowName: workflowName},
		f.declaredLaunchArgs[identity],
	), nil
}

// LaunchScreenTests records the call and answers it from batchResults when
// set, otherwise from the launchable and launchErr knobs
func (f *fakeScreentest) LaunchScreenTests(_ workflow.Context, call pipeline.LaunchScreenTestsCall) []pipeline.LaunchScreenTestResult {
	f.batchCalls = append(f.batchCalls, call)
	if f.batchResults != nil {
		return f.batchResults
	}
	results := make([]pipeline.LaunchScreenTestResult, len(call.Requests))
	for i, req := range call.Requests {
		if f.launchErr != nil {
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestErrored, Error: f.launchErr.Error()}
			continue
		}
		var accepted []string
		if f.launchable != nil && len(f.launchable) < len(req.Hostnames) {
			accepted = f.launchable
		}
		switch {
		case accepted != nil && len(accepted) < req.MinLaunchable:
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestRefused, Accepted: accepted}
		case accepted != nil:
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestPartial, Accepted: accepted, WorkflowID: fmt.Sprintf("batch-%d", i)}
		default:
			results[i] = pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestLaunched, WorkflowID: fmt.Sprintf("batch-%d", i)}
		}
	}
	return results
}

// fakeCluster stands in for the world the executor acts on. Every capability
// call appends to one ordered log, so tests assert on the sequence of world
// mutations — the property the executor exists to get right — rather than on
// internal state
type fakeCluster struct {
	// clock answers every Clock read and counts them; deps builds it on first use
	clock   *testClock
	bcmDown map[string]string
	// roleMembers maps a role name to the hostnames in its placement
	roleMembers map[string][]string
	// unplaced are nodes in no reservation; the placement read lists one only
	// when the tick's routed nominees include it
	unplaced map[string]bool
	// handoffs is each node's latest handoff transition, the way the store
	// answers it: rows of any other type written since do not move it
	handoffs map[string]pipeline.NodeTransitionType
	// releaseRoles are roles whose delivery clears a node's placement
	releaseRoles map[string]bool
	// eligible is the operator's eligibility scope; the zero value is an
	// unscoped pipeline
	eligible eligibleNodes
	// nodeIDs maps hostname to its durable identity; an absent entry is an
	// unregistered node
	nodeIDs map[string]string
	// launchabilityByHost, groups, and racks configure what ClassifyNodes
	// reports per hostname; a hostname absent from racks has no rack label
	launchabilityByHost map[string]Launchability
	groups              map[string]string
	racks               map[string]string
	// lookupCalls records the hostnames each LookupNodeIDs call asked for
	lookupCalls [][]string
	// classifyCalls counts ClassifyNodes reads, for the one-read-per-phase pins
	classifyCalls int
	// placementCalls counts NodesInRoles invocations, for one-read-per-phase pins
	placementCalls int
	// placementFreshness records each NodesInRoles read's freshness hint
	placementFreshness []placementFreshness
	// runScopes records the scope each pipeline-run mint was asked under
	runScopes []pipeline.PipelineScope
	// runTags records the run-selection tag of each mint's scope
	runTags []string
	// registered records each pipeline registration; registerErr fails it
	registered  []pipeline.RegisterPipelineArgs
	registerErr error
	// overrideReadScopes records the scope each threshold-override read was
	// asked under
	overrideReadScopes []pipeline.PipelineScope

	// calls is the ordered log of world mutations
	calls []string

	recorded []PlannedAction
	moved    []moveCall
	// moveGroupCalls records each MoveGroups call as the requests it carried
	moveGroupCalls [][]moveCall
	// moveFailures fails the request naming the host, so one group fails while its siblings land
	moveFailures map[string]error
	// moveRejections answers the request naming the host with a foreign-drain rejection
	moveRejections map[string]string

	participation []runParticipant

	registryErr error
	classifyErr error
	moveErr     error
	resumeErr   error
	// resetCalls logs every ResetPhaseTest request the executor issued
	resetCalls  []ResetPhaseTestRequest
	resetScopes []pipeline.PipelineScope
	resetErr    error
	// retestMarks seeds RetestMarks' answer, keyed by
	// datacenter node id; retestMarkReads logs each read's phase and ids
	retestMarks     map[string]time.Time
	routedMarks     map[string]time.Time
	retestMarkReads []retestMarkRead
	retestMarksErr  error
	launchErr       error
	resolveErr      error
	resolvedTests   map[pipeline.PhaseType][]string
	// launchFailNodes narrows launchErr to dispatches naming one of these
	// hostnames; empty means unconditional, so existing fixtures are unaffected
	launchFailNodes map[string]bool
	// notifySendErr fails every condition send; sentConditions logs the rest.
	// notifyStore is the fake screentest module Send/Standing run through, via
	// the real pipelineNotifier, so this fake carries no notification-store
	// logic of its own
	notifySendErr  error
	sentConditions []NotificationCondition
	notifyStore    *fakeScreentest
	standingErr    error
	// metrics logs every increment with its labels; calls keeps only the name
	metrics   []metricCall
	recordErr error
	// recordErrForHosts narrows recordErr to records naming one of these
	// hostnames; empty means unconditional, so existing fixtures are unaffected
	recordErrForHosts map[string]bool
	// receiptErr fails only the started-receipt write, so a test can break a
	// batch after its launch dispatched
	receiptErr error
	metricErr  error
	lockErr    error
	// prints logs every printed message; printErr fails every print
	prints   []string
	printErr error
	// refuseLaunches makes every dispatch come back as a gate refusal;
	// blockedHosts marks the subset the gate rejects (a partial acceptance
	// when the rest clear the floor)
	refuseLaunches bool
	blockedHosts   map[string]bool
	// launchFloors logs each dispatch's relayed floor
	launchFloors []int
	// launchTags logs each dispatch's relayed RunTags, apart from calls:
	// per-test tags belong on this log, not on the world-mutation sequence
	launchTags [][]string
	// launchRequests expose the executor's relay without building contracts in
	// the world fake; contract construction belongs to the real launcher.
	launchRequests []LaunchRequest
	// launchCalls logs each batch launch call; unknownHosts answers a launch
	// naming one of them as a start that may have happened; shortLaunchAnswer
	// drops a call's last answer, so the answer no longer pairs with its requests
	launchCalls       []launchCall
	unknownHosts      map[string]bool
	shortLaunchAnswer bool

	// lockedByHost marks hostnames holding a screen-test lock
	lockedByHost map[string]lockHolder

	// statusesByTest maps a test name to its per-node statuses; stories is
	// the projection's current claim per datacenter node id
	statusesByTest map[string]map[string]nodeTestStatus
	stories        map[string]RecordedStory
	// thresholdOverridesByPhase configures the active approvals per phase
	thresholdOverridesByPhase map[pipeline.PhaseType]map[string]thresholdOverride
	consumed                  [][]int64
	tickTags                  []string
	// the per-capability read/write failures: each fails exactly its seam so
	// a test can pin how one broken capability lands on the tick
	thresholdOverridesErr error
	consumeErr            error
	tickTagsErr           error
	participationErr      error
	ownedQuiesceErr       error
	bcmErr                error
	evidenceErr           error
	// storiesErr fails only the receipts-thinning read, apart from
	// evidenceErr, so a test can isolate that one read's failure
	storiesErr error

	// statusReads logs evidence reads apart from calls: reads are not world
	// mutations, and the mutation-sequence assertions must not see them
	statusReads []string
	// recordedStoriesCalls counts RecordedStories invocations, for the
	// one-read-per-tick receipts pin
	recordedStoriesCalls int
	verifyErr            error
	// remediationByHostname seeds RemediationEvents' answer; remediationCalls
	// logs each read's requested hostnames
	remediationByHostname map[string]remediationEvents
	remediationCalls      [][]string
	remediationErr        error
	// the preamble's last contract call, verbatim
	contractRoles []string

	// engineQuiesced names the hostnames EngineQuiescedNodes reports as
	// drained under the pipeline's own transient marker
	engineQuiesced []string
	// engineQuiescedTo names the destination a marked node's stem carries
	engineQuiescedTo map[string]string

	fitnessCalls        []fitnessCall
	fitnessStoreMissing bool
	fitnessErr          error
}

type fitnessCall struct {
	policy  fitnessPolicyRef
	subject fitnessSubject
}

func (f *fakeCluster) FitnessStoreConfigured(workflow.Context) (bool, error) {
	return !f.fitnessStoreMissing, nil
}

// DecideFitness joins the mutation log after the moves it records, so a test
// can pin that a decision follows the move that landed
func (f *fakeCluster) DecideFitness(_ workflow.Context, policy fitnessPolicyRef, subject fitnessSubject) (string, string, error) {
	f.fitnessCalls = append(f.fitnessCalls, fitnessCall{policy: policy, subject: subject})
	f.log("decide_fitness:" + subject.Target.TargetIdentifiers[0].TargetID)
	if f.fitnessErr != nil {
		return "", "", f.fitnessErr
	}
	return fmt.Sprintf("fdr-%d", len(f.fitnessCalls)), v3.FitnessVerdictFit, nil
}

type metricCall struct {
	Name   string
	Labels map[string]string
}

type moveCall struct {
	Hostnames []string
	Role      string
	Reason    string
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		roleMembers:         map[string][]string{},
		unplaced:            map[string]bool{},
		nodeIDs:             map[string]string{},
		launchabilityByHost: map[string]Launchability{},
		groups:              map[string]string{},
		racks:               map[string]string{},
		lockedByHost:        map[string]lockHolder{},
		statusesByTest:      map[string]map[string]nodeTestStatus{},
		stories:             map[string]RecordedStory{},
		notifyStore:         &fakeScreentest{},
	}
}

func (f *fakeCluster) ReadLockHolders(_ workflow.Context, hostnames []string) (map[string]lockHolder, error) {
	if f.lockErr != nil {
		return nil, f.lockErr
	}
	locked := make(map[string]lockHolder, len(f.lockedByHost))
	for _, hostname := range hostnames {
		if holder, held := f.lockedByHost[hostname]; held {
			locked[hostname] = holder
		}
	}
	return locked, nil
}

// ReadTestStatuses answers for exactly the requested nodes, production's
// shape: a node with no seeded status reads as no recorded history, and a
// status seeded for an unrequested node never leaks into another read
func (f *fakeCluster) ReadTestStatuses(_ workflow.Context, _ pipeline.ResolvedScope, phase pipeline.PhaseType, test suite, nodes []NodeRef) (map[string]nodeTestStatus, error) {
	f.statusReads = append(f.statusReads, test.name(phase))
	if f.evidenceErr != nil {
		return nil, f.evidenceErr
	}
	statuses := make(map[string]nodeTestStatus, len(nodes))
	for _, node := range nodes {
		if status, recorded := f.statusesByTest[test.name(phase)][node.DatacenterNodeID]; recorded {
			statuses[node.DatacenterNodeID] = status
		}
	}
	return statuses, nil
}

func (f *fakeCluster) RunParticipants(_ workflow.Context, _ pipeline.ResolvedScope, _ pipeline.PhaseType, _ suite) ([]runParticipant, error) {
	if f.participationErr != nil {
		return nil, f.participationErr
	}
	return f.participation, nil
}

// seedParticipant nominates a node into the tick's participation set, the
// way a recorded run would; domain is what the platform's naming places it in
func (f *fakeCluster) seedParticipant(hostname, domain string, at time.Time) *fakeCluster {
	f.participation = append(f.participation, runParticipant{
		NodeRef:      NodeRef{Hostname: hostname, DatacenterNodeID: "d-" + hostname, Domain: domain},
		LastActiveAt: at,
	})
	return f
}

func (f *fakeCluster) RecordedStories(_ workflow.Context, _ pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]RecordedStory, error) {
	f.recordedStoriesCalls++
	if f.storiesErr != nil {
		return nil, f.storiesErr
	}
	if f.evidenceErr != nil {
		return nil, f.evidenceErr
	}
	stories := make(map[string]RecordedStory, len(datacenterNodeIDs))
	for _, id := range datacenterNodeIDs {
		if story, ok := f.stories[id]; ok {
			stories[id] = story
		}
	}
	return stories, nil
}

func (f *fakeCluster) RoutedNodes(_ workflow.Context, _ pipeline.ResolvedScope, datacenterNodeIDs []string) (map[string]bool, error) {
	if f.storiesErr != nil {
		return nil, f.storiesErr
	}
	if f.evidenceErr != nil {
		return nil, f.evidenceErr
	}
	routed := map[string]bool{}
	for _, id := range datacenterNodeIDs {
		if f.handoffs[id] == pipeline.NodeTransitionRoutedToBreakfix {
			routed[id] = true
		}
	}
	return routed, nil
}

// RemediationEvents answers from the seeded remediationByHostname map,
// logging each read's requested hostnames so a test can pin the engine's
// batching
func (f *fakeCluster) RemediationEvents(_ workflow.Context, hostnames []string) (map[string]remediationEvents, error) {
	f.remediationCalls = append(f.remediationCalls, append([]string(nil), hostnames...))
	if f.remediationErr != nil {
		return nil, f.remediationErr
	}
	events := make(map[string]remediationEvents, len(hostnames))
	for _, hostname := range hostnames {
		if event, ok := f.remediationByHostname[hostname]; ok {
			events[hostname] = event
		}
	}
	return events, nil
}

// deps wires the fake in as every capability, so a test configures one object
// mirrors complete: a capability the fake does not implement stays nil and refuses loudly
func (f *fakeCluster) deps() Deps {
	var d Deps
	dv := reflect.ValueOf(&d).Elem()
	fv := reflect.ValueOf(f)
	for i := 0; i < dv.NumField(); i++ {
		field := dv.Type().Field(i)
		if fv.Type().Implements(field.Type) {
			dv.Field(i).Set(fv)
		}
	}
	if f.clock == nil {
		f.clock = &testClock{}
	}
	d.Clock = f.clock
	return d
}

// testDetachedInstant is the read a test gets with no workflow context and no
// instant of its own
var testDetachedInstant = time.Unix(1_000_000, 0)

// testClock counts its reads. A test sets instant to pin every read; with it
// unset a read answers the workflow clock, or testDetachedInstant where the
// test hands no context
type testClock struct {
	instant time.Time
	calls   int
}

func (c *testClock) Now(ctx workflow.Context) time.Time {
	c.calls++
	switch {
	case !c.instant.IsZero():
		return c.instant
	case ctx == nil:
		return testDetachedInstant
	}
	return workflow.Now(ctx)
}

func (f *fakeCluster) UnavailableNodes(_ workflow.Context, hostnames []string) (map[string]string, error) {
	if f.bcmErr != nil {
		return nil, f.bcmErr
	}
	down := make(map[string]string)
	for _, hostname := range hostnames {
		if cause, unavailable := f.bcmDown[hostname]; unavailable {
			down[hostname] = cause
		}
	}
	return down, nil
}

func (f *fakeCluster) ActiveThresholdOverrides(_ workflow.Context, scope pipeline.ResolvedScope) (map[pipeline.PhaseType]map[string]thresholdOverride, error) {
	f.overrideReadScopes = append(f.overrideReadScopes, scope.Scope())
	if f.thresholdOverridesErr != nil {
		return nil, f.thresholdOverridesErr
	}
	return f.thresholdOverridesByPhase, nil
}

//workflowcheck:ignore test fake; ranges maps only to delete consumed entries
func (f *fakeCluster) ConsumeThresholdOverrides(_ workflow.Context, _ pipeline.ResolvedScope, overrideIDs []int64) error {
	if f.consumeErr != nil {
		// a failed consume marks nothing used, like the store: the approval
		// stays in the next tick's active snapshot
		return f.consumeErr
	}
	f.consumed = append(f.consumed, overrideIDs)
	// self-limiting like the store: a used approval leaves the next tick's
	// active snapshot
	for _, overrides := range f.thresholdOverridesByPhase {
		for group, override := range overrides {
			if slices.Contains(overrideIDs, override.ID) {
				delete(overrides, group)
			}
		}
	}
	return nil
}

func (f *fakeCluster) DynamicLaunchTags(_ workflow.Context) ([]string, error) {
	if f.tickTagsErr != nil {
		return nil, f.tickTagsErr
	}
	return f.tickTags, nil
}

func (f *fakeCluster) withRole(role string, members ...string) *fakeCluster {
	f.roleMembers[role] = append(f.roleMembers[role], members...)
	return f
}

// withUnplaced puts nodes in no reservation and records the routing that sent
// them away, the only thing that lets the placement read find them
func (f *fakeCluster) withUnplaced(hostnames ...string) *fakeCluster {
	if f.handoffs == nil {
		f.handoffs = map[string]pipeline.NodeTransitionType{}
	}
	if f.eligible.kind == eligibleNone {
		f.eligible = eligibleNodes{kind: eligibleAll}
	}
	for _, hostname := range hostnames {
		f.unplaced[hostname] = true
		f.seedParticipant(hostname, "dom1", testDetachedInstant)
		f.handoffs["d-"+hostname] = pipeline.NodeTransitionRoutedToBreakfix
	}
	return f
}

func (f *fakeCluster) EligibleNodes(_ workflow.Context) (eligibleNodes, error) {
	return f.eligible, nil
}

func (f *fakeCluster) log(entry string) {
	f.calls = append(f.calls, entry)
}

func (f *fakeCluster) NodesInRoles(_ workflow.Context, roles []string, routed []string, freshness placementFreshness) (placementRead, error) {
	f.placementFreshness = append(f.placementFreshness, freshness)
	f.placementCalls++
	byRole := make(map[string][]string, len(roles))
	for _, role := range roles {
		members := append([]string(nil), f.roleMembers[role]...)
		slices.Sort(members)
		byRole[role] = members
	}
	unplaced := map[string]bool{}
	for _, hostname := range routed {
		if f.unplaced[hostname] {
			unplaced[hostname] = true
		}
	}
	return placementRead{byRole: byRole, unplaced: unplacedNodes{nodes: unplaced}}, nil
}

func (f *fakeCluster) MoveGroups(_ workflow.Context, requests []moveRequest) []moveResult {
	call := make([]moveCall, len(requests))
	results := make([]moveResult, len(requests))
	for i, request := range requests {
		call[i] = moveCall{Hostnames: slices.Clone(request.Hostnames), Role: request.ToRole, Reason: request.Reason}
		results[i] = f.moveOne(request)
	}
	f.moveGroupCalls = append(f.moveGroupCalls, call)
	return results
}

//workflowcheck:ignore test fake; ranges a map to build a sorted role list
func (f *fakeCluster) moveOne(request moveRequest) moveResult {
	hostnames, toRole := request.Hostnames, request.ToRole
	if f.moveErr != nil {
		return moveResult{Err: f.moveErr}
	}
	for _, hostname := range hostnames {
		if err := f.moveFailures[hostname]; err != nil {
			return moveResult{Err: err}
		}
		if reason, ok := f.moveRejections[hostname]; ok {
			return moveResult{Outcome: placementOutcome{Rejected: []string{hostname}, Reasons: map[string]string{hostname: reason}}}
		}
	}
	f.log("move:" + strings.Join(hostnames, ",") + ">" + toRole)
	f.moved = append(f.moved, moveCall{
		Hostnames: append([]string(nil), hostnames...),
		Role:      toRole,
		Reason:    request.Reason,
	})
	// placement is stateful: a later discovery must find moved nodes in their
	// new role, the property multi-tick scenarios walk
	roles := make([]string, 0, len(f.roleMembers))
	for role := range f.roleMembers {
		roles = append(roles, role)
	}
	slices.Sort(roles)
	for _, role := range roles {
		members := f.roleMembers[role]
		kept := make([]string, 0, len(members))
		for _, member := range members {
			if !slices.Contains(hostnames, member) {
				kept = append(kept, member)
			}
		}
		f.roleMembers[role] = kept
	}
	for _, hostname := range hostnames {
		delete(f.unplaced, hostname)
		if f.releaseRoles[toRole] {
			// a release role clears the placement, leaving the node in none
			f.unplaced[hostname] = true
		}
	}
	if !f.releaseRoles[toRole] {
		f.roleMembers[toRole] = append(f.roleMembers[toRole], hostnames...)
	}
	return moveResult{Outcome: placementOutcome{Succeeded: append([]string(nil), hostnames...)}}
}

func (f *fakeCluster) QuiesceNodes(_ workflow.Context, hostnames []string, reason string) (placementOutcome, error) {
	f.log("quiesce:" + strings.Join(hostnames, ",") + ":" + reason)
	return placementOutcome{Succeeded: append([]string(nil), hostnames...)}, nil
}

func (f *fakeCluster) ResumeNodes(_ workflow.Context, hostnames []string) (placementOutcome, error) {
	if f.resumeErr != nil {
		return placementOutcome{}, f.resumeErr
	}
	f.log("resume:" + strings.Join(hostnames, ","))
	return placementOutcome{Succeeded: append([]string(nil), hostnames...)}, nil
}

func (f *fakeCluster) EngineQuiescedNodes(_ workflow.Context, hostnames []string) (map[string]string, error) {
	if f.ownedQuiesceErr != nil {
		return nil, f.ownedQuiesceErr
	}
	out := map[string]string{}
	for _, hostname := range hostnames {
		if !slices.Contains(f.engineQuiesced, hostname) {
			continue
		}
		out[hostname] = f.engineQuiescedTo[hostname]
	}
	return out, nil
}

func (f *fakeCluster) VerifyRoleContract(_ workflow.Context, roles []string) error {
	f.contractRoles = append([]string(nil), roles...)
	return f.verifyErr
}

func (f *fakeCluster) ClassifyNodes(_ workflow.Context, hostnames []string, unit groupingUnit) ([]NodeClassification, error) {
	f.classifyCalls++
	if f.classifyErr != nil {
		return nil, f.classifyErr
	}
	out := make([]NodeClassification, 0, len(hostnames))
	for _, hostname := range hostnames {
		// a hostname the harness never configured is a test bug, refused loud
		// rather than defaulted launchable — production strictness
		_, registered := f.nodeIDs[hostname]
		_, healthKnown := f.launchabilityByHost[hostname]
		_, groupKnown := f.groups[hostname]
		if !registered && !healthKnown && !groupKnown {
			return nil, fmt.Errorf("fake classifier asked about unconfigured host %q", hostname)
		}
		health, ok := f.launchabilityByHost[hostname]
		if !ok {
			health = Launchable
		}
		domain, ok := f.groups[hostname]
		if !ok {
			domain = hostname
		}
		ref := NodeRef{Hostname: hostname, Domain: domain, Rack: f.racks[hostname]}
		out = append(out, NodeClassification{NodeRef: ref, Group: groupOf(ref, unit), Launchability: health})
	}
	return out, nil
}

func (f *fakeCluster) LookupNodeIDs(_ workflow.Context, hostnames []string) (map[string]string, error) {
	f.lookupCalls = append(f.lookupCalls, slices.Clone(hostnames))
	if f.registryErr != nil {
		return nil, f.registryErr
	}
	out := make(map[string]string, len(hostnames))
	for _, hostname := range hostnames {
		if id, ok := f.nodeIDs[hostname]; ok {
			out[hostname] = id
		}
	}
	return out, nil
}

// launchShouldFail reports whether launchErr applies to this dispatch:
// unconditional unless launchFailNodes narrows it to a subset of hostnames
func (f *fakeCluster) launchShouldFail(nodes []NodeRef) bool {
	if len(f.launchFailNodes) == 0 {
		return true
	}
	for _, node := range nodes {
		if f.launchFailNodes[node.Hostname] {
			return true
		}
	}
	return false
}

func (f *fakeCluster) ResolveTest(_ workflow.Context, phase pipeline.PhaseType, test suite) error {
	if f.resolveErr != nil {
		return f.resolveErr
	}
	if f.resolvedTests == nil {
		f.resolvedTests = map[pipeline.PhaseType][]string{}
	}
	f.resolvedTests[phase] = append(f.resolvedTests[phase], test.name(phase))
	return nil
}

func (f *fakeCluster) launch(req LaunchRequest) (*LaunchOutcome, error) {
	if err := validateLaunchRequest(req); err != nil {
		return nil, err
	}
	f.launchRequests = append(f.launchRequests, req)
	if f.launchErr != nil && f.launchShouldFail(req.Nodes) {
		return nil, f.launchErr
	}
	hostnames := make([]string, 0, len(req.Nodes))
	for _, node := range req.Nodes {
		hostnames = append(hostnames, node.Hostname)
	}
	f.log("launch:" + strings.Join(hostnames, ",") + ":" + suite{ScriptName: req.TestScriptName, WorkflowName: req.TestWorkflowName}.name(req.Phase))
	f.launchFloors = append(f.launchFloors, req.MinLaunchable)
	f.launchTags = append(f.launchTags, append([]string(nil), req.RunTags...))
	if f.refuseLaunches {
		return &LaunchOutcome{IsRefused: true, Blocked: hostnames, Reason: "gate refused"}, nil
	}
	// the gate's partial-acceptance shape: blocked nodes leave the accepted
	// set, and the launch proceeds only at or above the plan's floor
	accepted := make([]string, 0, len(hostnames))
	blocked := make([]string, 0)
	for _, hostname := range hostnames {
		if f.blockedHosts[hostname] {
			blocked = append(blocked, hostname)
			continue
		}
		accepted = append(accepted, hostname)
	}
	if len(accepted) < req.MinLaunchable {
		return &LaunchOutcome{IsRefused: true, Blocked: blocked, Reason: "gate refused"}, nil
	}
	return &LaunchOutcome{WorkflowID: fmt.Sprintf("orchestration-%d", len(f.calls)), Launched: accepted}, nil
}

type launchCall struct {
	requests       []LaunchRequest
	staggerSeconds int
}

// LaunchAll answers each request through launch's knobs
func (f *fakeCluster) LaunchAll(_ workflow.Context, _ pipeline.ResolvedScope, reqs []LaunchRequest, staggerSeconds int) []LaunchAnswer {
	f.launchCalls = append(f.launchCalls, launchCall{requests: reqs, staggerSeconds: staggerSeconds})
	answers := make([]LaunchAnswer, len(reqs))
	for i, req := range reqs {
		if slices.ContainsFunc(req.Nodes, func(node NodeRef) bool { return f.unknownHosts[node.Hostname] }) {
			answers[i].Outcome = LaunchOutcome{Unknown: true, Launched: hostnamesOf(req.Nodes), Reason: "start timed out"}
			continue
		}
		outcome, err := f.launch(req)
		answers[i].Err = err
		if outcome != nil {
			answers[i].Outcome = *outcome
		}
	}
	if f.shortLaunchAnswer {
		answers = answers[:len(answers)-1]
	}
	return answers
}

func (f *fakeCluster) RegisterPipeline(_ workflow.Context, args pipeline.RegisterPipelineArgs) error {
	f.log("register_pipeline")
	if f.registerErr != nil {
		return f.registerErr
	}
	f.registered = append(f.registered, args)
	return nil
}

func (f *fakeCluster) GetOrCreatePipelineRun(_ workflow.Context, scope pipeline.ResolvedScope) (int64, error) {
	f.log("get_or_create_pipeline_run")
	f.runScopes = append(f.runScopes, scope.Scope())
	f.runTags = append(f.runTags, scope.RunSelectionTag())
	return 7, nil
}

func (f *fakeCluster) ResetPhaseTest(_ workflow.Context, scope pipeline.ResolvedScope, req ResetPhaseTestRequest) error {
	f.log("reset:" + strings.Join(hostnamesOf(req.Nodes), ",") + ":" + req.Test.name(req.Phase))
	f.resetCalls = append(f.resetCalls, req)
	f.resetScopes = append(f.resetScopes, scope.Scope())
	return f.resetErr
}

type retestMarkRead struct {
	Phase   pipeline.PhaseType
	NodeIDs []string
}

func (f *fakeCluster) RetestMarks(_ workflow.Context, _ pipeline.ResolvedScope, phase pipeline.PhaseType, datacenterNodeIDs []string) (map[string]retestMarks, error) {
	f.retestMarkReads = append(f.retestMarkReads, retestMarkRead{Phase: phase, NodeIDs: slices.Clone(datacenterNodeIDs)})
	if f.retestMarksErr != nil {
		return nil, f.retestMarksErr
	}
	marks := make(map[string]retestMarks, len(datacenterNodeIDs))
	for _, id := range datacenterNodeIDs {
		if at, ok := f.retestMarks[id]; ok {
			marks[id] = retestMarks{ResetAt: at, RoutedAt: f.routedMarks[id]}
		}
	}
	return marks, nil
}

// launched lists every hostname the fake accepted a dispatch for
func (f *fakeCluster) launched() []string {
	out := make([]string, 0)
	for _, call := range f.calls {
		if !strings.HasPrefix(call, "launch:") {
			continue
		}
		out = append(out, strings.Split(strings.Split(call, ":")[1], ",")...)
	}
	return out
}

// recordShouldFail reports whether recordErr applies to this write:
// unconditional unless recordErrForHosts narrows it to a subset of hostnames
func (f *fakeCluster) recordShouldFail(records []PlannedAction) bool {
	if len(f.recordErrForHosts) == 0 {
		return true
	}
	for _, record := range records {
		for _, node := range record.Nodes {
			if f.recordErrForHosts[node.Hostname] {
				return true
			}
		}
	}
	return false
}

// recordFailure is the error a write of these records meets, nil when it lands
func (f *fakeCluster) recordFailure(records []PlannedAction) error {
	if f.recordErr != nil && f.recordShouldFail(records) {
		return f.recordErr
	}
	if f.receiptErr != nil {
		for _, record := range records {
			if record.TransitionType == pipeline.NodeTransitionPhaseStarted {
				return f.receiptErr
			}
		}
	}
	return nil
}

func (f *fakeCluster) RecordTransitions(_ workflow.Context, _ int64, records []PlannedAction) error {
	if err := f.recordFailure(records); err != nil {
		return err
	}
	f.land(records)
	return nil
}

// RecordTransitionsEach lands every record that would not fail on its own in
// one write, the way the real recorder keeps writing past a failed record
func (f *fakeCluster) RecordTransitionsEach(_ workflow.Context, _ int64, records []PlannedAction) []error {
	errs := make([]error, len(records))
	var landing []PlannedAction
	for i, record := range records {
		if errs[i] = f.recordFailure([]PlannedAction{record}); errs[i] == nil {
			landing = append(landing, record)
		}
	}
	if len(landing) > 0 {
		f.land(landing)
	}
	return errs
}

func (f *fakeCluster) land(records []PlannedAction) {
	f.log(fmt.Sprintf("record:%d", len(records)))
	f.recorded = append(f.recorded, records...)
	// the projection is stateful like the store's: recorded rows become the
	// current stories the next tick's delta rule reads, and a pass row joins
	// the node's verdict set. Hand-rolled on purpose, never through
	// production storyOf — a projection derived by the code under test could
	// self-certify a storyOf bug
	for _, record := range records {
		for _, node := range record.Nodes {
			switch record.TransitionType {
			case pipeline.NodeTransitionRoutedToBreakfix, pipeline.NodeTransitionRoutedToUnhealthy,
				pipeline.NodeTransitionMovedToHealthy, pipeline.NodeTransitionMovedToNextPhaseReservation:
				if f.handoffs == nil {
					f.handoffs = map[string]pipeline.NodeTransitionType{}
				}
				f.handoffs[node.DatacenterNodeID] = record.TransitionType
			}
			passed := f.stories[node.DatacenterNodeID].PassedPhases
			if passed == nil {
				passed = map[pipeline.PhaseType]bool{}
			}
			if record.TransitionType == pipeline.NodeTransitionPhasePassed {
				passed[record.Phase] = true
			}
			f.stories[node.DatacenterNodeID] = RecordedStory{
				Transition:   record.TransitionType,
				Phase:        record.Phase,
				Status:       record.PhaseStatus,
				ReasonCode:   record.ReasonCode,
				Reason:       record.Reason,
				PassedPhases: passed,
			}
		}
	}
}

// Send and Standing carry no store logic of their own: both run through the
// real pipelineNotifier over notifyStore, so the fake's sends and reads run
// the same notifier code production does
func (f *fakeCluster) Send(ctx workflow.Context, scope pipeline.ResolvedScope, pipelineRunID int64, conditions []NotificationCondition) error {
	f.log(fmt.Sprintf("notify:%d", len(conditions)))
	f.notifyStore.notifyErr = f.notifySendErr
	if err := newPipelineNotifier(f.notifyStore, pipelineBindings{}).Send(ctx, scope, pipelineRunID, conditions); err != nil {
		return err
	}
	f.sentConditions = append(f.sentConditions, conditions...)
	return nil
}

func (f *fakeCluster) Standing(ctx workflow.Context, scope pipeline.ResolvedScope) ([]NotificationCondition, error) {
	if f.standingErr != nil {
		return nil, f.standingErr
	}
	return newPipelineNotifier(f.notifyStore, pipelineBindings{}).Standing(ctx, scope)
}

// seedStanding stands a raised condition up the way a past tick's flush
// would have, through the same store Send and Standing read
func (f *fakeCluster) seedStanding(condition NotificationCondition) *fakeCluster {
	f.notifyStore.raisedNotifications = append(f.notifyStore.raisedNotifications, pipeline.RaisedPipelineNotification{
		NotificationKey: condition.key(),
		Phase:           string(condition.Phase),
		Hostnames:       condition.Hostnames,
	})
	return f
}

func (f *fakeCluster) Increment(_ workflow.Context, name string, labels map[string]string) error {
	if f.metricErr != nil {
		return f.metricErr
	}
	f.log("metric:" + name)
	f.metrics = append(f.metrics, metricCall{Name: name, Labels: labels})
	return nil
}

// Print logs each message apart from calls: a print is an observation, never
// a world mutation the call-order pins would have to account for
func (f *fakeCluster) Print(_ workflow.Context, message string) error {
	if f.printErr != nil {
		return f.printErr
	}
	f.prints = append(f.prints, message)
	return nil
}

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	temporal_enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ReleaseNodeWorkflowName is the registered Temporal workflow type for one
// node's release.
const ReleaseNodeWorkflowName = "screentest_release_node"

// releaseWorkflowIDPrefix plus the instance ID is the release's workflow ID.
// While a release for an instance is running, Temporal refuses a second start
// with the same ID.
const releaseWorkflowIDPrefix = "screentest-release-"

// Release outcomes. The outcome says what screening concluded about the node,
// and it decides whether the machine is handed to break-fix.
const (
	ReleaseOutcomePassed = pipeline.ReleaseOutcomePassed
	ReleaseOutcomeFailed = pipeline.ReleaseOutcomeFailed
)

// ErrReleaseOpen is the answer to a release start when a release for the same
// instance is still running. The request is already being honored.
var ErrReleaseOpen = pipeline.ErrReleaseOpen

// What the release found when it went to delete the instance.
const (
	releaseInstanceDeleted            = "deleted"
	releaseInstanceAlreadyTerminating = "already_terminating"
	releaseInstanceAlreadyAbsent      = "already_absent"
)

// ReleaseNodeWorkflowArgs releases one screened node from the break-fix VPC.
type ReleaseNodeWorkflowArgs struct {
	DataHall   string `json:"data_hall"`
	InstanceID string `json:"instance_id"`
	// MachineID is optional while the instance still exists, because the
	// instance names its machine. A failed release that runs again after the
	// instance is gone needs it to raise the repair request.
	MachineID string `json:"machine_id,omitempty"`
	// Outcome is ReleaseOutcomePassed or ReleaseOutcomeFailed.
	Outcome string `json:"outcome"`
}

func (a ReleaseNodeWorkflowArgs) validate() error {
	if a.DataHall == "" {
		return fmt.Errorf("data_hall is required")
	}
	if a.InstanceID == "" {
		return fmt.Errorf("instance_id is required")
	}
	if a.Outcome != ReleaseOutcomePassed && a.Outcome != ReleaseOutcomeFailed {
		return fmt.Errorf("outcome must be %q or %q, got %q", ReleaseOutcomePassed, ReleaseOutcomeFailed, a.Outcome)
	}
	return nil
}

// ReleaseNodeWorkflowResult reports what one release did.
type ReleaseNodeWorkflowResult struct {
	InstanceID string `json:"instance_id"`
	MachineID  string `json:"machine_id,omitempty"`
	DataHall   string `json:"data_hall"`
	Outcome    string `json:"outcome"`
	// InstanceState is "deleted", "already_terminating" or "already_absent".
	InstanceState string `json:"instance_state"`
	// RepairRequested is true when the request-repair override was raised.
	RepairRequested bool `json:"repair_requested"`
}

// ReleaseNodeWorkflow takes one screened node out of the break-fix VPC. It
// deletes the screening instance. When the outcome is failed it then raises
// the request-repair health override, so break-fix takes the machine.
//
// Every step is safe to run again. A caller may start a new release for the
// same instance until it sees the instance gone, so each run repeats every
// step and accepts work an earlier run already did.
func (m *Module) ReleaseNodeWorkflow(ctx workflow.Context, args ReleaseNodeWorkflowArgs) (*ReleaseNodeWorkflowResult, error) {
	if err := args.validate(); err != nil {
		return nil, err
	}
	if m.nicoProvider == nil {
		return nil, fmt.Errorf("releasing nodes requires the nico module, which is not loaded in this deployment")
	}

	lookup, err := m.nicoProvider.GetInstance(ctx, nico.GetInstanceArgs{InstanceID: args.InstanceID, DataHall: args.DataHall})
	if err != nil {
		return nil, err
	}

	result := &ReleaseNodeWorkflowResult{
		InstanceID: args.InstanceID,
		MachineID:  args.MachineID,
		DataHall:   args.DataHall,
		Outcome:    args.Outcome,
	}
	// The nico module answers a missing instance with Success false and no
	// error. An earlier run of this release deleted it.
	if !lookup.Success || lookup.Instance == nil {
		result.InstanceState = releaseInstanceAlreadyAbsent
		if args.Outcome == ReleaseOutcomeFailed {
			if err = m.checkMachineOfGoneInstance(ctx, args); err != nil {
				return nil, err
			}
		}
	} else {
		result.MachineID, result.InstanceState, err = m.deleteScreeningInstance(ctx, lookup.Instance, args)
		if err != nil {
			return nil, err
		}
	}

	if args.Outcome != ReleaseOutcomeFailed {
		return result, nil
	}
	override, err := m.nicoProvider.HealthOverrideAdd(ctx, nico.HealthOverrideAddArgs{
		MachineID: result.MachineID,
		Template:  nico.HealthOverrideTemplateRequestRepair,
		DataHall:  args.DataHall,
	})
	if err == nil && !override.Success {
		err = errors.New(override.Error)
	}
	if err != nil {
		// The instance is gone by now. The error names the machine so the
		// caller can run the release again.
		return nil, fmt.Errorf("instance %q is released but the repair request on machine %q failed; run the release again with this machine in machine_ids: %w",
			args.InstanceID, result.MachineID, err)
	}
	result.RepairRequested = true
	return result, nil
}

// checkMachineOfGoneInstance guards the repair request when the instance is
// gone. Nothing ties the given machine to the instance any more, so a machine
// that now runs another instance is refused.
func (m *Module) checkMachineOfGoneInstance(ctx workflow.Context, args ReleaseNodeWorkflowArgs) error {
	if args.MachineID == "" {
		return fmt.Errorf("instance %q is gone and no machine_id was given, so the repair request cannot be raised; pass machine_id", args.InstanceID)
	}
	lookup, err := m.nicoProvider.GetMachine(ctx, nico.GetMachineArgs{MachineID: args.MachineID, DataHall: args.DataHall})
	if err != nil {
		return err
	}
	if other := lookup.Machine.InstanceID; other != "" && other != args.InstanceID {
		return fmt.Errorf("instance %q is gone and machine %q now runs instance %q; the repair request is not raised", args.InstanceID, args.MachineID, other)
	}
	return nil
}

// deleteScreeningInstance deletes an instance that still exists. It returns
// the instance's machine ID and what it found. An instance NICo is already
// deleting is left alone, because an earlier run asked for that delete.
func (m *Module) deleteScreeningInstance(ctx workflow.Context, instance *nico.Instance, args ReleaseNodeWorkflowArgs) (string, string, error) {
	machineID, err := checkReleasableInstance(instance, args)
	if err != nil {
		return "", "", err
	}
	if instance.Status == nico.InstanceStatusTerminating {
		return machineID, releaseInstanceAlreadyTerminating, nil
	}
	released, err := m.nicoProvider.ReleaseRepairInstance(ctx, nico.ReleaseRepairInstanceArgs{InstanceID: args.InstanceID, DataHall: args.DataHall})
	if err != nil {
		return "", "", err
	}
	if !released.Success {
		return "", "", fmt.Errorf("delete screening instance %q: %s", args.InstanceID, released.Error)
	}
	return machineID, releaseInstanceDeleted, nil
}

// checkReleasableInstance checks that the instance is one screening may
// delete and returns its machine ID. Screening shares its VPC with break-fix,
// so an instance with no screening claim label is refused. A machine ID in the
// args must match the instance, so a wrong pairing never deletes an instance
// and then marks a different machine for repair.
func checkReleasableInstance(instance *nico.Instance, args ReleaseNodeWorkflowArgs) (string, error) {
	if strings.TrimSpace(instance.Labels[ClaimLabelScreeningClaimID]) == "" {
		return "", fmt.Errorf("instance %q has no %s label; it was not created by a screening claim and is not released",
			args.InstanceID, ClaimLabelScreeningClaimID)
	}
	machineID := instance.MachineID
	if machineID == "" {
		return "", fmt.Errorf("instance %q names no machine", args.InstanceID)
	}
	if args.MachineID != "" && args.MachineID != machineID {
		return "", fmt.Errorf("instance %q is on machine %q, not on the given machine %q", args.InstanceID, machineID, args.MachineID)
	}
	return machineID, nil
}

// ReleaseNodeOutcome is one instance's row in the bulk release result.
type ReleaseNodeOutcome struct {
	InstanceID string `json:"instance_id"`
	MachineID  string `json:"machine_id,omitempty"`
	WorkflowID string `json:"workflow_id,omitempty"`
	RunID      string `json:"run_id,omitempty"`
	// Status is "released" or "failed".
	Status          string `json:"status"`
	InstanceState   string `json:"instance_state,omitempty"`
	RepairRequested bool   `json:"repair_requested"`
	Error           string `json:"error,omitempty"`
}

func (o *ReleaseNodeOutcome) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"instance_id":      scriptrt.MakeStarValue("NICo instance ID that was released", o.InstanceID),
		"machine_id":       scriptrt.MakeStarValue("NICo machine ID the instance was on", o.MachineID),
		"workflow_id":      scriptrt.MakeStarValue("Release workflow ID (one fixed ID per instance)", o.WorkflowID),
		"run_id":           scriptrt.MakeStarValue("Release workflow run ID", o.RunID),
		"status":           scriptrt.MakeStarValue("released or failed", o.Status),
		"instance_state":   scriptrt.MakeStarValue("deleted, already_terminating, or already_absent", o.InstanceState),
		"repair_requested": scriptrt.MakeStarValue("Whether the request-repair health override was raised", o.RepairRequested),
		"error":            scriptrt.MakeStarValue("Failure reason when status is failed", o.Error),
	}
}

// ReleaseNodesResult is the bulk release result, with one row per instance.
// One instance's failure does not stop the others.
type ReleaseNodesResult struct {
	Nodes     []*ReleaseNodeOutcome `json:"nodes"`
	Succeeded int                   `json:"succeeded"`
	Failed    int                   `json:"failed"`
}

func (r *ReleaseNodesResult) Attrs() scriptrt.StarDict {
	nodes := make([]interface{}, len(r.Nodes))
	for i := range r.Nodes {
		nodes[i] = r.Nodes[i]
	}
	return scriptrt.StarDict{
		"nodes":     scriptrt.MakeStarValue("Per-instance release outcomes, in input order", nodes),
		"succeeded": scriptrt.MakeStarValue("Instances released", r.Succeeded),
		"failed":    scriptrt.MakeStarValue("Instances whose release failed", r.Failed),
	}
}

// startReleaseChild starts one release workflow as a child and waits only
// until Temporal accepts the start. The workflow ID is fixed per instance, so
// a start while a release for the instance is running fails with
// ErrReleaseOpen.
func (m *Module) startReleaseChild(ctx workflow.Context, args ReleaseNodeWorkflowArgs) (workflow.ChildWorkflowFuture, workflow.Execution, error) {
	// A release that started must finish even when its caller is cancelled,
	// or the instance is deleted with no repair request. The disconnected
	// context keeps a caller's cancellation away from the child.
	startCtx, _ := workflow.NewDisconnectedContext(ctx)
	future, err := m.tenantWorkflowExecutor.ExecuteChild(startCtx, workflowexec.TenantChildRequest{
		ID: workflowexec.LogicalID(releaseWorkflowIDPrefix + args.InstanceID),
		Options: workflow.ChildWorkflowOptions{
			TaskQueue:         m.Worker.TaskQueue(),
			ParentClosePolicy: temporal_enums.PARENT_CLOSE_POLICY_ABANDON,
		},
	}, ReleaseNodeWorkflowName, args)
	if err != nil {
		return nil, workflow.Execution{}, err
	}
	var execution workflow.Execution
	if err := future.GetChildWorkflowExecution().Get(startCtx, &execution); err != nil {
		if temporal.IsWorkflowExecutionAlreadyStartedError(err) {
			return nil, workflow.Execution{}, fmt.Errorf("release of instance %q: %w", args.InstanceID, ErrReleaseOpen)
		}
		return nil, workflow.Execution{}, err
	}
	return future, execution, nil
}

// StartNodeRelease starts the release workflow for one instance and returns
// once it has started. It does not wait for the release to finish. It returns
// ErrReleaseOpen when a release for the instance is already
// running. Once that release has closed, a new start is accepted.
func (m *Module) StartNodeRelease(ctx workflow.Context, args ReleaseNodeWorkflowArgs) error {
	if err := args.validate(); err != nil {
		return err
	}
	if m.nicoProvider == nil {
		return fmt.Errorf("releasing nodes requires the nico module, which is not loaded in this deployment")
	}
	_, _, err := m.startReleaseChild(ctx, args)
	return err
}

type releaseChildFuture struct {
	outcome *ReleaseNodeOutcome
	future  workflow.ChildWorkflowFuture
}

// releaseNodes starts one ReleaseNodeWorkflow child per instance ID and waits
// for all of them. It runs a bounded number at once.
func (m *Module) releaseNodes(ctx workflow.Context, instanceIDs []string, dataHall, outcome string, machineIDs map[string]string) (*ReleaseNodesResult, error) {
	if m.nicoProvider == nil {
		return nil, fmt.Errorf("release_nodes requires the nico module, which is not loaded in this deployment")
	}
	if len(instanceIDs) == 0 {
		return nil, fmt.Errorf("instance_ids must not be empty")
	}
	if len(slices.Compact(slices.Sorted(slices.Values(instanceIDs)))) != len(instanceIDs) {
		return nil, fmt.Errorf("instance_ids must not contain duplicates")
	}
	for _, instanceID := range slices.Sorted(maps.Keys(machineIDs)) {
		if !slices.Contains(instanceIDs, instanceID) {
			return nil, fmt.Errorf("machine_ids names instance %q, which is not in instance_ids", instanceID)
		}
	}
	for _, instanceID := range instanceIDs {
		if err := (ReleaseNodeWorkflowArgs{DataHall: dataHall, InstanceID: instanceID, Outcome: outcome}).validate(); err != nil {
			return nil, err
		}
	}

	result := &ReleaseNodesResult{Nodes: make([]*ReleaseNodeOutcome, 0, len(instanceIDs))}
	maxParallel := resolveFanOutConcurrency(0, len(instanceIDs))
	inFlight := make([]releaseChildFuture, 0, maxParallel)

	drainOne := func() {
		cf := inFlight[0]
		inFlight = inFlight[1:]
		var childResult ReleaseNodeWorkflowResult
		if err := cf.future.Get(ctx, &childResult); err != nil {
			cf.outcome.Status = "failed"
			cf.outcome.Error = err.Error()
			return
		}
		cf.outcome.Status = "released"
		cf.outcome.MachineID = childResult.MachineID
		cf.outcome.InstanceState = childResult.InstanceState
		cf.outcome.RepairRequested = childResult.RepairRequested
	}

	for _, instanceID := range instanceIDs {
		nodeOutcome := &ReleaseNodeOutcome{InstanceID: instanceID}
		result.Nodes = append(result.Nodes, nodeOutcome)

		future, execution, err := m.startReleaseChild(ctx, ReleaseNodeWorkflowArgs{
			DataHall: dataHall, InstanceID: instanceID, MachineID: machineIDs[instanceID], Outcome: outcome,
		})
		if err != nil {
			nodeOutcome.Status = "failed"
			nodeOutcome.Error = err.Error()
			continue
		}
		nodeOutcome.WorkflowID = execution.ID
		nodeOutcome.RunID = execution.RunID
		inFlight = append(inFlight, releaseChildFuture{outcome: nodeOutcome, future: future})
		if len(inFlight) >= maxParallel {
			drainOne()
		}
	}
	for len(inFlight) > 0 {
		drainOne()
	}

	for _, nodeOutcome := range result.Nodes {
		if nodeOutcome.Status == "failed" {
			result.Failed++
		} else {
			result.Succeeded++
		}
	}
	return result, nil
}

// addReleaseBindings adds the screentest.release_nodes binding and its
// outcome constants.
func (m *Module) addReleaseBindings(dict scriptrt.StarDict) {
	dict["RELEASE_OUTCOME_PASSED"] = scriptrt.MakeStarValue("release_nodes outcome: the node passed screening; delete its instance only", ReleaseOutcomePassed)
	dict["RELEASE_OUTCOME_FAILED"] = scriptrt.MakeStarValue("release_nodes outcome: the node failed screening; delete its instance and request repair", ReleaseOutcomeFailed)
	dict["release_nodes"] = scriptrt.MakeStarFn(
		"Release screened NICo instances from the break-fix VPC: one screentest_release_node workflow "+
			"per instance ID. Each workflow deletes the screening instance. With outcome "+
			"screentest.RELEASE_OUTCOME_FAILED it then raises the request-repair health override on the "+
			"machine, so break-fix takes it. Only instances with the screening claim label are released. "+
			"Every step is safe to repeat, and an instance that is already gone counts as deleted. "+
			"To raise the repair request after the instance is gone, pass its machine in machine_ids. "+
			"Workflow IDs are fixed per instance (screentest-release-<instance_id>), so a second call for "+
			"an instance whose release is still running does not start another release and reports that "+
			"instance as failed. One instance's failure does not stop the others. "+
			"Example: r = screentest.release_nodes([n.instance_id], \"example-hall\", screentest.RELEASE_OUTCOME_FAILED)",
		[]scriptrt.Param{
			{Name: "instance_ids", Doc: "NICo instance IDs to release, as screentest.list_claimed_nodes reports them; an instance may appear only once."},
			{Name: "data_hall", Doc: "Data hall the instances are in."},
			{Name: "outcome", Doc: "screentest.RELEASE_OUTCOME_PASSED or screentest.RELEASE_OUTCOME_FAILED."},
			{Name: "machine_ids", Doc: "Optional NICo machine ID per instance ID. A failed release needs it once the instance is gone.", Optional: true, Default: map[string]string{}},
		},
		[]scriptrt.Return{{Name: "result", Doc: "ReleaseNodesResult with per-instance outcomes and counts."}},
		m.releaseNodes,
	)
}

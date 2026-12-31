// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	temporal_enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ClaimNodeWorkflowName is the registered Temporal workflow type for one
// machine's claim.
const ClaimNodeWorkflowName = "screentest_claim_node"

// ClaimNodesWorkflowName is the registered Temporal workflow type for a batch
// of claims. It takes a list of machine IDs and starts one
// ClaimNodeWorkflowName child per machine.
const ClaimNodesWorkflowName = "screentest_claim_nodes"

// claimBatchWorkflowIDPrefix plus a random ID is the batch workflow's ID. Each
// call starts its own batch. The per-machine child IDs are what stop two
// batches from claiming one machine at the same time.
const claimBatchWorkflowIDPrefix = "screentest-claim-batch-"

// claimWorkflowIDPrefix plus the machine ID is the claim's workflow ID. While
// a claim for a machine is running, Temporal refuses a second start with the
// same ID, and the batch workflow reports that machine as failed.
const claimWorkflowIDPrefix = "screentest-claim-"

// claimInstanceNamePrefix names claim instances apart from break-fix repair
// instances ("maestro-repair-") in NICo.
const claimInstanceNamePrefix = "nro-screening-"

const (
	claimInstanceReadyPollInterval = 30 * time.Second
	// claimInstanceReadyInactivityTimeout bounds how long the claim waits with
	// no observable instance progress. Provisioning installs an OS image, so
	// the bound is on stalling, not total duration, mirroring the
	// tenant-operations VPC wait in the nico module.
	claimInstanceReadyInactivityTimeout = 30 * time.Minute
)

// claimInstanceIPFamilies is the address family NICo picks a prefix for when
// it attaches the claim instance to the VPC.
var claimInstanceIPFamilies = []nico.IPFamily{nico.IPFamilyIPv4}

// ClaimNodeWorkflowArgs claims one NICo machine for screening: an instance in
// the given VPC that boots the screening OS, labeled so the claimed-node
// listing picks it up. The workflow finds the machine's data hall, and NICo
// picks the network inside the VPC.
type ClaimNodeWorkflowArgs struct {
	MachineID string `json:"machine_id"`
	VPCID     string `json:"vpc_id"`
}

func (a ClaimNodeWorkflowArgs) validate() error {
	if a.MachineID == "" {
		return fmt.Errorf("machine_id is required")
	}
	if a.VPCID == "" {
		return fmt.Errorf("vpc_id is required")
	}
	return nil
}

// ClaimNodeWorkflowResult reports the claimed instance. Hostname is absent on
// purpose: the pipeline resolves hostnames from the node registry.
type ClaimNodeWorkflowResult struct {
	MachineID  string `json:"machine_id"`
	InstanceID string `json:"instance_id"`
	// ClaimID is the screening claim label read back from the instance.
	ClaimID   string `json:"claim_id"`
	OverlayIP string `json:"overlay_ip,omitempty"`
	Status    string `json:"status"`
	DataHall  string `json:"data_hall"`
}

// ClaimNodeWorkflow provisions one machine for screening. Steps: find the
// data hall whose NICo has the machine, refuse a machine that has a health
// alert, read the VPC in that hall (its TenantID is the NICo tenant, which lives in no config), resolve the
// current screening OS, create the labeled instance, and wait for it to reach
// Ready. On a failed wait the instance is left in place for the operator; the
// release contract is not wired yet, so nothing can safely hand the claim back.
func (m *Module) ClaimNodeWorkflow(ctx workflow.Context, args ClaimNodeWorkflowArgs) (*ClaimNodeWorkflowResult, error) {
	if err := args.validate(); err != nil {
		return nil, err
	}
	if m.nicoProvider == nil {
		return nil, fmt.Errorf("claiming nodes requires the nico module, which is not loaded in this deployment")
	}

	// Each data hall runs its own NICo, so every later call must go to the
	// hall that has the machine.
	found, err := m.nicoProvider.FindMachine(ctx, args.MachineID)
	if err != nil {
		return nil, err
	}
	if !found.Success || found.Machine == nil {
		return nil, fmt.Errorf("find machine %q: %s", args.MachineID, found.Error)
	}
	dataHall := found.Cluster
	if dataHall == "" {
		return nil, fmt.Errorf("find machine %q: the reply names no data hall", args.MachineID)
	}

	if err = refuseUnhealthyMachine(found.Machine); err != nil {
		return nil, err
	}

	vpcResult, err := m.nicoProvider.GetVPC(ctx, nico.GetVPCArgs{VPCID: args.VPCID, DataHall: dataHall})
	if err != nil {
		return nil, err
	}
	if !vpcResult.Success || vpcResult.VPC == nil {
		return nil, fmt.Errorf("get VPC %q in data hall %q: %s", args.VPCID, dataHall, vpcResult.Error)
	}
	if vpcResult.VPC.TenantID == "" {
		return nil, fmt.Errorf("VPC %q carries no tenant ID; cannot target the create", vpcResult.VPC.ID)
	}

	operatingSystem, err := m.nicoProvider.ResolveScreeningOperatingSystem(ctx, dataHall)
	if err != nil {
		return nil, err
	}

	newClaimID, err := mintClaimID(ctx)
	if err != nil {
		return nil, err
	}
	createResult, err := m.nicoProvider.CreateRepairInstance(ctx, nico.CreateRepairInstanceArgs{
		MachineID:         args.MachineID,
		TenantID:          vpcResult.VPC.TenantID,
		VPCID:             vpcResult.VPC.ID,
		Name:              claimInstanceNamePrefix + args.MachineID,
		OperatingSystemID: operatingSystem.ID,
		IPFamilies:        claimInstanceIPFamilies,
		Labels:            map[string]string{ClaimLabelScreeningClaimID: newClaimID},
		DataHall:          dataHall,
	})
	if err != nil {
		return nil, err
	}
	if !createResult.Success || createResult.Instance == nil {
		return nil, fmt.Errorf("create screening instance on machine %q: %s", args.MachineID, createResult.Error)
	}

	// The create reuses an instance an earlier run made for this machine, so
	// the claim ID is read from the instance, not taken from this run.
	claimID := createResult.Instance.Labels[ClaimLabelScreeningClaimID]
	if claimID == "" {
		return nil, fmt.Errorf("instance %q on machine %q has no %s label; it was not created by a screening claim",
			createResult.Instance.ID, args.MachineID, ClaimLabelScreeningClaimID)
	}

	instance, err := m.waitForClaimInstanceReady(ctx, dataHall, createResult.Instance)
	if err != nil {
		return nil, err
	}

	result := &ClaimNodeWorkflowResult{
		MachineID:  args.MachineID,
		InstanceID: instance.ID,
		ClaimID:    claimID,
		Status:     instance.Status,
		DataHall:   dataHall,
	}
	if overlayIP := instanceOverlayIP(instance); overlayIP.IsValid() {
		result.OverlayIP = overlayIP.String()
	}
	return result, nil
}

// waitForClaimInstanceReady polls the instance until Ready, failing on the
// terminal Error status or when no observable progress happens for the
// inactivity timeout. Progress is a status change, the same rule the nico
// module's VPC readiness wait uses. The timeout covers both the sleep and the
// status read, so a slow read cannot push the stall report past the deadline.
func (m *Module) waitForClaimInstanceReady(ctx workflow.Context, dataHall string, instance *nico.Instance) (*nico.Instance, error) {
	current := instance
	deadline := workflow.Now(ctx).Add(claimInstanceReadyInactivityTimeout)
	for {
		if current == nil || current.ID == "" {
			return nil, fmt.Errorf("instance lookup returned an empty instance")
		}
		switch current.Status {
		case nico.InstanceStatusReady:
			return current, nil
		case nico.InstanceStatusError:
			return nil, fmt.Errorf("instance %q entered status Error while provisioning; it is left in place for the operator", current.ID)
		}
		stalled := fmt.Errorf("instance %q made no observable progress for %s (last status %q); it is left in place for the operator",
			current.ID, claimInstanceReadyInactivityTimeout, current.Status)
		remaining := deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			return nil, stalled
		}
		if err := workflow.Sleep(ctx, min(claimInstanceReadyPollInterval, remaining)); err != nil {
			return nil, fmt.Errorf("wait to poll instance %q: %w", current.ID, err)
		}
		remaining = deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			return nil, stalled
		}
		lookup, expired, err := m.getClaimInstanceWithin(ctx, dataHall, current.ID, remaining)
		if expired {
			return nil, stalled
		}
		if err != nil {
			return nil, err
		}
		if !lookup.Success || lookup.Instance == nil {
			return nil, fmt.Errorf("get instance %q: %s", current.ID, lookup.Error)
		}
		if lookup.Instance.Status != current.Status {
			deadline = workflow.Now(ctx).Add(claimInstanceReadyInactivityTimeout)
		}
		current = lookup.Instance
	}
}

// getClaimInstanceWithin reads the instance, but gives up when the read takes
// longer than the limit. It reports expired=true in that case and cancels the
// pending read.
func (m *Module) getClaimInstanceWithin(ctx workflow.Context, dataHall, instanceID string, limit time.Duration) (*nico.GetInstanceResult, bool, error) {
	readCtx, cancel := workflow.WithCancel(ctx)
	defer cancel()

	var lookup *nico.GetInstanceResult
	var readErr error
	read, settleRead := workflow.NewFuture(ctx)
	workflow.Go(readCtx, func(goCtx workflow.Context) {
		result, err := m.nicoProvider.GetInstance(goCtx, nico.GetInstanceArgs{InstanceID: instanceID, DataHall: dataHall})
		lookup, readErr = result, err
		settleRead.Set(nil, nil)
	})

	// The timer future also becomes ready when the workflow is canceled. Only
	// a timer that fired with no error means the read ran out of time.
	expired := false
	var timerErr error
	selector := workflow.NewSelector(ctx)
	selector.AddFuture(read, func(workflow.Future) {})
	selector.AddFuture(workflow.NewTimer(readCtx, limit), func(f workflow.Future) {
		timerErr = f.Get(ctx, nil)
		expired = timerErr == nil
	})
	selector.Select(ctx)
	if timerErr != nil {
		return nil, false, fmt.Errorf("wait for the status read of instance %q: %w", instanceID, timerErr)
	}
	if expired {
		return nil, true, nil
	}
	return lookup, false, readErr
}

// ClaimNodeOutcome is one machine's row in the bulk claim result.
type ClaimNodeOutcome struct {
	MachineID  string `json:"machine_id"`
	WorkflowID string `json:"workflow_id,omitempty"`
	RunID      string `json:"run_id,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	ClaimID    string `json:"claim_id,omitempty"`
	OverlayIP  string `json:"overlay_ip,omitempty"`
	// DataHall is the hall the machine was found in.
	DataHall string `json:"data_hall,omitempty"`
	// Status is "claimed" (Ready), "launched" (the batch started and the
	// caller did not wait) or "failed".
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (o *ClaimNodeOutcome) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"machine_id":  scriptrt.MakeStarValue("NICo machine ID", o.MachineID),
		"workflow_id": scriptrt.MakeStarValue("Claim workflow ID (deterministic per machine)", o.WorkflowID),
		"run_id":      scriptrt.MakeStarValue("Claim workflow run ID", o.RunID),
		"instance_id": scriptrt.MakeStarValue("Claimed NICo instance ID (set once Ready)", o.InstanceID),
		"claim_id":    scriptrt.MakeStarValue("Screening claim ID on the instance (set once Ready)", o.ClaimID),
		"overlay_ip":  scriptrt.MakeStarValue("Overlay IP the machine is reachable on while claimed", o.OverlayIP),
		"data_hall":   scriptrt.MakeStarValue("Data hall the machine was found in (set once Ready)", o.DataHall),
		"status":      scriptrt.MakeStarValue("claimed, launched, or failed", o.Status),
		"error":       scriptrt.MakeStarValue("Failure reason when status is failed", o.Error),
	}
}

// ClaimNodesWorkflowArgs is the batch input: the machines to claim and the VPC
// to claim them into.
type ClaimNodesWorkflowArgs struct {
	MachineIDs []string `json:"machine_ids"`
	VPCID      string   `json:"vpc_id"`
}

func (a ClaimNodesWorkflowArgs) validate() error {
	if len(a.MachineIDs) == 0 {
		return fmt.Errorf("machine_ids must not be empty")
	}
	if len(slices.Compact(slices.Sorted(slices.Values(a.MachineIDs)))) != len(a.MachineIDs) {
		return fmt.Errorf("machine_ids must not contain duplicates")
	}
	if slices.Contains(a.MachineIDs, "") {
		return fmt.Errorf("machine_ids must not contain an empty ID")
	}
	if a.VPCID == "" {
		return fmt.Errorf("vpc_id is required")
	}
	return nil
}

// ClaimNodesResult is the batch outcome: fail-forward, one row per machine,
// successes stand while failures carry their reason.
type ClaimNodesResult struct {
	// WorkflowID and RunID name the batch workflow.
	WorkflowID string              `json:"workflow_id,omitempty"`
	RunID      string              `json:"run_id,omitempty"`
	Nodes      []*ClaimNodeOutcome `json:"nodes"`
	Succeeded  int                 `json:"succeeded"`
	Failed     int                 `json:"failed"`
}

func (r *ClaimNodesResult) Attrs() scriptrt.StarDict {
	nodes := make([]interface{}, len(r.Nodes))
	for i := range r.Nodes {
		nodes[i] = r.Nodes[i]
	}
	return scriptrt.StarDict{
		"workflow_id": scriptrt.MakeStarValue("Batch claim workflow ID", r.WorkflowID),
		"run_id":      scriptrt.MakeStarValue("Batch claim workflow run ID", r.RunID),
		"nodes":       scriptrt.MakeStarValue("Per-machine claim outcomes, in input order", nodes),
		"succeeded":   scriptrt.MakeStarValue("Machines claimed (or launched when wait=False)", r.Succeeded),
		"failed":      scriptrt.MakeStarValue("Machines whose claim failed", r.Failed),
	}
}

// claimChildFuture pairs a dispatched claim child with the machine it claims
// so the drain can bucket the result.
type claimChildFuture struct {
	outcome *ClaimNodeOutcome
	future  workflow.ChildWorkflowFuture
}

// ClaimNodesWorkflow claims a list of machines. It starts one ClaimNodeWorkflow child per machine ID with bounded
// concurrency and deterministic per-machine workflow IDs. It waits for
// every child and returns one row per machine. One failed machine does not
// stop the others. Each child finds its own machine's data hall, so one batch
// may hold machines from several data halls.
func (m *Module) ClaimNodesWorkflow(ctx workflow.Context, args ClaimNodesWorkflowArgs) (*ClaimNodesResult, error) {
	if err := args.validate(); err != nil {
		return nil, err
	}
	if m.nicoProvider == nil {
		return nil, fmt.Errorf("claiming nodes requires the nico module, which is not loaded in this deployment")
	}

	info := workflow.GetInfo(ctx)
	result := &ClaimNodesResult{
		WorkflowID: info.WorkflowExecution.ID,
		RunID:      info.WorkflowExecution.RunID,
		Nodes:      make([]*ClaimNodeOutcome, 0, len(args.MachineIDs)),
	}
	maxParallel := resolveFanOutConcurrency(0, len(args.MachineIDs))
	inFlight := make([]claimChildFuture, 0, maxParallel)

	// drainOne waits for whichever running claim ends first, so a slow claim
	// does not hold the slots of finished ones.
	drainOne := func() {
		done := 0
		selector := workflow.NewSelector(ctx)
		for i := range inFlight {
			selector.AddFuture(inFlight[i].future, func(workflow.Future) { done = i })
		}
		selector.Select(ctx)
		cf := inFlight[done]
		inFlight = slices.Delete(inFlight, done, done+1)
		var childResult ClaimNodeWorkflowResult
		if err := cf.future.Get(ctx, &childResult); err != nil {
			cf.outcome.Status = "failed"
			cf.outcome.Error = err.Error()
			return
		}
		cf.outcome.Status = "claimed"
		cf.outcome.InstanceID = childResult.InstanceID
		cf.outcome.ClaimID = childResult.ClaimID
		cf.outcome.OverlayIP = childResult.OverlayIP
		cf.outcome.DataHall = childResult.DataHall
	}

	for _, machineID := range args.MachineIDs {
		outcome := &ClaimNodeOutcome{MachineID: machineID, Status: "launched"}
		result.Nodes = append(result.Nodes, outcome)
		// Start no more claims once this workflow is canceled.
		if err := ctx.Err(); err != nil {
			outcome.Status = "failed"
			outcome.Error = err.Error()
			continue
		}

		// A started claim must finish even when this batch is canceled, so
		// the machine is not left half provisioned. The disconnected context
		// keeps the batch's cancellation away from the child.
		startCtx, _ := workflow.NewDisconnectedContext(ctx)
		future, err := m.tenantWorkflowExecutor.ExecuteChild(startCtx, workflowexec.TenantChildRequest{
			ID: workflowexec.LogicalID(claimWorkflowIDPrefix + machineID),
			Options: workflow.ChildWorkflowOptions{
				TaskQueue:         m.Worker.TaskQueue(),
				ParentClosePolicy: temporal_enums.PARENT_CLOSE_POLICY_ABANDON,
			},
		}, ClaimNodeWorkflowName, ClaimNodeWorkflowArgs{
			MachineID: machineID,
			VPCID:     args.VPCID,
		})
		if err != nil {
			outcome.Status = "failed"
			outcome.Error = err.Error()
			continue
		}
		var execution workflow.Execution
		if err := future.GetChildWorkflowExecution().Get(startCtx, &execution); err != nil {
			outcome.Status = "failed"
			outcome.Error = err.Error()
			continue
		}
		outcome.WorkflowID = execution.ID
		outcome.RunID = execution.RunID
		inFlight = append(inFlight, claimChildFuture{outcome: outcome, future: future})
		if len(inFlight) >= maxParallel {
			drainOne()
		}
	}
	for len(inFlight) > 0 {
		drainOne()
	}

	for _, outcome := range result.Nodes {
		if outcome.Status == "failed" {
			result.Failed++
		} else {
			result.Succeeded++
		}
	}
	return result, nil
}

// claimNodes backs the screentest.claim_nodes binding. It starts one
// ClaimNodesWorkflow for the whole list. With wait=True it returns that
// workflow's result. With wait=False it returns as soon as the batch workflow
// has started, and the batch keeps running on its own.
func (m *Module) claimNodes(ctx workflow.Context, machineIDs []string, vpcID string, wait bool) (*ClaimNodesResult, error) {
	if m.nicoProvider == nil {
		return nil, fmt.Errorf("claim_nodes requires the nico module, which is not loaded in this deployment")
	}
	args := ClaimNodesWorkflowArgs{MachineIDs: machineIDs, VPCID: vpcID}
	if err := args.validate(); err != nil {
		return nil, err
	}
	batchID, err := mintClaimID(ctx)
	if err != nil {
		return nil, err
	}

	// The script runner cancels its context when the REPL cell ends. A batch
	// the caller does not wait for runs on a disconnected context, so that
	// cancel does not reach it.
	batchCtx := ctx
	if !wait {
		batchCtx, _ = workflow.NewDisconnectedContext(ctx)
	}
	future, err := m.tenantWorkflowExecutor.ExecuteChild(batchCtx, workflowexec.TenantChildRequest{
		ID: workflowexec.LogicalID(claimBatchWorkflowIDPrefix + batchID),
		Options: workflow.ChildWorkflowOptions{
			TaskQueue:         m.Worker.TaskQueue(),
			ParentClosePolicy: temporal_enums.PARENT_CLOSE_POLICY_ABANDON,
		},
	}, ClaimNodesWorkflowName, args)
	if err != nil {
		return nil, fmt.Errorf("start the claim batch workflow: %w", err)
	}
	var execution workflow.Execution
	if err := future.GetChildWorkflowExecution().Get(batchCtx, &execution); err != nil {
		return nil, fmt.Errorf("start the claim batch workflow: %w", err)
	}
	if !wait {
		result := &ClaimNodesResult{
			WorkflowID: execution.ID,
			RunID:      execution.RunID,
			Nodes:      make([]*ClaimNodeOutcome, 0, len(machineIDs)),
			Succeeded:  len(machineIDs),
		}
		for _, machineID := range machineIDs {
			result.Nodes = append(result.Nodes, &ClaimNodeOutcome{MachineID: machineID, Status: "launched"})
		}
		return result, nil
	}
	var result ClaimNodesResult
	if err := future.Get(ctx, &result); err != nil {
		return nil, fmt.Errorf("claim batch workflow %q failed: %w", execution.ID, err)
	}
	return &result, nil
}

// mintClaimID makes a new claim ID through a side effect so a replay keeps
// the recorded value.
func mintClaimID(ctx workflow.Context) (string, error) {
	var claimID string
	encoded := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return uuid.NewString()
	})
	if err := encoded.Get(&claimID); err != nil {
		return "", fmt.Errorf("decode claim id: %w", err)
	}
	return claimID, nil
}

// addClaimBindings adds the screentest.claim_nodes binding.
func (m *Module) addClaimBindings(dict scriptrt.StarDict) {
	dict["claim_nodes"] = scriptrt.MakeStarFn(
		"Claim NICo machines for screening. The call starts one screentest_claim_nodes batch "+
			"workflow for the list. The batch starts one screentest_claim_node workflow per machine "+
			"ID. Each one creates an instance on that machine in the given VPC, boots the current "+
			"screening OS, and labels it so screentest.list_claimed_nodes returns the node once the "+
			"node registry has it. Each claim finds the data hall whose NICo has the machine, so one "+
			"call may hold machines from several data halls. The VPC must exist under the same ID in "+
			"each of those data halls. NICo picks the network inside the VPC. A machine that has any "+
			"health alert is refused. Listing claimed nodes also requires "+
			"claim_scoped_selection_enabled in the screentest module config, and the default "+
			"listing returns only Ready instances that have an overlay IP. Per-machine workflow IDs "+
			"are deterministic (screentest-claim-<machine_id>), so a second call for a machine "+
			"whose claim is still running does not start another claim and reports that machine as "+
			"failed. Fail-forward: per-machine failures come back in the result while successes "+
			"stand, with no rollback. "+
			"Example: r = screentest.claim_nodes([\"fm100...\"], \"<vpc-id>\")",
		[]scriptrt.Param{
			{Name: "machine_ids", Doc: "NICo machine IDs to claim; a machine may appear only once."},
			{Name: "vpc_id", Doc: "NICo VPC the instances are created in."},
			{Name: "wait", Doc: "Wait for every instance to reach Ready. False returns once the batch workflow has started, with its workflow ID. The batch keeps running on its own, and its result holds the per-machine outcomes.", Optional: true, Default: true},
		},
		[]scriptrt.Return{{Name: "result", Doc: "ClaimNodesResult with per-machine outcomes and counts."}},
		m.claimNodes,
	)
}

// refuseUnhealthyMachine fails the claim when the machine has any health
// alert. The create asks NICo to skip its own health check, so the claim
// checks here.
func refuseUnhealthyMachine(machine *nico.Machine) error {
	if machine.Health == nil {
		return nil
	}
	var alertIDs []string
	for _, alert := range machine.Health.Alerts {
		if alert != nil {
			alertIDs = append(alertIDs, alert.ID)
		}
	}
	if len(alertIDs) > 0 {
		return fmt.Errorf("machine %q has health alerts (%s), so screening cannot claim it",
			machine.ID, strings.Join(alertIDs, ", "))
	}
	return nil
}

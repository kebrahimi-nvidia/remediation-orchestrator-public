// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// claimFakeNico scripts the four NICo calls the claim workflow makes. The
// instance progresses through the scripted statuses on successive GetInstance
// calls, the last repeating.
type claimFakeNico struct {
	mu        sync.Mutex
	statuses  []string
	getCalls  int
	getDelay  time.Duration
	gotCreate *nico.CreateRepairInstanceArgs
	vpcErr    string
	// creates records the data hall each machine's create went to.
	creates map[string]string
	// vpcHalls are the data halls whose NICo holds the VPC.
	vpcHalls []string
	// machineHalls maps a machine ID to the data hall whose NICo has it. A
	// machine with no entry lives in dh1. An empty hall means no hall has it.
	machineHalls map[string]string
	tenantID     string
	osErr        error
	createErr    string
	// createErrMachine limits createErr to one machine. Empty fails every create.
	createErrMachine string
	overlayAddr      string
	// existingLabels stands for an instance an earlier run made
	existingLabels map[string]string
	// machineAlerts are the health alert IDs NICo reports on every machine.
	machineAlerts []string
	machineErr    string
}

func newClaimFakeNico() *claimFakeNico {
	return &claimFakeNico{
		statuses:    []string{nico.InstanceStatusProvisioning, nico.InstanceStatusReady},
		vpcHalls:    []string{"dh0", "dh1"},
		creates:     map[string]string{},
		tenantID:    "tenant-1",
		overlayAddr: "10.0.0.5",
	}
}

func (f *claimFakeNico) provider() *mockNicoProvider {
	return &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh0", RESTEnabled: true}, {Name: "dh1", RESTEnabled: true}},
		claim: mockNicoClaimCalls{
			getDelay: f.getDelay,
			findMachine: func(machineID string) (*nico.GetMachineResult, error) {
				if f.machineErr != "" {
					return &nico.GetMachineResult{Error: f.machineErr}, nil
				}
				hall, listed := f.machineHalls[machineID]
				if !listed {
					hall = "dh1"
				}
				if hall == "" {
					return &nico.GetMachineResult{Error: "no configured data hall has machine " + machineID}, nil
				}
				health := &nico.Health{}
				for _, alertID := range f.machineAlerts {
					health.Alerts = append(health.Alerts, &nico.Alert{ID: alertID})
				}
				return &nico.GetMachineResult{
					Success: true,
					Cluster: hall,
					Machine: &nico.Machine{ID: machineID, Hostname: "host-" + machineID, Health: health, DataHall: hall},
				}, nil
			},
			getVPC: func(args nico.GetVPCArgs) (*nico.GetVPCResult, error) {
				if f.vpcErr != "" {
					return &nico.GetVPCResult{Error: f.vpcErr, Cluster: args.DataHall}, nil
				}
				if !slices.Contains(f.vpcHalls, args.DataHall) {
					return &nico.GetVPCResult{Error: "vpc not found", Cluster: args.DataHall}, nil
				}
				return &nico.GetVPCResult{
					Success: true,
					Cluster: args.DataHall,
					VPC:     &nico.VPC{ID: args.VPCID, TenantID: f.tenantID, Status: "Ready"},
				}, nil
			},
			resolveOS: func(string) (*nico.OperatingSystem, error) {
				if f.osErr != nil {
					return nil, f.osErr
				}
				return &nico.OperatingSystem{ID: "os-1", Name: "maestro-screening-aaaaaaaa-bbbbbbbb"}, nil
			},
			create: func(args nico.CreateRepairInstanceArgs) (*nico.CreateRepairInstanceResult, error) {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.gotCreate = &args
				f.creates[args.MachineID] = args.DataHall
				if f.createErr != "" && (f.createErrMachine == "" || f.createErrMachine == args.MachineID) {
					return &nico.CreateRepairInstanceResult{Error: f.createErr, Cluster: args.DataHall}, nil
				}
				return &nico.CreateRepairInstanceResult{
					Success:  true,
					Cluster:  args.DataHall,
					Instance: f.instance(f.statuses[0], "inst-"+args.MachineID),
				}, nil
			},
			get: func(args nico.GetInstanceArgs) (*nico.GetInstanceResult, error) {
				f.mu.Lock()
				defer f.mu.Unlock()
				f.getCalls++
				status := f.statuses[min(f.getCalls, len(f.statuses)-1)]
				return &nico.GetInstanceResult{Success: true, Instance: f.instance(status, args.InstanceID)}, nil
			},
		},
	}
}

// instance answers with the labels the create sent, as NICo does, unless the
// test set existingLabels to stand for an instance an earlier run made.
func (f *claimFakeNico) instance(status, instanceID string) *nico.Instance {
	labels := f.existingLabels
	if labels == nil && f.gotCreate != nil {
		labels = f.gotCreate.Labels
	}
	return &nico.Instance{
		ID:         instanceID,
		Status:     status,
		Labels:     labels,
		VPCID:      "vpc-1",
		Interfaces: []nico.InstanceInterface{{VPCID: "vpc-1", IPAddresses: []string{f.overlayAddr}}},
	}
}

func claimArgs() ClaimNodeWorkflowArgs {
	return ClaimNodeWorkflowArgs{
		MachineID: "fm1",
		VPCID:     "vpc-1",
	}
}

func runClaimWorkflow(t *testing.T, fake *claimFakeNico, args ClaimNodeWorkflowArgs) (*ClaimNodeWorkflowResult, error) {
	t.Helper()
	m := &Module{nicoProvider: fake.provider()}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(m.ClaimNodeWorkflow, args)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var result ClaimNodeWorkflowResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("decode workflow result: %v", err)
	}
	return &result, nil
}

func TestClaimNodeWorkflowClaimsAMachine(t *testing.T) {
	fake := newClaimFakeNico()
	result, err := runClaimWorkflow(t, fake, claimArgs())
	if err != nil {
		t.Fatalf("claim workflow returned error: %v", err)
	}
	if result.InstanceID != "inst-fm1" || result.Status != nico.InstanceStatusReady || result.OverlayIP != "10.0.0.5" {
		t.Fatalf("claim result = %+v, want inst-fm1 Ready at 10.0.0.5", result)
	}

	create := fake.gotCreate
	if create == nil {
		t.Fatal("the workflow never created an instance")
	}
	if create.Name != "nro-screening-fm1" {
		t.Fatalf("instance name = %q, want nro-screening-fm1", create.Name)
	}
	if create.TenantID != "tenant-1" || create.VPCID != "vpc-1" || create.OperatingSystemID != "os-1" || create.DataHall != "dh1" {
		t.Fatalf("create args = %+v, want the VPC's tenant, the VPC, the OS and the hall", create)
	}
	if !slices.Equal(create.IPFamilies, []nico.IPFamily{nico.IPFamilyIPv4}) || create.SubnetID != "" || create.VPCPrefixID != "" {
		t.Fatalf("create network = %+v, want NICo to pick an IPv4 prefix from the VPC", create)
	}
	claimID := create.Labels[ClaimLabelScreeningClaimID]
	if claimID == "" || len(create.Labels) != 1 {
		t.Fatalf("claim labels = %v, want only a screening claim ID", create.Labels)
	}
	if result.ClaimID != claimID {
		t.Fatalf("result claim ID = %q, want the label on the instance %q", result.ClaimID, claimID)
	}
}

func TestClaimNodeWorkflowReportsTheClaimIDOfAReusedInstance(t *testing.T) {
	fake := newClaimFakeNico()
	fake.existingLabels = map[string]string{ClaimLabelScreeningClaimID: "claim-earlier"}
	result, err := runClaimWorkflow(t, fake, claimArgs())
	if err != nil {
		t.Fatalf("claim workflow returned error: %v", err)
	}
	if result.ClaimID != "claim-earlier" {
		t.Fatalf("result claim ID = %q, want the earlier run's claim-earlier", result.ClaimID)
	}
}

func TestClaimNodeWorkflowRefusesAnInstanceWithNoClaimID(t *testing.T) {
	fake := newClaimFakeNico()
	fake.existingLabels = map[string]string{"purpose": "repair"}
	_, err := runClaimWorkflow(t, fake, claimArgs())
	if err == nil || !strings.Contains(err.Error(), "has no screening_claim_id label") {
		t.Fatalf("claim workflow error = %v, want a refusal naming the missing label", err)
	}
}

func TestClaimNodeWorkflowValidatesArgs(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ClaimNodeWorkflowArgs)
		want   string
	}{
		{name: "no machine", mutate: func(a *ClaimNodeWorkflowArgs) { a.MachineID = "" }, want: "machine_id is required"},
		{name: "no VPC", mutate: func(a *ClaimNodeWorkflowArgs) { a.VPCID = "" }, want: "vpc_id is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := claimArgs()
			tt.mutate(&args)
			if _, err := runClaimWorkflow(t, newClaimFakeNico(), args); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("claim error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestClaimNodeWorkflowFailsOnInstanceError(t *testing.T) {
	fake := newClaimFakeNico()
	fake.statuses = []string{nico.InstanceStatusProvisioning, nico.InstanceStatusError}
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "entered status Error") {
		t.Fatalf("claim error = %v, want the terminal Error report", err)
	}
}

func TestClaimNodeWorkflowFailsWhenProvisioningStalls(t *testing.T) {
	fake := newClaimFakeNico()
	fake.statuses = []string{nico.InstanceStatusProvisioning}
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "no observable progress") {
		t.Fatalf("claim error = %v, want the inactivity report", err)
	}
}

// A status read that outlasts the inactivity timeout must not delay the stall
// report, and a status change it returns after the deadline must not count.
func TestClaimNodeWorkflowFailsWhenAStatusReadOutlastsTheTimeout(t *testing.T) {
	fake := newClaimFakeNico()
	fake.getDelay = 2 * claimInstanceReadyInactivityTimeout
	m := &Module{nicoProvider: fake.provider()}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	start := env.Now()
	env.ExecuteWorkflow(m.ClaimNodeWorkflow, claimArgs())
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "no observable progress") {
		t.Fatalf("claim error = %v, want the inactivity report", err)
	}
	// The workflow must report the stall at the deadline, not when the slow
	// read returns an hour in.
	if elapsed := env.Now().Sub(start); elapsed < claimInstanceReadyInactivityTimeout || elapsed > claimInstanceReadyInactivityTimeout+time.Minute {
		t.Fatalf("workflow reported the stall after %s, want it at the %s deadline", elapsed, claimInstanceReadyInactivityTimeout)
	}
}

func TestClaimNodeWorkflowReportsAFailedVPCRead(t *testing.T) {
	fake := newClaimFakeNico()
	fake.vpcErr = "vpc lookup refused"
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "vpc lookup refused") {
		t.Fatalf("claim error = %v, want the VPC read failure", err)
	}
}

func TestClaimNodeWorkflowRequiresATenantOnTheVPC(t *testing.T) {
	fake := newClaimFakeNico()
	fake.tenantID = ""
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "carries no tenant ID") {
		t.Fatalf("claim error = %v, want the missing-tenant refusal", err)
	}
}

// claimModule builds a module able to dispatch claim children: the claim
// workflow registered by name, a single-tenant executor, and the fake NICo.
func claimModule(fake *claimFakeNico) *Module {
	return &Module{
		nicoProvider:           fake.provider(),
		tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		Worker:                 worker.NewMockWorker(),
	}
}

func runClaimNodes(t *testing.T, m *Module, machineIDs []string, vpcID string, wait bool) (*ClaimNodesResult, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(m.ClaimNodeWorkflow, workflow.RegisterOptions{Name: ClaimNodeWorkflowName})
	env.RegisterWorkflowWithOptions(m.ClaimNodesWorkflow, workflow.RegisterOptions{Name: ClaimNodesWorkflowName})
	env.ExecuteWorkflow(m.claimNodes, machineIDs, vpcID, wait)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var result ClaimNodesResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("decode workflow result: %v", err)
	}
	return &result, nil
}

func TestClaimNodesClaimsEveryMachine(t *testing.T) {
	fake := newClaimFakeNico()
	// The two machines live in different data halls.
	fake.machineHalls = map[string]string{"fm1": "dh0", "fm2": "dh1"}
	result, err := runClaimNodes(t, claimModule(fake), []string{"fm1", "fm2"}, "vpc-1", true)
	if err != nil {
		t.Fatalf("claim_nodes returned error: %v", err)
	}
	if result.Succeeded != 2 || result.Failed != 0 || len(result.Nodes) != 2 {
		t.Fatalf("claim_nodes result = %+v, want two claimed machines", result)
	}
	if !strings.HasPrefix(result.WorkflowID, claimBatchWorkflowIDPrefix) {
		t.Fatalf("batch workflow ID = %q, want the %q prefix", result.WorkflowID, claimBatchWorkflowIDPrefix)
	}
	for i, machineID := range []string{"fm1", "fm2"} {
		outcome := result.Nodes[i]
		if outcome.MachineID != machineID || outcome.Status != "claimed" || outcome.InstanceID != "inst-"+machineID {
			t.Fatalf("outcome[%d] = %+v, want %s claimed on its own instance inst-%s", i, outcome, machineID, machineID)
		}
		if outcome.WorkflowID != claimWorkflowIDPrefix+machineID {
			t.Fatalf("outcome[%d].workflow_id = %q, want the deterministic %q", i, outcome.WorkflowID, claimWorkflowIDPrefix+machineID)
		}
	}
	// Each create must go to the data hall that has the machine.
	if fake.creates["fm1"] != "dh0" || fake.creates["fm2"] != "dh1" {
		t.Fatalf("create halls = %v, want fm1 in dh0 and fm2 in dh1", fake.creates)
	}
	// Each row names the hall, so a caller knows where the machine is.
	if result.Nodes[0].DataHall != "dh0" || result.Nodes[1].DataHall != "dh1" {
		t.Fatalf("outcome halls = %q and %q, want dh0 and dh1", result.Nodes[0].DataHall, result.Nodes[1].DataHall)
	}
}

func TestClaimNodesFailsAMachineWhoseHallLacksTheVPC(t *testing.T) {
	fake := newClaimFakeNico()
	fake.machineHalls = map[string]string{"fm1": "dh0", "fm2": "dh1"}
	fake.vpcHalls = []string{"dh1"}
	result, err := runClaimNodes(t, claimModule(fake), []string{"fm1", "fm2"}, "vpc-1", true)
	if err != nil {
		t.Fatalf("claim_nodes returned error: %v", err)
	}
	if result.Succeeded != 1 || result.Failed != 1 {
		t.Fatalf("claim_nodes result = %+v, want fm2 claimed and fm1 failed", result)
	}
	if got := result.Nodes[0]; got.Status != "failed" || !strings.Contains(got.Error, `get VPC "vpc-1" in data hall "dh0"`) {
		t.Fatalf("outcome[0] = %+v, want the missing VPC in dh0", got)
	}
	if _, created := fake.creates["fm1"]; created {
		t.Fatal("the workflow created an instance in a data hall that lacks the VPC")
	}
}

func TestClaimNodesFailsAMachineNoHallHas(t *testing.T) {
	fake := newClaimFakeNico()
	fake.machineHalls = map[string]string{"fm1": ""}
	result, err := runClaimNodes(t, claimModule(fake), []string{"fm1", "fm2"}, "vpc-1", true)
	if err != nil {
		t.Fatalf("claim_nodes returned error: %v", err)
	}
	if result.Succeeded != 1 || result.Failed != 1 {
		t.Fatalf("claim_nodes result = %+v, want fm2 claimed and fm1 failed", result)
	}
	if got := result.Nodes[0]; got.Status != "failed" || !strings.Contains(got.Error, "no configured data hall has machine") {
		t.Fatalf("outcome[0] = %+v, want the unknown machine failure", got)
	}
}

func TestClaimNodesFailsForwardPerMachine(t *testing.T) {
	fake := newClaimFakeNico()
	fake.createErr = "machine is not Ready"
	fake.createErrMachine = "fm1"
	result, err := runClaimNodes(t, claimModule(fake), []string{"fm1", "fm2"}, "vpc-1", true)
	if err != nil {
		t.Fatalf("claim_nodes returned error: %v", err)
	}
	if result.Failed != 1 || result.Succeeded != 1 || len(result.Nodes) != 2 {
		t.Fatalf("claim_nodes result = %+v, want one failed and one claimed", result)
	}
	if outcome := result.Nodes[0]; outcome.MachineID != "fm1" || outcome.Status != "failed" || !strings.Contains(outcome.Error, "machine is not Ready") {
		t.Fatalf("outcome[0] = %+v, want fm1 failed with the create error", outcome)
	}
	if outcome := result.Nodes[1]; outcome.MachineID != "fm2" || outcome.Status != "claimed" || outcome.InstanceID != "inst-fm2" {
		t.Fatalf("outcome[1] = %+v, want fm2 claimed on inst-fm2", outcome)
	}
}

// A canceled batch must start no more claims, and the machines it skipped
// must be reported as failed.
func TestClaimNodesWorkflowStartsNoMoreClaimsAfterACancel(t *testing.T) {
	fake := newClaimFakeNico()
	m := claimModule(fake)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(m.ClaimNodeWorkflow, workflow.RegisterOptions{Name: ClaimNodeWorkflowName})
	env.RegisterDelayedCallback(env.CancelWorkflow, 0)
	env.ExecuteWorkflow(m.ClaimNodesWorkflow, ClaimNodesWorkflowArgs{MachineIDs: []string{"fm1", "fm2", "fm3"}, VPCID: "vpc-1"})
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("batch workflow returned error: %v", err)
	}
	var result ClaimNodesResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("decode workflow result: %v", err)
	}
	last := result.Nodes[len(result.Nodes)-1]
	if last.Status != "failed" || last.WorkflowID != "" || !strings.Contains(last.Error, "cancel") {
		t.Fatalf("last outcome = %+v, want fm3 failed with the cancel and never started", last)
	}
}

// With wait=False the call returns once the batch workflow has started. The
// rows say launched, and the batch workflow ID is where the outcomes land.
func TestClaimNodesReturnsTheBatchWithoutWaiting(t *testing.T) {
	fake := newClaimFakeNico()
	result, err := runClaimNodes(t, claimModule(fake), []string{"fm1", "fm2"}, "vpc-1", false)
	if err != nil {
		t.Fatalf("claim_nodes returned error: %v", err)
	}
	if !strings.HasPrefix(result.WorkflowID, claimBatchWorkflowIDPrefix) || len(result.Nodes) != 2 || result.Failed != 0 {
		t.Fatalf("claim_nodes result = %+v, want the batch workflow ID and two launched rows", result)
	}
	for i, machineID := range []string{"fm1", "fm2"} {
		if outcome := result.Nodes[i]; outcome.MachineID != machineID || outcome.Status != "launched" || outcome.InstanceID != "" {
			t.Fatalf("outcome[%d] = %+v, want %s launched with no instance yet", i, outcome, machineID)
		}
	}
}

func TestClaimNodesValidatesInput(t *testing.T) {
	fake := newClaimFakeNico()
	tests := []struct {
		name       string
		machineIDs []string
		vpcID      string
		want       string
	}{
		{name: "empty list", machineIDs: nil, vpcID: "vpc-1", want: "must not be empty"},
		{name: "duplicates", machineIDs: []string{"fm1", "fm1"}, vpcID: "vpc-1", want: "must not contain duplicates"},
		{name: "empty ID", machineIDs: []string{"fm1", ""}, vpcID: "vpc-1", want: "must not contain an empty ID"},
		{name: "no VPC", machineIDs: []string{"fm1"}, want: "vpc_id is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runClaimNodes(t, claimModule(fake), tt.machineIDs, tt.vpcID, true)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("claim_nodes error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestClaimNodesRequiresTheNicoModule(t *testing.T) {
	m := &Module{tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle), Worker: worker.NewMockWorker()}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(m.claimNodes, []string{"fm1"}, "vpc-1", true)
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "requires the nico module") {
		t.Fatalf("claim_nodes error = %v, want the missing-nico refusal", err)
	}
}

// Keep the fake honest: a scripted status sequence must never index past its
// end, whatever the poll count.
func TestClaimFakeStatusSequenceRepeatsItsLastEntry(t *testing.T) {
	fake := newClaimFakeNico()
	provider := fake.provider()
	for i := 0; i < 5; i++ {
		result, err := provider.claim.get(nico.GetInstanceArgs{InstanceID: "inst-1"})
		if err != nil {
			t.Fatalf("get returned error: %v", err)
		}
		if i >= 1 && result.Instance.Status != nico.InstanceStatusReady {
			t.Fatalf("poll %d status = %q, want the last scripted status to repeat", i, result.Instance.Status)
		}
	}
}

func TestClaimNodeWorkflowRefusesAMachineWithAHealthAlert(t *testing.T) {
	fake := newClaimFakeNico()
	fake.machineAlerts = []string{"PoweredOff", "RequestRepair"}
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "health alerts (PoweredOff, RequestRepair)") {
		t.Fatalf("claim error = %v, want the health alert refusal", err)
	}
	if fake.gotCreate != nil {
		t.Fatal("the workflow created an instance on a machine with a health alert")
	}
}

func TestClaimNodeWorkflowReportsAFailedMachineRead(t *testing.T) {
	fake := newClaimFakeNico()
	fake.machineErr = "machine lookup refused"
	if _, err := runClaimWorkflow(t, fake, claimArgs()); err == nil || !strings.Contains(err.Error(), "machine lookup refused") {
		t.Fatalf("claim error = %v, want the machine read failure", err)
	}
	if fake.gotCreate != nil {
		t.Fatal("the workflow created an instance without reading the machine")
	}
}

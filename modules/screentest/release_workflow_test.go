// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"errors"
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

// mockNicoReleaseCalls holds the instances the fake NICo knows and records
// the calls the release workflow makes, in order.
type mockNicoReleaseCalls struct {
	mu sync.Mutex
	// instances is keyed by instance ID. A missing key is a deleted instance.
	instances map[string]*nico.Instance
	// machines is keyed by machine ID. A missing key is an unknown machine.
	machines map[string]*nico.Machine
	// getDelay makes each instance read take this long in workflow time, so
	// a test can hold a release open.
	getDelay    time.Duration
	deleteErr   error
	overrideErr error
	// calls lists each call as "<verb> <id>", for example "delete inst-1".
	calls []string
}

func (m *mockNicoProvider) GetInstance(ctx workflow.Context, args nico.GetInstanceArgs) (*nico.GetInstanceResult, error) {
	if m.release.getDelay > 0 {
		if err := workflow.Sleep(ctx, m.release.getDelay); err != nil {
			return nil, err
		}
	}
	m.release.mu.Lock()
	defer m.release.mu.Unlock()
	instance, found := m.release.instances[args.InstanceID]
	if !found {
		return &nico.GetInstanceResult{Error: "instance not found"}, nil
	}
	return &nico.GetInstanceResult{Success: true, Cluster: args.DataHall, Instance: instance}, nil
}

func (m *mockNicoProvider) GetMachine(_ workflow.Context, args nico.GetMachineArgs) (*nico.GetMachineResult, error) {
	m.release.mu.Lock()
	defer m.release.mu.Unlock()
	machine, found := m.release.machines[args.MachineID]
	if !found {
		return nil, errors.New("machine not found")
	}
	return &nico.GetMachineResult{Success: true, Cluster: args.DataHall, Machine: machine}, nil
}

func (m *mockNicoProvider) ReleaseRepairInstance(_ workflow.Context, args nico.ReleaseRepairInstanceArgs) (*nico.ReleaseRepairInstanceResult, error) {
	m.release.mu.Lock()
	defer m.release.mu.Unlock()
	m.release.calls = append(m.release.calls, "delete "+args.InstanceID)
	if m.release.deleteErr != nil {
		return nil, m.release.deleteErr
	}
	delete(m.release.instances, args.InstanceID)
	return &nico.ReleaseRepairInstanceResult{Success: true, Cluster: args.DataHall, InstanceID: args.InstanceID}, nil
}

func (m *mockNicoProvider) HealthOverrideAdd(_ workflow.Context, args nico.HealthOverrideAddArgs) (*nico.HealthOverrideAddResult, error) {
	m.release.mu.Lock()
	defer m.release.mu.Unlock()
	m.release.calls = append(m.release.calls, "override "+args.Template+" "+args.MachineID)
	if m.release.overrideErr != nil {
		return nil, m.release.overrideErr
	}
	return &nico.HealthOverrideAddResult{Success: true, Cluster: args.DataHall, MachineID: args.MachineID, Template: args.Template}, nil
}

// screeningInstance is a Ready instance that a screening claim made.
func screeningInstance(instanceID, machineID string) *nico.Instance {
	return &nico.Instance{
		ID:        instanceID,
		MachineID: machineID,
		Status:    nico.InstanceStatusReady,
		Labels:    map[string]string{ClaimLabelScreeningClaimID: "claim-" + instanceID},
	}
}

func releaseProvider(instances ...*nico.Instance) *mockNicoProvider {
	provider := &mockNicoProvider{release: mockNicoReleaseCalls{
		instances: map[string]*nico.Instance{},
		machines:  map[string]*nico.Machine{},
	}}
	for _, instance := range instances {
		provider.release.instances[instance.ID] = instance
		provider.release.machines[instance.MachineID] = &nico.Machine{ID: instance.MachineID, InstanceID: instance.ID}
	}
	return provider
}

// releaseProviderWithIdleMachine knows one machine that runs no instance.
func releaseProviderWithIdleMachine(machineID string) *mockNicoProvider {
	provider := releaseProvider()
	provider.release.machines[machineID] = &nico.Machine{ID: machineID}
	return provider
}

func runReleaseWorkflow(t *testing.T, provider *mockNicoProvider, args ReleaseNodeWorkflowArgs) (*ReleaseNodeWorkflowResult, error) {
	t.Helper()
	m := &Module{nicoProvider: provider}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(m.ReleaseNodeWorkflow, args)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var result ReleaseNodeWorkflowResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("decode workflow result: %v", err)
	}
	return &result, nil
}

func TestReleaseNodeWorkflowFailedOutcomeDeletesThenRequestsRepair(t *testing.T) {
	provider := releaseProvider(screeningInstance("inst-1", "fm1"))
	result, err := runReleaseWorkflow(t, provider, ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomeFailed})
	if err != nil {
		t.Fatalf("release returned error: %v", err)
	}
	want := ReleaseNodeWorkflowResult{
		InstanceID: "inst-1", MachineID: "fm1", DataHall: "dh1", Outcome: ReleaseOutcomeFailed,
		InstanceState: releaseInstanceDeleted, RepairRequested: true,
	}
	if *result != want {
		t.Fatalf("result = %+v, want %+v", *result, want)
	}
	wantCalls := []string{"delete inst-1", "override request-repair fm1"}
	if !slices.Equal(provider.release.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", provider.release.calls, wantCalls)
	}
}

func TestReleaseNodeWorkflowPassedOutcomeOnlyDeletes(t *testing.T) {
	provider := releaseProvider(screeningInstance("inst-1", "fm1"))
	result, err := runReleaseWorkflow(t, provider, ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomePassed})
	if err != nil {
		t.Fatalf("release returned error: %v", err)
	}
	if result.InstanceState != releaseInstanceDeleted || result.RepairRequested {
		t.Fatalf("result = %+v, want a deleted instance and no repair request", *result)
	}
	if wantCalls := []string{"delete inst-1"}; !slices.Equal(provider.release.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", provider.release.calls, wantCalls)
	}
}

// A release that runs again accepts what an earlier run already did.
func TestReleaseNodeWorkflowRunsAgainAfterPartialSuccess(t *testing.T) {
	terminating := screeningInstance("inst-1", "fm1")
	terminating.Status = nico.InstanceStatusTerminating

	tests := []struct {
		name      string
		provider  *mockNicoProvider
		machineID string
		wantState string
	}{
		{name: "instance already gone", provider: releaseProviderWithIdleMachine("fm1"), machineID: "fm1", wantState: releaseInstanceAlreadyAbsent},
		{name: "instance already terminating", provider: releaseProvider(terminating), wantState: releaseInstanceAlreadyTerminating},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := runReleaseWorkflow(t, tt.provider, ReleaseNodeWorkflowArgs{
				DataHall: "dh1", InstanceID: "inst-1", MachineID: tt.machineID, Outcome: ReleaseOutcomeFailed,
			})
			if err != nil {
				t.Fatalf("release returned error: %v", err)
			}
			if result.InstanceState != tt.wantState || !result.RepairRequested || result.MachineID != "fm1" {
				t.Fatalf("result = %+v, want state %q with a repair request on fm1", *result, tt.wantState)
			}
			if wantCalls := []string{"override request-repair fm1"}; !slices.Equal(tt.provider.release.calls, wantCalls) {
				t.Fatalf("calls = %v, want %v", tt.provider.release.calls, wantCalls)
			}
		})
	}
}

func TestReleaseNodeWorkflowRefusals(t *testing.T) {
	unlabeled := screeningInstance("inst-1", "fm1")
	unlabeled.Labels = map[string]string{"other": "label"}

	tests := []struct {
		name     string
		provider *mockNicoProvider
		args     ReleaseNodeWorkflowArgs
		wantErr  string
	}{
		{
			name:     "an instance screening did not claim",
			provider: releaseProvider(unlabeled),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomeFailed},
			wantErr:  "not created by a screening claim",
		},
		{
			name:     "a machine ID that is not the instance's machine",
			provider: releaseProvider(screeningInstance("inst-1", "fm1")),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", MachineID: "fm2", Outcome: ReleaseOutcomeFailed},
			wantErr:  `not on the given machine "fm2"`,
		},
		{
			name:     "a failed release of a gone instance with no machine ID",
			provider: releaseProvider(),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomeFailed},
			wantErr:  "no machine_id was given",
		},
		{
			name:     "a failed release of a gone instance whose machine runs another instance",
			provider: releaseProvider(screeningInstance("inst-2", "fm1")),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", MachineID: "fm1", Outcome: ReleaseOutcomeFailed},
			wantErr:  `now runs instance "inst-2"`,
		},
		{
			name:     "a failed release of a gone instance on an unknown machine",
			provider: releaseProvider(),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", MachineID: "fm9", Outcome: ReleaseOutcomeFailed},
			wantErr:  "machine not found",
		},
		{
			name:     "no data hall",
			provider: releaseProvider(),
			args:     ReleaseNodeWorkflowArgs{InstanceID: "inst-1", Outcome: ReleaseOutcomePassed},
			wantErr:  "data_hall is required",
		},
		{
			name:     "no instance ID",
			provider: releaseProvider(),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", Outcome: ReleaseOutcomePassed},
			wantErr:  "instance_id is required",
		},
		{
			name:     "an unknown outcome",
			provider: releaseProvider(),
			args:     ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: "maybe"},
			wantErr:  "outcome must be",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := runReleaseWorkflow(t, tt.provider, tt.args)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
			}
			if len(tt.provider.release.calls) != 0 {
				t.Fatalf("calls = %v, want none", tt.provider.release.calls)
			}
		})
	}
}

func TestReleaseNodeWorkflowDoesNotRequestRepairWhenTheDeleteFails(t *testing.T) {
	provider := releaseProvider(screeningInstance("inst-1", "fm1"))
	provider.release.deleteErr = errors.New("delete refused")
	_, err := runReleaseWorkflow(t, provider, ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomeFailed})
	if err == nil || !strings.Contains(err.Error(), "delete refused") {
		t.Fatalf("error = %v, want the delete failure", err)
	}
	if wantCalls := []string{"delete inst-1"}; !slices.Equal(provider.release.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", provider.release.calls, wantCalls)
	}
}

// The instance is deleted before the repair request, so a failed request
// must name the machine for the next run.
func TestReleaseNodeWorkflowNamesTheMachineWhenTheRepairRequestFails(t *testing.T) {
	provider := releaseProvider(screeningInstance("inst-1", "fm1"))
	provider.release.overrideErr = errors.New("override refused")
	_, err := runReleaseWorkflow(t, provider, ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomeFailed})
	if err == nil {
		t.Fatal("release returned no error")
	}
	for _, want := range []string{`machine "fm1"`, "machine_ids", "override refused"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want one containing %q", err, want)
		}
	}
}

func TestReleaseNodeWorkflowRequiresTheNicoModule(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.ExecuteWorkflow((&Module{}).ReleaseNodeWorkflow, ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", Outcome: ReleaseOutcomePassed})
	if err := env.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "requires the nico module") {
		t.Fatalf("error = %v, want the missing nico module named", err)
	}
}

// releaseModule builds a module that can start release children.
func releaseModule(provider *mockNicoProvider) *Module {
	return &Module{
		nicoProvider:           provider,
		tenantWorkflowExecutor: workflowexec.NewTenantExecutor(workflowexec.ModeSingle),
		Worker:                 worker.NewMockWorker(),
	}
}

// A second start while a release is running answers ErrReleaseOpen. Once the
// release has closed, a new start is accepted.
func TestStartNodeReleaseAllowsOneRunningReleasePerInstance(t *testing.T) {
	provider := releaseProvider(screeningInstance("inst-1", "fm1"))
	provider.release.getDelay = time.Minute
	m := releaseModule(provider)
	args := ReleaseNodeWorkflowArgs{DataHall: "dh1", InstanceID: "inst-1", MachineID: "fm1", Outcome: ReleaseOutcomePassed}

	var whileRunning, afterClose error
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(m.ReleaseNodeWorkflow, workflow.RegisterOptions{Name: ReleaseNodeWorkflowName})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		if err := m.StartNodeRelease(ctx, args); err != nil {
			return err
		}
		whileRunning = m.StartNodeRelease(ctx, args)
		if err := workflow.Sleep(ctx, 2*time.Minute); err != nil {
			return err
		}
		afterClose = m.StartNodeRelease(ctx, args)
		return workflow.Sleep(ctx, 2*time.Minute)
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("first start returned error: %v", err)
	}
	if !errors.Is(whileRunning, ErrReleaseOpen) {
		t.Fatalf("start while running = %v, want ErrReleaseOpen", whileRunning)
	}
	if afterClose != nil {
		t.Fatalf("start after close = %v, want none", afterClose)
	}
	if wantCalls := []string{"delete inst-1"}; !slices.Equal(provider.release.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", provider.release.calls, wantCalls)
	}
}

func runReleaseNodes(t *testing.T, provider *mockNicoProvider, instanceIDs []string, outcome string, machineIDs map[string]string) (*ReleaseNodesResult, error) {
	t.Helper()
	m := releaseModule(provider)
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(m.ReleaseNodeWorkflow, workflow.RegisterOptions{Name: ReleaseNodeWorkflowName})
	env.ExecuteWorkflow(m.releaseNodes, instanceIDs, "dh1", outcome, machineIDs)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var result ReleaseNodesResult
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("decode workflow result: %v", err)
	}
	return &result, nil
}

// One instance's failure is reported in its row and the others still release.
func TestReleaseNodesReportsEachInstance(t *testing.T) {
	unlabeled := screeningInstance("inst-2", "fm2")
	unlabeled.Labels = nil
	provider := releaseProvider(screeningInstance("inst-1", "fm1"), unlabeled, screeningInstance("inst-3", "fm3"))

	result, err := runReleaseNodes(t, provider, []string{"inst-1", "inst-2", "inst-3"}, ReleaseOutcomeFailed, nil)
	if err != nil {
		t.Fatalf("release_nodes returned error: %v", err)
	}
	if result.Succeeded != 2 || result.Failed != 1 || len(result.Nodes) != 3 {
		t.Fatalf("result = %+v, want two released and one failed", result)
	}
	for i, want := range []struct{ instanceID, machineID, status string }{
		{"inst-1", "fm1", "released"},
		{"inst-2", "", "failed"},
		{"inst-3", "fm3", "released"},
	} {
		got := result.Nodes[i]
		if got.InstanceID != want.instanceID || got.MachineID != want.machineID || got.Status != want.status {
			t.Fatalf("nodes[%d] = %+v, want %+v", i, *got, want)
		}
		if got.WorkflowID != releaseWorkflowIDPrefix+want.instanceID {
			t.Fatalf("nodes[%d] workflow ID = %q, want %q", i, got.WorkflowID, releaseWorkflowIDPrefix+want.instanceID)
		}
		if released := want.status == "released"; got.RepairRequested != released || (got.Error == "") != released {
			t.Fatalf("nodes[%d] = %+v, want a repair request only on a released instance and an error only on a failed one", i, *got)
		}
	}
}

// A failed release whose instance is gone raises the repair request on the
// machine the caller names.
func TestReleaseNodesPassesTheMachineOfAGoneInstance(t *testing.T) {
	provider := releaseProviderWithIdleMachine("fm1")
	result, err := runReleaseNodes(t, provider, []string{"inst-1"}, ReleaseOutcomeFailed, map[string]string{"inst-1": "fm1"})
	if err != nil {
		t.Fatalf("release_nodes returned error: %v", err)
	}
	if got := result.Nodes[0]; got.Status != "released" || got.MachineID != "fm1" || !got.RepairRequested {
		t.Fatalf("nodes[0] = %+v, want a repair request on fm1", *got)
	}
}

func TestReleaseNodesValidatesInput(t *testing.T) {
	tests := []struct {
		name        string
		instanceIDs []string
		outcome     string
		machineIDs  map[string]string
		wantErr     string
	}{
		{
			name: "a machine for an instance that is not listed", instanceIDs: []string{"inst-1"}, outcome: ReleaseOutcomeFailed,
			machineIDs: map[string]string{"inst-2": "fm2"}, wantErr: "not in instance_ids",
		},
		{name: "no instances", outcome: ReleaseOutcomePassed, wantErr: "must not be empty"},
		{name: "a repeated instance", instanceIDs: []string{"inst-1", "inst-1"}, outcome: ReleaseOutcomePassed, wantErr: "must not contain duplicates"},
		{name: "an unknown outcome", instanceIDs: []string{"inst-1"}, outcome: "maybe", wantErr: "outcome must be"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := releaseProvider(screeningInstance("inst-1", "fm1"))
			_, err := runReleaseNodes(t, provider, tt.instanceIDs, tt.outcome, tt.machineIDs)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
			}
			if len(provider.release.calls) != 0 {
				t.Fatalf("calls = %v, want none", provider.release.calls)
			}
		})
	}
}

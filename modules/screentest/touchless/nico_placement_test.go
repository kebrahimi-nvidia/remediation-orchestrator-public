// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

func TestNicoQuiesceAndResumeAreNoOps(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{claimedFixture("S1", "n1", nico.InstanceStatusReady)}}
	starter := &fakeReleaseStarter{}
	placement := testNicoPlacement(api, starter, scopedAll())
	quiesced, err := placement.QuiesceNodes(nil, []string{"n1"}, "reason")
	if err != nil || len(quiesced.Succeeded) != 1 || len(quiesced.Rejected)+len(quiesced.Missing) != 0 {
		t.Errorf("QuiesceNodes = %+v, %v, want success", quiesced, err)
	}
	resumed, err := placement.ResumeNodes(nil, []string{"n1"})
	if err != nil || len(resumed.Succeeded) != 1 {
		t.Errorf("ResumeNodes = %+v, %v, want success", resumed, err)
	}
	owned, err := placement.EngineQuiescedNodes(nil, []string{"n1"})
	if err != nil || len(owned) != 0 {
		t.Errorf("EngineQuiescedNodes = %v, %v, want none", owned, err)
	}
	if len(api.reads) != 0 || len(starter.started) != 0 {
		t.Errorf("reads = %v, starts = %v, want no effect and no read", api.reads, starter.started)
	}
}

func TestNicoRefusesAMoveIntoTheTestingRole(t *testing.T) {
	t.Parallel()
	starter := &fakeReleaseStarter{}
	placement := testNicoPlacement(&fakeNicoAPI{nodes: []pipeline.ClaimedNode{claimedFixture("S1", "n1", nico.InstanceStatusReady)}}, starter, scopedAll())
	results := placement.MoveGroups(nil, []moveRequest{{Hostnames: []string{"n1"}, ToRole: "screening"}, {Hostnames: []string{"n1"}, ToRole: "ghost"}})
	if results[0].Err == nil || !strings.Contains(results[0].Err.Error(), "screening") || !strings.Contains(results[0].Err.Error(), "only by release") {
		t.Errorf("move into the testing role error = %v, want a refusal naming the role", results[0].Err)
	}
	if results[1].Err == nil || !strings.Contains(results[1].Err.Error(), "ghost") {
		t.Errorf("move to an undeclared role error = %v, want it named", results[1].Err)
	}
	if len(starter.started) != 0 {
		t.Errorf("starts = %v, want none", starter.started)
	}
}

// graduation starts one release per node under the node's own hold, and a
// repeat within the attempt starts nothing more
func TestNicoReleaseStartsOncePerNodeWithItsInstance(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{
		claimedFixture("S1", "n1", nico.InstanceStatusReady), claimedFixture("S2", "n2", nico.InstanceStatusReady),
	}}
	starter := &fakeReleaseStarter{}
	placement := testNicoPlacement(api, starter, scopedAll())
	requests := []moveRequest{{Hostnames: []string{"n2", "n1"}, ToRole: "healthy"}}

	results := placement.MoveGroups(nil, requests)
	if results[0].Err != nil || strings.Join(results[0].Outcome.Succeeded, ",") != "n1,n2" {
		t.Fatalf("MoveGroups = %+v, want both nodes delivered", results[0])
	}
	want := []pipeline.NodeRelease{
		{DataHall: "dh1", InstanceID: "inst-S1", MachineID: "machine-S1", Outcome: pipeline.ReleaseOutcomePassed},
		{DataHall: "dh1", InstanceID: "inst-S2", MachineID: "machine-S2", Outcome: pipeline.ReleaseOutcomePassed},
	}
	if len(starter.started) != 2 || starter.started[0] != want[0] || starter.started[1] != want[1] {
		t.Fatalf("starts = %+v, want %+v", starter.started, want)
	}

	if results = placement.MoveGroups(nil, requests); results[0].Err != nil || len(results[0].Outcome.Succeeded) != 2 || len(starter.started) != 2 {
		t.Errorf("repeat = %+v with %d starts, want delivered as a no-op", results[0], len(starter.started))
	}

	starter.close("inst-S1")
	placement.MoveGroups(nil, requests)
	if len(starter.started) != 3 || starter.started[2].InstanceID != "inst-S1" {
		t.Errorf("starts = %+v, want a new run for n1 alone once its release closed", starter.started)
	}
}

// a move into the failure release role starts a release that asks for repair
func TestNicoReleaseIntoTheRepairRoleCarriesTheFailedOutcome(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{claimedFixture("S1", "n1", nico.InstanceStatusReady)}}
	starter := &fakeReleaseStarter{}
	results := testNicoPlacement(api, starter, scopedAll()).MoveGroups(nil, []moveRequest{{Hostnames: []string{"n1"}, ToRole: "failed"}})
	if results[0].Err != nil || strings.Join(results[0].Outcome.Succeeded, ",") != "n1" {
		t.Fatalf("MoveGroups = %+v, want n1 delivered", results[0])
	}
	want := pipeline.NodeRelease{DataHall: "dh1", InstanceID: "inst-S1", MachineID: "machine-S1", Outcome: pipeline.ReleaseOutcomeFailed}
	if len(starter.started) != 1 || starter.started[0] != want {
		t.Errorf("starts = %+v, want %+v", starter.started, want)
	}
}

func TestNicoReleaseRefusesPerNode(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{claimedFixture("S1", "n1", nico.InstanceStatusReady)}}
	starter := &fakeReleaseStarter{}
	outcome := testNicoPlacement(api, starter, scopedAll()).MoveGroups(nil, []moveRequest{{Hostnames: []string{"n1", "n3"}, ToRole: "healthy"}})[0].Outcome
	if strings.Join(outcome.Succeeded, ",") != "n1" || len(outcome.Rejected) != 0 || strings.Join(outcome.Missing, ",") != "n3" {
		t.Errorf("outcome = %+v, want n1 delivered and n3 missing", outcome)
	}

	failing := &fakeReleaseStarter{err: errors.New("start refused")}
	outcome = testNicoPlacement(api, failing, scopedAll()).MoveGroups(nil, []moveRequest{{Hostnames: []string{"n1"}, ToRole: "healthy"}})[0].Outcome
	if strings.Join(outcome.Rejected, ",") != "n1" || outcome.Reasons["n1"] != "start refused" {
		t.Errorf("outcome = %+v, want the start failure carried per node", outcome)
	}
}

func TestNicoNodesInRolesHonorsEligibility(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{
		claimedFixture("S1", "gpu-1", nico.InstanceStatusReady), claimedFixture("S2", "gpu-2", nico.InstanceStatusReady),
	}}
	tests := []struct {
		name  string
		scope eligibleNodes
		want  string
		reads int
	}{
		{"unscoped reads nothing", eligibleNodes{kind: eligibleNone}, "", 0},
		{"all", eligibleNodes{kind: eligibleAll}, "gpu-1,gpu-2", 1},
		{"exact names", eligibleNodes{kind: eligibleNamed, names: []string{"gpu-2"}, exactNames: true}, "gpu-2", 1},
		{"substring", eligibleNodes{kind: eligibleNamed, names: []string{"gpu-1"}}, "gpu-1", 1},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			local := &fakeNicoAPI{nodes: api.nodes}
			read, err := testNicoPlacement(local, &fakeReleaseStarter{}, fixedEligibility{scope: tc.scope}).NodesInRoles(nil, []string{"screening", "healthy"}, nil, placementFresh)
			if err != nil || strings.Join(read.byRole["screening"], ",") != tc.want || len(read.byRole["healthy"]) != 0 {
				t.Errorf("read = %+v, %v, want screening %q and no occupants of the release role", read, err, tc.want)
			}
			if len(local.reads) != tc.reads {
				t.Errorf("reads = %d, want %d", len(local.reads), tc.reads)
			}
		})
	}
}

func TestNicoVerifyRoleContractNeedsTheHallListing(t *testing.T) {
	t.Parallel()
	err := testNicoPlacement(&fakeNicoAPI{err: errors.New("unknown data hall")}, &fakeReleaseStarter{}, scopedAll()).VerifyRoleContract(nil, []string{"screening"})
	if err == nil || !strings.Contains(err.Error(), "unknown data hall") || !strings.Contains(err.Error(), "dh1") {
		t.Errorf("error = %v, want the hall and the cause named", err)
	}
	if err := testNicoPlacement(&fakeNicoAPI{}, &fakeReleaseStarter{}, scopedAll()).VerifyRoleContract(nil, []string{"ghost"}); err == nil {
		t.Error("an undeclared role passed the contract check")
	}
}

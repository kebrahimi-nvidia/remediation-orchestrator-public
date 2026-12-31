// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package touchless

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

// claimedFixture is one instance the claim workflow marked for the pipeline
func claimedFixture(serial, hostname, status string) pipeline.ClaimedNode {
	return pipeline.ClaimedNode{
		Serial:     serial,
		MachineID:  "machine-" + serial,
		InstanceID: "inst-" + serial,
		Status:     status,
		Hostname:   hostname,
		ClaimID:    "claim-" + serial,
	}
}

// fakeNicoAPI seeds the claimed-instance read of the screentest module fake
type fakeNicoAPI struct {
	*fakeScreentest
	nodes []pipeline.ClaimedNode
	err   error
	// reads records each listing's hall and status so a test can pin one
	// unfiltered read per tick
	reads [][2]string
}

func (f *fakeNicoAPI) ListClaimedNodes(_ workflow.Context, dataHall, status string) ([]pipeline.ClaimedNode, error) {
	f.reads = append(f.reads, [2]string{dataHall, status})
	return f.nodes, f.err
}

type fakeLocations struct {
	locations map[string]topology.NodeLocation
	err       error
	asked     [][]string
}

func (f *fakeLocations) NodeLocations(_ workflow.Context, hostnames []string) (map[string]topology.NodeLocation, error) {
	f.asked = append(f.asked, hostnames)
	return f.locations, f.err
}

// fakeReleaseStarter models the production starter's rule, one workflow per
// instance: a start while the instance's release is open answers
// pipeline.ErrReleaseOpen, and a closed one is startable again
type fakeReleaseStarter struct {
	open    map[string]bool
	started []pipeline.NodeRelease
	err     error
}

func (f *fakeReleaseStarter) StartNodeRelease(_ workflow.Context, req pipeline.NodeRelease) error {
	if f.err != nil {
		return f.err
	}
	if f.open[req.InstanceID] {
		// the production starter wraps the sentinel with the instance
		return fmt.Errorf("release of instance %q: %w", req.InstanceID, pipeline.ErrReleaseOpen)
	}
	if f.open == nil {
		f.open = map[string]bool{}
	}
	f.open[req.InstanceID] = true
	f.started = append(f.started, req)
	return nil
}

func (f *fakeReleaseStarter) close(instanceID string) { delete(f.open, instanceID) }

// nicoBoundBindings is a nico spec's bindings: one testing role bound to the
// hall, a release role for passed nodes, and a release role that asks for
// repair for failed nodes
func nicoBoundBindings() pipelineBindings {
	return pipelineBindings{
		roleBindings:        map[string]string{"screening": "dh1"},
		releaseRoles:        map[string]bool{"healthy": true, "failed": true},
		roleIntakePolicy:    map[string]IntakeState{"healthy": IntakeNone, "failed": IntakeRepairRequest},
		notificationChannel: "#pipeline-alerts",
		maxParallelTests:    defaultMaxParallelTests,
		platform:            nicoBindings{role: "screening", dataHall: "dh1"},
	}
}

func scopedAll() fixedEligibility { return fixedEligibility{scope: eligibleNodes{kind: eligibleAll}} }

func testNicoPlacement(api claimLister, starter nicoReleaseStarter, eligibility EligibleNodesCapability) *nicoPlacement {
	return newNicoPlacement(newNicoPopulation(api, "screening", "dh1"), starter, eligibility, nicoBoundBindings())
}

func TestAssembleNicoWrappedPipelineRefusesWrongPlatform(t *testing.T) {
	t.Parallel()
	_, err := assembleNicoWrappedPipeline(ModuleConfig{Platform: PlatformSlurm}, &fakeReleaseStarter{},
		&fakeScreentest{}, nil, fakeHistoryModule{}, func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err == nil || !strings.Contains(err.Error(), "wrapper set") {
		t.Errorf("error = %v, want the platform mismatch refused by name", err)
	}
}

// the assembled build wires every nico wrapper over one population, so the
// placement and the identity wrapper answer from the same claimed instances
func TestAssembledNicoBuildWiresPlacementAndIdentityOverTheClaims(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{
		fakeScreentest: &fakeScreentest{eligibleFilter: "n[1-2]"},
		nodes: []pipeline.ClaimedNode{
			claimedFixture("S1", "n1", nico.InstanceStatusReady),
			claimedFixture("S2", "n2", nico.InstanceStatusReady),
		},
	}
	module, err := assembleNicoWrappedPipeline(ModuleConfig{Platform: PlatformNico}, &fakeReleaseStarter{},
		api, newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
		func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err != nil {
		t.Fatalf("assembleNicoWrappedPipeline: %v", err)
	}
	spec, err := module.resolveSpec(nicoSpecDict())
	if err != nil {
		t.Fatalf("resolveSpec: %v", err)
	}
	deps, err := module.build(spec, liveScope(t))
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	read, err := deps.Placement.NodesInRoles(nil, []string{"screening"}, nil, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if got := read.byRole["screening"]; !slices.Equal(got, []string{"n1", "n2"}) {
		t.Errorf("screening members = %v, want the claimed hostnames, sorted", got)
	}
	ids, err := deps.Registry.LookupNodeIDs(nil, []string{"n1"})
	if err != nil || ids["n1"] != "S1" {
		t.Errorf("LookupNodeIDs = %v, %v, want n1 mapped to its serial", ids, err)
	}
	if len(api.reads) != 1 {
		t.Errorf("claim reads = %d, want one shared by the placement and the identity wrapper", len(api.reads))
	}
}

// a spec resolved for another platform carries bindings the nico build cannot
// use, and the build refuses it by name
func TestAssembledNicoBuildRefusesNonNicoBindings(t *testing.T) {
	t.Parallel()
	module, err := assembleNicoWrappedPipeline(ModuleConfig{Platform: PlatformNico}, &fakeReleaseStarter{},
		&fakeNicoAPI{fakeScreentest: &fakeScreentest{}}, newCounterMetrics(&fakeMetrics{}), fakeHistoryModule{},
		func(pipelineBindings) (BCMCapability, error) { return AllClearBCM(), nil })
	if err != nil {
		t.Fatalf("assembleNicoWrappedPipeline: %v", err)
	}
	spec, err := parsePipelineSpec(releaseSpec(), PlatformSlurm)
	if err != nil {
		t.Fatalf("parsePipelineSpec: %v", err)
	}
	if _, err = module.build(spec, liveScope(t)); err == nil || !strings.Contains(err.Error(), "needs nico bindings") {
		t.Errorf("build error = %v, want the foreign bindings refused by name", err)
	}
}

// the population is one unfiltered read per tick, shared by every wrapper
func TestPopulationReadsOnceUnfiltered(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{
		claimedFixture("S2", "n2", nico.InstanceStatusReady), claimedFixture("S1", "n1", nico.InstanceStatusError),
	}}
	placement := testNicoPlacement(api, &fakeReleaseStarter{}, scopedAll())
	classifier := newNicoClassifier(placement.population, &fakeLocations{locations: map[string]topology.NodeLocation{"n1": {DomainName: "d"}, "n2": {DomainName: "d"}}})

	read, err := placement.NodesInRoles(nil, []string{"screening"}, nil, placementFresh)
	if err != nil {
		t.Fatalf("NodesInRoles: %v", err)
	}
	if got := strings.Join(read.byRole["screening"], ","); got != "n1,n2" {
		t.Errorf("screening = %s, want every claimed instance, sorted by hostname", got)
	}
	if _, err := classifier.ClassifyNodes(nil, []string{"n1"}, groupingUnitNode); err != nil {
		t.Fatalf("ClassifyNodes: %v", err)
	}
	if err := placement.VerifyRoleContract(nil, []string{"screening"}); err != nil {
		t.Fatalf("VerifyRoleContract: %v", err)
	}
	if len(api.reads) != 1 || api.reads[0] != [2]string{"dh1", ""} {
		t.Errorf("reads = %v, want one unfiltered read of dh1", api.reads)
	}
}

func TestPopulationRefusesAMarkedInstanceItCannotName(t *testing.T) {
	t.Parallel()
	noHostname := claimedFixture("S1", "x", nico.InstanceStatusReady)
	noHostname.Hostname = ""
	tests := []struct {
		name  string
		nodes []pipeline.ClaimedNode
		want  string
	}{
		{"no registry hostname", []pipeline.ClaimedNode{noHostname}, "inst-S1"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := testNicoPlacement(&fakeNicoAPI{nodes: tc.nodes}, &fakeReleaseStarter{}, scopedAll()).NodesInRoles(nil, []string{"screening"}, nil, placementFresh)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want one naming %q", err, tc.want)
			}
		})
	}
}

// identity is the claimed instance's serial, and a hostname outside the
// population is absent, never guessed
func TestNicoIdentityResolvesSerialsFromTheClaim(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{nodes: []pipeline.ClaimedNode{claimedFixture("S1", "n1", nico.InstanceStatusReady)}}
	got, err := newNicoIdentity(newNicoPopulation(api, "screening", "dh1")).LookupNodeIDs(nil, []string{"n1", "ghost"})
	if err != nil || len(got) != 1 || got["n1"] != "S1" {
		t.Errorf("LookupNodeIDs = %v, %v, want n1 mapped to its serial and the rest absent", got, err)
	}
	if len(api.reads) != 1 {
		t.Errorf("reads = %d, want the claim read and no registry read", len(api.reads))
	}
}

func TestNicoPopulationNamesTheRoleAndHallOnAListingRefusal(t *testing.T) {
	t.Parallel()
	api := &fakeNicoAPI{err: errors.New(`unknown data hall "dh1" (configured: dh2)`)}
	err := newNicoPopulation(api, "screening", "dh1").load(nil)
	for _, want := range []string{`"screening"`, `"dh1"`, "unknown data hall"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want it containing %s", err, want)
		}
	}
}

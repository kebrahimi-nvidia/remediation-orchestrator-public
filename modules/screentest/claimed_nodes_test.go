// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
)

// Compile check: the nico module satisfies NicoProvider.
var _ NicoProvider = (*nico.Module)(nil)

// mockNicoProvider serves per-hall instances keyed by hall name; DataHallContexts
// returns the halls in the order given.
type mockNicoProvider struct {
	halls       []*nico.DataHallContext
	nodes       map[string][]*nico.Instance
	err         error
	gotHalls    []string
	gotStatuses []string
	claim       mockNicoClaimCalls
}

func (m *mockNicoProvider) DataHallContexts() []*nico.DataHallContext {
	return m.halls
}

func (m *mockNicoProvider) ListInstancesCtx(_ context.Context, dataHall, status string) ([]*nico.Instance, error) {
	m.gotHalls = append(m.gotHalls, dataHall)
	m.gotStatuses = append(m.gotStatuses, status)
	if m.err != nil {
		return nil, m.err
	}
	return m.nodes[dataHall], nil
}

// The claim-workflow entries are per-test overridable so claim tests can
// script NICo behavior; tests that never claim leave them nil.
type mockNicoClaimCalls struct {
	findMachine func(string) (*nico.GetMachineResult, error)
	getVPC      func(nico.GetVPCArgs) (*nico.GetVPCResult, error)
	resolveOS   func(string) (*nico.OperatingSystem, error)
	create      func(nico.CreateRepairInstanceArgs) (*nico.CreateRepairInstanceResult, error)
	get         func(nico.GetInstanceArgs) (*nico.GetInstanceResult, error)
	// getDelay makes every instance read take this long in workflow time.
	getDelay time.Duration
}

func (m *mockNicoProvider) GetInstance(ctx workflow.Context, args nico.GetInstanceArgs) (*nico.GetInstanceResult, error) {
	if m.claim.getDelay > 0 {
		if err := workflow.Sleep(ctx, m.claim.getDelay); err != nil {
			return nil, err
		}
	}
	return m.claim.get(args)
}

func (m *mockNicoProvider) FindMachine(_ workflow.Context, machineID string) (*nico.GetMachineResult, error) {
	return m.claim.findMachine(machineID)
}

func (m *mockNicoProvider) GetVPC(_ workflow.Context, args nico.GetVPCArgs) (*nico.GetVPCResult, error) {
	return m.claim.getVPC(args)
}

func (m *mockNicoProvider) ResolveScreeningOperatingSystem(_ workflow.Context, dataHall string) (*nico.OperatingSystem, error) {
	return m.claim.resolveOS(dataHall)
}

func (m *mockNicoProvider) CreateRepairInstance(_ workflow.Context, args nico.CreateRepairInstanceArgs) (*nico.CreateRepairInstanceResult, error) {
	return m.claim.create(args)
}

func claimedInstance(serial, hostname string) *nico.Instance {
	instance := &nico.Instance{
		ID:         "i-" + serial,
		Status:     nico.InstanceStatusReady,
		Machine:    &nico.Machine{ID: "m-" + serial, SerialNumber: serial},
		Interfaces: []nico.InstanceInterface{{IPAddresses: []string{"10.0.0.1"}}},
	}
	if hostname != "" {
		instance.Labels = map[string]string{ClaimLabelScreeningClaimID: "claim-" + hostname}
	}
	return instance
}

// A null element in the NICo response is skipped. Any instance whose projection is not fully valid — identity, dialability,
// Ready status, or any claim label missing — is logged and omitted, and the
// listing always asks NICo for Ready instances.
func TestClaimedNodesDropsIncompleteInstances(t *testing.T) {
	broken := []struct {
		reason string
		mutate func(*nico.Instance)
	}{
		{"no Machine relation", func(n *nico.Instance) { n.Machine = nil }},
		{"no machine ID", func(n *nico.Instance) { n.Machine.ID = "" }},
		{"no instance ID", func(n *nico.Instance) { n.ID = "" }},
		{"no overlay IP", func(n *nico.Instance) { n.Interfaces = nil }},
		{"not Ready", func(n *nico.Instance) { n.Status = "Creating" }},
		{"no claim ID label", func(n *nico.Instance) { delete(n.Labels, ClaimLabelScreeningClaimID) }},
		{"whitespace-only claim ID label", func(n *nico.Instance) { n.Labels[ClaimLabelScreeningClaimID] = "  " }},
	}
	nodes := []*nico.Instance{nil, claimedInstance("S3", "node-3")}
	for i, b := range broken {
		node := claimedInstance(fmt.Sprintf("S9%02d", i), fmt.Sprintf("node-9%02d", i))
		b.mutate(node)
		nodes = append(nodes, node)
	}
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{"dh1": nodes},
	}
	m := dsxModule(t, claims)

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Hostname != "node-3" {
		t.Fatalf("claimed = %+v, want only node-3", claimed)
	}
	if len(claims.gotStatuses) != 1 || claims.gotStatuses[0] != nico.InstanceStatusReady {
		t.Fatalf("statuses requested = %v, want only %q", claims.gotStatuses, nico.InstanceStatusReady)
	}
}

func TestProjectClaimedNodePromotesContractLabels(t *testing.T) {
	instance := claimedInstance("S1", "node-1")
	instance.Labels["unrelated"] = "dropped"
	instance.Labels[ClaimLabelScreeningClaimID] = " claim-node-1 "
	got := projectClaimedNode(instance, "dh7")
	if got.ClaimID != "claim-node-1" {
		t.Fatalf("projection = %+v, want the claim label promoted to a trimmed field", got)
	}
	if got.MachineID != "m-S1" || got.InstanceID != "i-S1" || got.DataHall != "dh7" || got.OverlayIP.String() != "10.0.0.1" {
		t.Fatalf("projection = %+v, want live identity from the instance and the listing hall stamped", got)
	}
	if got.Hostname != "" || got.Serial != "" {
		t.Fatalf("hostname = %q, serial = %q, want both empty: identity comes from the registry, never from NICo", got.Hostname, got.Serial)
	}
}

// The listing keeps an instance with the claim ID label. An instance with no
// claim label is not screening's.
func TestClaimedNodesKeepOnlyScreeningClaims(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithCategories("node-1", "S1", nil)
	registry.AddNodeWithCategories("node-2", "S2", nil)
	manual := claimedInstance("S1", "node-1")
	breakfix := claimedInstance("S2", "node-2")
	breakfix.Labels = map[string]string{"purpose": "repair"}
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{"dh1": {manual, breakfix}},
	}
	m := dsxModule(t, claims)
	m.nodeRegistryProvider = registry

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Hostname != "node-1" || claimed[0].ClaimID != "claim-node-1" {
		t.Fatalf("claimed = %+v, want only the screening claim on node-1", claimed)
	}
}

// Hostname and serial come from the registry row joined by NICo machine ID; a
// machine ID without a current row is dropped, and no NICo field is trusted
// for identity.
func TestClaimedNodesResolveIdentityFromRegistry(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithCategories("node-1", "S1", nil)
	registry.AddNodeWithCategories("node-renamed", "S2", nil) // label says node-2
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {
				claimedInstance("S1", "node-1"),
				claimedInstance("S2", "node-2"), // registry wins
				claimedInstance("S3", "node-3"), // no registry row
			},
		},
	}
	m := &Module{logger: slogt.New(t), nicoProvider: claims, nodeRegistryProvider: registry, claimScopedSelectionEnabled: true}

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 2 || claimed[0].Hostname != "node-1" || claimed[1].Hostname != "node-renamed" {
		t.Fatalf("claimed = %+v, want registry hostnames node-1 and node-renamed", claimed)
	}
	if claimed[0].Serial != "S1" || claimed[1].Serial != "S2" {
		t.Fatalf("claimed = %+v, want registry serials S1 and S2", claimed)
	}
}

// Two current registry nodes with one NICo machine ID must never happen, so
// the listing fails.
func TestClaimedNodesFailsWhenTwoRegistryNodesShareAMachineID(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithIdentifier("node-1", "S1", "m-S1", nil)
	registry.AddNodeWithIdentifier("node-1-swapped", "S1B", "m-S1", nil)
	registry.AddNodeWithCategories("node-2", "S2", nil)
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{"dh1": {
			claimedInstance("S1", "node-1"),
			claimedInstance("S2", "node-2"),
		}},
	}
	m := &Module{logger: slogt.New(t), nicoProvider: claims, nodeRegistryProvider: registry, claimScopedSelectionEnabled: true}

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err == nil {
		t.Fatalf("claimed = %+v, want an error for two nodes with one machine ID", claimed)
	}
	if !strings.Contains(err.Error(), `both carry NICo machine ID "m-S1"`) {
		t.Fatalf("error = %v, want it to name machine ID m-S1", err)
	}
}

// A registry row with no hostname cannot be launched by name, so its claim is
// dropped. One such claim is used so the duplicate hostname check cannot be
// what drops it.
func TestClaimedNodesDropsRegistryRowsWithoutHostname(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithIdentifier("", "S1", "m-S1", nil)
	registry.AddNodeWithCategories("node-3", "S3", nil)
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{"dh1": {
			claimedInstance("S1", "node-1"),
			claimedInstance("S3", "node-3"),
		}},
	}
	m := &Module{logger: slogt.New(t), nicoProvider: claims, nodeRegistryProvider: registry, claimScopedSelectionEnabled: true}

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Hostname != "node-3" {
		t.Fatalf("claimed = %+v, want only node-3; rows with no hostname are dropped", claimed)
	}
}

// An empty status keeps every claimed status and waives the Ready and
// overlay-IP checks, so a consumer can classify nodes mid-repair or still
// converging.
func TestClaimedNodesEmptyStatusKeepsEveryStatus(t *testing.T) {
	repairing := claimedInstance("S2", "node-2")
	repairing.Status = nico.InstanceStatusRepairing
	repairing.Interfaces = nil
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1"), repairing},
		},
	}
	m := dsxModule(t, claims)

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", "")
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 2 || claimed[1].Status != nico.InstanceStatusRepairing {
		t.Fatalf("claimed = %+v, want both nodes including the Repairing one", claimed)
	}
	if len(claims.gotStatuses) != 1 || claims.gotStatuses[0] != "" {
		t.Fatalf("statuses requested = %v, want one unfiltered listing", claims.gotStatuses)
	}
}

// Two instances reporting one machine both resolve to one registry row, so
// they share a hostname and the pair is dropped. The rest survive.
func TestClaimedNodesDropsInstancesSharingAMachine(t *testing.T) {
	second := claimedInstance("S1", "node-1")
	second.ID = "i-S1-second"
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1"), second, claimedInstance("S3", "node-3")},
		},
	}
	m := dsxModule(t, claims)

	claimed, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("claimedNodes returned error: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Serial != "S3" {
		t.Fatalf("claimed = %+v, want only S3 with the shared-serial pair dropped", claimed)
	}
}

// Loading nico alone does not claim-scope a deployment: without the config
// flag, slurm selection stays allowed and claimed-node selection is refused.
func TestClaimScopingRequiresConfigFlag(t *testing.T) {
	m := &Module{logger: slogt.New(t), nicoProvider: &mockNicoProvider{halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}}}}
	if m.claimScoped() {
		t.Fatal("claimScoped() = true with claim_scoped_selection_enabled unset")
	}
	if err := m.validateNodeSelection(&NodeSelectionConfig{SlurmReservation: "res-1"}); err != nil {
		t.Fatalf("slurm selection rejected without the flag: %v", err)
	}
	_, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err == nil || !strings.Contains(err.Error(), "claim_scoped_selection_enabled") {
		t.Fatalf("claimedNodes error = %v, want the config-flag error", err)
	}
}

func TestClaimedNodesRequiresNodeRegistry(t *testing.T) {
	claims := &mockNicoProvider{halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}}, nodes: map[string][]*nico.Instance{}}
	m := &Module{logger: slogt.New(t), nicoProvider: claims, claimScopedSelectionEnabled: true}
	_, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err == nil || !strings.Contains(err.Error(), "node registry") {
		t.Fatalf("claimedNodes error = %v, want missing node registry error", err)
	}
}

// dsxModule builds a claim-scoped module whose registry mirrors the provider's
// claims: one current row per (serial, hostname-label) pair carrying the
// machine's nico identifier, since production identity comes from the registry
// joined on NICo machine ID. The hostname for each row is recovered from the
// fixture's "req-<hostname>" request label, since claimedNode encodes it there
// and instances carry no hostname label.
func dsxModule(t *testing.T, provider *mockNicoProvider) *Module {
	t.Helper()
	registry := newMockNodeRegistryProvider()
	for _, nodes := range provider.nodes {
		for _, node := range nodes {
			if node == nil {
				continue
			}
			hostname := strings.TrimPrefix(node.Labels[ClaimLabelScreeningClaimID], "claim-")
			if hostname != "" && node.Machine != nil && node.Machine.SerialNumber != "" {
				registry.AddNodeWithCategories(hostname, node.Machine.SerialNumber, nil)
			}
		}
	}
	return &Module{logger: slogt.New(t), nicoProvider: provider, nodeRegistryProvider: registry, claimScopedSelectionEnabled: true}
}

func TestFetchCandidateNodesByDataHallSelectsClaimedHostnames(t *testing.T) {
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}, {Name: "dh2", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {
				claimedInstance("S1", "node-1"),
				claimedInstance("S2", "node-2"),
				claimedInstance("S3", ""), // not claimed by the claim workflow
			},
			"dh2": {claimedInstance("S9", "node-9")},
		},
	}
	sta := &screentestActivities{module: dsxModule(t, claims)}

	result, err := sta.fetchCandidateNodesByDataHall(context.Background(), &NodeSelectionConfig{DataHall: "dh1"})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByDataHall returned error: %v", err)
	}
	if len(result.Nodes) != 2 || result.Nodes[0] != "node-1" || result.Nodes[1] != "node-2" {
		t.Fatalf("nodes = %v, want [node-1 node-2]", result.Nodes)
	}
	if len(claims.gotHalls) != 1 || claims.gotHalls[0] != "dh1" {
		t.Fatalf("halls queried = %v, want only dh1", claims.gotHalls)
	}
}

// An empty hall is not an error: there is just nothing to test.
func TestFetchCandidateNodesByDataHallEmptyHall(t *testing.T) {
	claims := &mockNicoProvider{halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}}, nodes: map[string][]*nico.Instance{}}
	sta := &screentestActivities{module: dsxModule(t, claims)}
	result, err := sta.fetchCandidateNodesByDataHall(context.Background(), &NodeSelectionConfig{DataHall: "dh1"})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByDataHall returned error: %v", err)
	}
	if len(result.Nodes) != 0 {
		t.Fatalf("nodes = %v, want none", result.Nodes)
	}
}

// Zero claims on a claim-scoped deployment selects nothing; it must not fall
// back to an unfiltered registry query.
func TestFetchCandidateNodesByCategoryEmptyClaims(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithCategories("node-1", "S1", []string{"gpu"})
	claims := &mockNicoProvider{halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}}, nodes: map[string][]*nico.Instance{}}
	sta := &screentestActivities{module: &Module{
		logger:                      slogt.New(t),
		nicoProvider:                claims,
		claimScopedSelectionEnabled: true,
		nodeRegistryProvider:        registry,
		categorySelectionEnabled:    true,
	}}
	result, err := sta.fetchCandidateNodesByCategory(context.Background(), &NodeSelectionConfig{Categories: []string{"gpu"}})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByCategory returned error: %v", err)
	}
	if len(result.Nodes) != 0 {
		t.Fatalf("nodes = %v, want none", result.Nodes)
	}
}

func TestClaimedNodesRequiresNico(t *testing.T) {
	m := &Module{}
	_, err := m.getClaimedNodes(context.Background(), "dh1", nico.InstanceStatusReady)
	if err == nil || !strings.Contains(err.Error(), "nico") {
		t.Fatalf("claimedNodes error = %v, want missing nico module error", err)
	}
}

func TestClaimedNodesEmptyHallSweepsRESTHalls(t *testing.T) {
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{
			{Name: "dh1", RESTEnabled: true},
			{Name: "grpc-only", GRPCEnabled: true},
			{Name: "dh2", RESTEnabled: true, GRPCEnabled: true},
		},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1")},
			"dh2": {claimedInstance("S2", "node-2")},
		},
	}
	m := dsxModule(t, claims)
	claimed, err := m.getClaimedNodes(context.Background(), "", nico.InstanceStatusReady)
	if err != nil {
		t.Fatalf("getClaimedNodes returned error: %v", err)
	}
	if len(claimed) != 2 || claimed[0].Serial != "S1" || claimed[1].Serial != "S2" {
		t.Fatalf("claimed = %+v, want serials [S1 S2]", claimed)
	}
	if len(claims.gotHalls) != 2 || claims.gotHalls[0] != "dh1" || claims.gotHalls[1] != "dh2" {
		t.Fatalf("halls queried = %v, want only REST-capable halls [dh1 dh2]", claims.gotHalls)
	}
	if err := m.validateNodeSelection(&NodeSelectionConfig{DataHall: "grpc-only"}); err == nil || !strings.Contains(err.Error(), "REST enabled") {
		t.Fatalf("gRPC-only selection error = %v, want REST capability rejection", err)
	}
}

// Without claim scoping the category path never reads claims and queries the
// registry unfiltered.
func TestFetchCandidateNodesByCategoryUnscopedWithoutFlag(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithCategories("node-1", "S1", []string{"gpu"})
	registry.AddNodeWithCategories("node-2", "S2", []string{"gpu"})
	sta := &screentestActivities{module: &Module{
		logger:                   slogt.New(t),
		nodeRegistryProvider:     registry,
		categorySelectionEnabled: true,
	}}
	result, err := sta.fetchCandidateNodesByCategory(context.Background(), &NodeSelectionConfig{Categories: []string{"gpu"}})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByCategory returned error: %v", err)
	}
	if len(result.Nodes) != 2 {
		t.Fatalf("nodes = %v, want both registry nodes unscoped", result.Nodes)
	}
}

// A claim-scoped category selection pushes the across-halls claimed serials
// into the registry query, so only claimed rows count against the cap.
func TestFetchCandidateNodesByCategoryScopesToClaims(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	registry.AddNodeWithCategories("node-1", "S1", []string{"gpu"})
	registry.AddNodeWithCategories("node-2", "S2", []string{"gpu"})
	registry.AddNodeWithCategories("node-3", "S3", []string{"gpu"}) // not claimed
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}, {Name: "dh2", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1")},
			"dh2": {claimedInstance("S2", "node-2")},
		},
	}
	sta := &screentestActivities{module: &Module{
		logger:                      slogt.New(t),
		nicoProvider:                claims,
		claimScopedSelectionEnabled: true,
		nodeRegistryProvider:        registry,
		categorySelectionEnabled:    true,
	}}

	result, err := sta.fetchCandidateNodesByCategory(context.Background(), &NodeSelectionConfig{Categories: []string{"gpu"}})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByCategory returned error: %v", err)
	}
	if len(result.Nodes) != 2 || result.Nodes[0] != "node-1" || result.Nodes[1] != "node-2" {
		t.Fatalf("nodes = %v, want [node-1 node-2]", result.Nodes)
	}
}

// Explicitly named nodes on a claim-scoped deployment resolve through the node
// registry first and must map to a claimed NICo machine ID; a name the
// registry does not know, a row without a nico identifier, and a known but
// unclaimed machine all fail loudly.
func TestFetchCandidateNodesByHostnamesResolvesFromClaims(t *testing.T) {
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}, {Name: "dh2", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1")},
			"dh2": {claimedInstance("S2", "node-2")},
		},
	}
	module := dsxModule(t, claims)
	registry := module.nodeRegistryProvider.(*mockNodeRegistryProvider)
	registry.AddNodeWithCategories("node-8", "S8", nil)     // known but never claimed
	registry.AddNodeWithIdentifier("node-9", "S9", "", nil) // no nico identifier
	sta := &screentestActivities{module: module}

	result, err := sta.fetchCandidateNodesByHostnames(context.Background(), &NodeSelectionConfig{ExplicitNodes: []string{"node-1", "node-2"}})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByHostnames returned error: %v", err)
	}
	if len(result.Nodes) != 2 {
		t.Fatalf("nodes = %v, want both claimed nodes", result.Nodes)
	}

	for _, unusable := range []string{"node-7", "node-8", "node-9"} {
		_, err = sta.fetchCandidateNodesByHostnames(context.Background(), &NodeSelectionConfig{ExplicitNodes: []string{"node-1", unusable}})
		if err == nil || !strings.Contains(err.Error(), "not in the validated claimed set") || !strings.Contains(err.Error(), unusable) {
			t.Fatalf("error = %v, want %s named as unusable", err, unusable)
		}
	}
}

// stubSlurmProvider fails the test if the slurm path runs at all: on a
// claim-scoped deployment the backstop must reject before any slurm call.
type stubSlurmProvider struct{ t *testing.T }

func (s *stubSlurmProvider) GetNodesCtx(context.Context, slurm.PaginationArgs, slurm.NodeFilters) (*slurm.PaginatedNodes, error) {
	s.t.Fatal("slurm GetNodesCtx called on a claim-scoped deployment")
	return nil, nil
}

func (s *stubSlurmProvider) GetActiveReservationsCtx(context.Context) ([]*slurm.Reservation, error) {
	s.t.Fatal("slurm GetActiveReservationsCtx called on a claim-scoped deployment")
	return nil, nil
}

func TestFetchCandidateNodesFromSlurmRejectedOnClaimScoped(t *testing.T) {
	sta := &screentestActivities{module: &Module{
		nicoProvider:                &mockNicoProvider{},
		claimScopedSelectionEnabled: true,
		slurmProvider:               &stubSlurmProvider{t: t},
	}}
	_, err := sta.fetchCandidateNodes(context.Background(), fetchCandidateNodesArgs{
		Options: ScreenTestOptions{NodeSelection: &NodeSelectionConfig{SlurmReservation: "res-1"}},
	})
	if err == nil || !strings.Contains(err.Error(), "claimed nodes") {
		t.Fatalf("fetchCandidateNodes error = %v, want claim-scoped rejection", err)
	}
}

// Two claims resolving to one registry hostname are ambiguous to launch by:
// both are dropped from the selection, the rest proceed.
func TestClaimedSelectionDropsDuplicateHostnames(t *testing.T) {
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1"), claimedInstance("S2", "node-1"), claimedInstance("S3", "node-3")},
		},
	}
	sta := &screentestActivities{module: dsxModule(t, claims)}
	result, err := sta.fetchCandidateNodesByDataHall(context.Background(), &NodeSelectionConfig{DataHall: "dh1"})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByDataHall returned error: %v", err)
	}
	if len(result.Nodes) != 1 || result.Nodes[0] != "node-3" {
		t.Fatalf("nodes = %v, want only node-3 with the colliding pair dropped", result.Nodes)
	}
}

// The listing activity returns the validated claimed nodes with registry
// hostnames, for the pipeline's hostname-to-overlay-IP mapping at connect time.
func TestListClaimedNodesActivity(t *testing.T) {
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}, {Name: "dh2", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S1", "node-1")},
			"dh2": {claimedInstance("S2", "node-2")},
		},
	}
	sta := &screentestActivities{module: dsxModule(t, claims)}

	result, err := sta.listClaimedNodes(context.Background(), ListClaimedNodesArgs{})
	if err != nil {
		t.Fatalf("listClaimedNodes returned error: %v", err)
	}
	if result.Count != 2 || result.Nodes[0].Hostname != "node-1" || !result.Nodes[0].OverlayIP.IsValid() {
		t.Fatalf("result = %+v, want both claimed nodes with hostnames and overlay IPs", result)
	}

	result, err = sta.listClaimedNodes(context.Background(), ListClaimedNodesArgs{DataHall: "dh2"})
	if err != nil {
		t.Fatalf("listClaimedNodes(dh2) returned error: %v", err)
	}
	if result.Count != 1 || result.Nodes[0].Hostname != "node-2" {
		t.Fatalf("result = %+v, want only dh2's claimed node", result)
	}
}

func TestNodeSelectionConfigValidateDataHallMode(t *testing.T) {
	if err := (&NodeSelectionConfig{DataHall: "dh1"}).Validate(); err != nil {
		t.Fatalf("Validate returned error for data_hall-only selection: %v", err)
	}
	for _, cfg := range []*NodeSelectionConfig{
		{DataHall: "dh1", ExplicitNodes: []string{"node-1"}},
		{DataHall: "dh1", Categories: []string{"gpu"}},
		{DataHall: "dh1", SlurmReservation: "res-1"},
	} {
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "data_hall") {
			t.Fatalf("Validate(%+v) error = %v, want data_hall exclusivity error", cfg, err)
		}
	}
}

func TestValidateNodeSelectionDataHallRules(t *testing.T) {
	dsx := dsxModule(t, &mockNicoProvider{halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}}})
	nonDSX := &Module{}

	// Hall-less selections stay valid everywhere; claim scoping is applied at
	// fetch time, not required up front.
	sel := &NodeSelectionConfig{ExplicitNodes: []string{"node-1"}}
	if err := nonDSX.validateNodeSelection(sel); err != nil {
		t.Fatalf("non-DSX validateNodeSelection returned error: %v", err)
	}
	if err := dsx.validateNodeSelection(sel); err != nil {
		t.Fatalf("DSX validateNodeSelection returned error: %v", err)
	}

	hall := &NodeSelectionConfig{DataHall: "dh1"}
	if err := dsx.validateNodeSelection(hall); err != nil {
		t.Fatalf("DSX validateNodeSelection with data_hall returned error: %v", err)
	}
	if err := nonDSX.validateNodeSelection(hall); err == nil || !strings.Contains(err.Error(), "nico") {
		t.Fatalf("non-DSX validateNodeSelection error = %v, want rejection of data_hall without nico", err)
	}

	hall.DataHall = "dh9"
	if err := dsx.validateNodeSelection(hall); err == nil || !strings.Contains(err.Error(), "not a configured data hall") {
		t.Fatalf("DSX validateNodeSelection with unknown hall error = %v, want membership rejection", err)
	}
}

// Keeps the selection cap honest at scale: more category matches than the cap
// datacenter-wide, but only the claimed subset counts.
func TestFetchCandidateNodesByCategoryClaimScopePastCap(t *testing.T) {
	registry := newMockNodeRegistryProvider()
	for i := 0; i < nodeSelectionPageSize+1; i++ {
		registry.AddNodeWithCategories(fmt.Sprintf("node-%05d", i), fmt.Sprintf("S%05d", i), []string{"gpu"})
	}
	claims := &mockNicoProvider{
		halls: []*nico.DataHallContext{{Name: "dh1", RESTEnabled: true}},
		nodes: map[string][]*nico.Instance{
			"dh1": {claimedInstance("S00003", "node-00003"), claimedInstance(fmt.Sprintf("S%05d", nodeSelectionPageSize), fmt.Sprintf("node-%05d", nodeSelectionPageSize))},
		},
	}
	sta := &screentestActivities{module: &Module{
		logger:                      slogt.New(t),
		nicoProvider:                claims,
		claimScopedSelectionEnabled: true,
		nodeRegistryProvider:        registry,
		categorySelectionEnabled:    true,
	}}

	result, err := sta.fetchCandidateNodesByCategory(context.Background(), &NodeSelectionConfig{Categories: []string{"gpu"}})
	if err != nil {
		t.Fatalf("fetchCandidateNodesByCategory returned error: %v", err)
	}
	if len(result.Nodes) != 2 {
		t.Fatalf("nodes = %v, want the two claimed nodes", result.Nodes)
	}
}

func TestInstanceOverlayIP(t *testing.T) {
	tests := []struct {
		name       string
		interfaces []nico.InstanceInterface
		want       string
	}{
		{"no interfaces", nil, ""},
		{"all malformed", []nico.InstanceInterface{{IPAddresses: []string{"not-an-ip"}}}, ""},
		{"first parseable wins", []nico.InstanceInterface{{IPAddresses: []string{"not-an-ip", "10.0.0.9", "10.0.0.10"}}}, "10.0.0.9"},
		{"secondary VPC interface skipped", []nico.InstanceInterface{
			{VPCID: "vpc-secondary", IPAddresses: []string{"192.168.0.5"}},
			{IPAddresses: []string{"10.0.0.9"}},
		}, "10.0.0.9"},
		{"matching VPC beats explicit-network interface", []nico.InstanceInterface{
			{IPAddresses: []string{"10.0.0.8"}},
			{VPCID: "vpc-breakfix", IPAddresses: []string{"10.0.0.9"}},
		}, "10.0.0.9"},
		{"only secondary VPC addresses", []nico.InstanceInterface{
			{VPCID: "vpc-secondary", IPAddresses: []string{"192.168.0.5"}},
		}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := instanceOverlayIP(&nico.Instance{VPCID: "vpc-breakfix", Interfaces: tt.interfaces})
			if tt.want == "" {
				if got.IsValid() {
					t.Fatalf("OverlayIP = %s, want zero Addr", got)
				}
				return
			}
			if got.String() != tt.want {
				t.Fatalf("OverlayIP = %s, want %s", got, tt.want)
			}
		})
	}
}

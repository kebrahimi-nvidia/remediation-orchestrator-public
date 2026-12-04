// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type retirementReader struct {
	statuses map[string]enums.WorkflowExecutionStatus
	status   enums.WorkflowExecutionStatus
	err      error
	onRead   func()
}

func (r retirementReader) DescribeWorkflowExecution(_ context.Context, id, run string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if r.onRead != nil {
		r.onRead()
	}
	status := r.status
	if override, found := r.statuses[run]; found {
		status = override
	}
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run}, Status: status,
	}}, r.err
}

func TestRetireBreakfixPreservesNewerEpisode(t *testing.T) {
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	base := time.Now().Add(-time.Hour).UTC()
	tags := map[string]string{"machine_id": "original", "source": "repair"}
	original := &NodeHistory{Hostname: "worker-1", WorkflowID: "repair-worker", RunID: "old-run", EventType: ENTERED_BREAKFIX, Tags: tags, OccurredAt: base}
	open := *original
	open.EventType, open.OccurredAt = ASSIGNED_TO_ENGINEER, base.Add(time.Second)
	open.Tags = map[string]string{"ticket": "REVIEW-1", "resolved": "false"}
	newer := *original
	newer.RunID, newer.OccurredAt, newer.Tags = "new-run", base.Add(time.Minute), map[string]string{"machine_id": "replacement"}
	if err = mod.BatchInsert(ctx, []*NodeHistory{original, &open, &newer}); err != nil {
		t.Fatal(err)
	}
	_, entries, err := mod.Query(ctx, QueryConditions{Hostname: original.Hostname, EventTypes: []string{ENTERED_BREAKFIX}, SortBy: "id", SortOrder: "asc"})
	if err != nil || len(entries) != 2 {
		t.Fatalf("entries %v, %v", entries, err)
	}
	entry := entries[0]
	args := retireBreakfixArgs{EntryID: entry.ID, Hostname: entry.Hostname, ExpectedTags: tags, Reason: "Replacement return verified", OwnerWorkflowID: original.WorkflowID, OwnerRunID: original.RunID, WorkflowID: "retirement", RunID: "follow-up", OccurredAt: time.Now().UTC()}
	completed := retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED}
	for _, tc := range []struct {
		name    string
		change  func(*retireBreakfixArgs)
		reader  retirementReader
		want    string
		wantErr bool
	}{
		{name: "unresolved", reader: completed, want: "assignments_pending"},
		{name: "wrong identity", change: func(a *retireBreakfixArgs) { a.ExpectedTags = map[string]string{"machine_id": "replacement"} }, reader: completed, wantErr: true},
		{name: "wrong host", change: func(a *retireBreakfixArgs) { a.Hostname = "worker-2" }, reader: completed, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := args
			if tc.change != nil {
				tc.change(&a)
			}
			got, err := mod.retireBreakfix(ctx, a, tc.reader)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
	// Resolution belongs to the old parent even though the hostname now has another episode.
	closed := open
	closed.Tags = map[string]string{"ticket": "REVIEW-1", "resolved": "true", "status": "CLOSED"}
	closed.OccurredAt = base.Add(2 * time.Second)
	if err := mod.Insert(ctx, &closed); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		reader  retirementReader
		want    string
		wantErr bool
	}{
		{name: "running", reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_RUNNING}, want: "workflow_pending"},
		{name: "failed owner", reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_FAILED}, want: "workflow_pending"},
		{name: "unavailable", reader: retirementReader{err: fmt.Errorf("unavailable")}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mod.retireBreakfix(ctx, args, tc.reader)
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
	other := tenantcontext.WithTenantUUIDInContext(ctx, uuid.NewString())
	if _, err := mod.retireBreakfix(other, args, completed); err == nil {
		t.Fatal("cross-tenant retirement accepted")
	}
	unrelated := args
	unrelated.OwnerRunID = "unrelated-run"
	if _, ownerErr := mod.retireBreakfix(ctx, unrelated, completed); ownerErr == nil {
		t.Fatal("unrelated retiring run accepted")
	}
	inserted := false
	raced := closed
	raced.Tags = map[string]string{"ticket": "REVIEW-2", "resolved": "false"}
	raced.OccurredAt = base.Add(3 * time.Second)
	racingReader := completed
	racingReader.onRead = func() {
		if !inserted {
			inserted = true
			if insertErr := mod.Insert(ctx, &raced); insertErr != nil {
				t.Fatal(insertErr)
			}
		}
	}
	status, raceErr := mod.retireBreakfix(ctx, args, racingReader)
	if raceErr != nil || status != "assignments_pending" {
		t.Fatalf("racing review: %q, %v", status, raceErr)
	}
	raced.Tags = map[string]string{"ticket": "REVIEW-2", "resolved": "true"}
	raced.OccurredAt = base.Add(4 * time.Second)
	if insertErr := mod.Insert(ctx, &raced); insertErr != nil {
		t.Fatal(insertErr)
	}
	var wg sync.WaitGroup
	outcomes := make(chan string, 2)
	failures := make(chan error, 2)
	for range 2 {
		wg.Go(func() { status, err := mod.retireBreakfix(ctx, args, completed); outcomes <- status; failures <- err })
	}
	wg.Wait()
	close(outcomes)
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	counts := map[string]int{}
	for status := range outcomes {
		counts[status]++
	}
	if counts["retired"] != 1 || counts["already_exited"] != 1 {
		t.Fatalf("outcomes %v", counts)
	}
	for _, e := range entries {
		events, err := mod.retirementEvents(ctx, mod.pool, QueryConditions{BreakfixID: e.BreakfixID})
		if err != nil {
			t.Fatal(err)
		}
		exits := 0
		for _, ev := range events {
			if ev.EventType == EXITED_BREAKFIX {
				exits++
				if ev.BreakfixID != entry.BreakfixID || ev.Tags["machine_id"] != "original" || ev.Tags["status"] != "superseded" || ev.OccurredAt.Before(base.Add(time.Minute)) {
					t.Fatalf("wrong exit %+v", ev)
				}
			}
		}
		if (e.ID == entry.ID && exits != 1) || (e.ID != entry.ID && exits != 0) {
			t.Fatalf("entry %d exits %d", e.ID, exits)
		}
	}
}

func TestRetirementAssignmentIdentity(t *testing.T) {
	event := func(kind, ticket, resolved string) *NodeHistory {
		return &NodeHistory{EventType: kind, Tags: map[string]string{"ticket": ticket, "resolved": resolved}}
	}
	for _, tc := range []struct {
		name   string
		events []*NodeHistory
		want   string
	}{
		{"resolved", []*NodeHistory{event(ASSIGNED_TO_ENGINEER, "REVIEW-1", "false"), event(ASSIGNED_TO_ENGINEER, "REVIEW-1", "true")}, ""},
		{"reopened", []*NodeHistory{event(ASSIGNED_TO_ENGINEER, "REVIEW-1", "true"), event(ASSIGNED_TO_ENGINEER, "REVIEW-1", "false")}, "assignments_pending"},
		{"different owner", []*NodeHistory{event(ASSIGNED_TO_PROVIDER, "REVIEW-1", "false"), event(ASSIGNED_TO_ENGINEER, "REVIEW-1", "true")}, "assignments_pending"},
		{"missing ticket", []*NodeHistory{event(ASSIGNED_TO_ENGINEER, "", "true")}, "assignments_pending"},
		{"quarantine", []*NodeHistory{{EventType: QUARANTINE}}, "assignments_pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := retirementReady(tc.events); got != tc.want {
				t.Fatalf("got %q", got)
			}
		})
	}
}

func TestRetirementRunProofFailsClosed(t *testing.T) {
	ctx := t.Context()
	events := []*NodeHistory{{ID: 1, EventType: ENTERED_BREAKFIX, WorkflowID: "repair", RunID: "original"}}
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		reader  retirementReader
		events  []*NodeHistory
		want    bool
		wantErr bool
	}{
		{name: "completed", ctx: ctx, reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED}, events: events, want: true},
		{name: "inherited terminated entry", ctx: ctx, reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, statuses: map[string]enums.WorkflowExecutionStatus{"inherited": enums.WORKFLOW_EXECUTION_STATUS_TERMINATED}}, events: []*NodeHistory{{ID: 1, EventType: ENTERED_BREAKFIX, WorkflowID: "repair", RunID: "inherited"}}, want: true},
		{name: "continued", ctx: ctx, reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW}, events: events},
		{name: "unknown", ctx: ctx, reader: retirementReader{}, events: events},
		{name: "wrong tenant", ctx: tenantcontext.WithTenantUUIDInContext(ctx, uuid.NewString()), reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED}, events: events, wantErr: true},
		{name: "missing run", ctx: ctx, reader: retirementReader{status: enums.WORKFLOW_EXECUTION_STATUS_COMPLETED}, events: []*NodeHistory{{EventType: ASSIGNED_TO_ENGINEER, WorkflowID: "repair"}}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := retirementRunsCompleted(tc.ctx, tc.reader, tc.events, "repair", "original")
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("got %v, %v", got, err)
			}
		})
	}
}

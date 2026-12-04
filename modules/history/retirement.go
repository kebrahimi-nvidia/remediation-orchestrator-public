// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

type retireBreakfixArgs struct {
	EntryID         int
	OwnerWorkflowID string
	OwnerRunID      string
	Hostname        string
	ExpectedTags    map[string]string
	Reason          string
	WorkflowID      string
	RunID           string
	OccurredAt      time.Time
}

type retireBreakfixResult struct {
	Status string
}

type retirementWorkflowReader interface {
	DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

func (mod *Module) activityRetireBreakfix(ctx context.Context, args retireBreakfixArgs) (*retireBreakfixResult, error) {
	result, err := mod.retireBreakfix(ctx, args, activity.GetClient(ctx))
	if err != nil {
		return nil, err
	}
	return &retireBreakfixResult{Status: result}, nil
}

// lockHistoryHostnames orders appends with retirement's final evidence check.
// One ordered lock query also avoids per-host round trips in large batches.
func lockHistoryHostnames(ctx context.Context, pg postgresOperator, hostnames []string) error {
	_, err := pg.Exec(ctx, `SELECT pg_advisory_xact_lock(lock_key) FROM (
        SELECT DISTINCT hashtextextended(@tenant_uuid || ':' || hostname, 0) AS lock_key
        FROM unnest(@hostnames::text[]) AS hostname ORDER BY lock_key
    ) locks`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID).String(), "hostnames": hostnames,
	})
	return err
}

func (mod *Module) retirementEvents(ctx context.Context, pg postgresOperator, filter QueryConditions) ([]*NodeHistory, error) {
	filter.SortBy, filter.SortOrder = "occurred_at", "asc"
	selectSQL, whereSQL, orderSQL, _, args := filter.prepareSQL(tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID))
	rows, err := pg.Query(ctx, selectSQL+" FROM node_history "+whereSQL+orderSQL+", id ASC", args)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
}

func retirementReady(events []*NodeHistory) string {
	for _, ev := range events {
		if ev.EventType == EXITED_BREAKFIX {
			return "already_exited"
		}
	}
	pending := map[string]bool{}
	for _, ev := range events {
		if ev.EventType == QUARANTINE {
			return "assignments_pending"
		}
		if !ev.IsAssignmentEvent() {
			continue
		}
		key := ev.EventType + ":" + ev.Tags["ticket"]
		// An assignment without a ticket has no unambiguous resolution receipt.
		if ev.Tags["ticket"] == "" {
			return "assignments_pending"
		}
		pending[key] = !strings.EqualFold(ev.Tags["resolved"], "true") && (ev.Tags["resolved"] != "" || !strings.EqualFold(ev.Tags["status"], "CLOSED"))
	}
	for _, unresolved := range pending {
		if unresolved {
			return "assignments_pending"
		}
	}
	return ""
}

func retirementRunsCompleted(ctx context.Context, reader retirementWorkflowReader, events []*NodeHistory, ownerWorkflowID, ownerRunID string) (bool, error) {
	if len(events) > 10000 {
		return false, fmt.Errorf("retirement episode exceeds event bound")
	}
	events = append(slices.Clone(events), &NodeHistory{EventType: ENTERED_BREAKFIX, WorkflowID: ownerWorkflowID, RunID: ownerRunID})
	seen := map[[2]string]bool{}
	for _, ev := range events {
		if ev.EventType != ENTERED_BREAKFIX && !ev.IsAssignmentEvent() && ev.EventType != AUTOMATED_REMEDIATION && ev.EventType != VALIDATION {
			continue
		}
		key := [2]string{ev.WorkflowID, ev.RunID}
		if seen[key] {
			continue
		}
		seen[key] = true
		if len(seen) > 100 {
			return false, fmt.Errorf("retirement episode exceeds owning run bound")
		}
		if key[0] == "" || key[1] == "" {
			return false, fmt.Errorf("history event %d lacks an exact owning run", ev.ID)
		}
		description, err := reader.DescribeWorkflowExecution(ctx, key[0], key[1])
		if err != nil {
			return false, fmt.Errorf("describe owning run: %w", err)
		}
		info := description.GetWorkflowExecutionInfo()
		if info == nil || info.GetExecution().GetWorkflowId() != key[0] || info.GetExecution().GetRunId() != key[1] ||
			!core.WorkflowExecutionMatchesTenant(info, tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)) {
			return false, fmt.Errorf("owning run identity or tenant does not match event %d", ev.ID)
		}
		if key == [2]string{ownerWorkflowID, ownerRunID} {
			if info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				return false, nil
			}
		} else {
			switch info.GetStatus() {
			case enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, enums.WORKFLOW_EXECUTION_STATUS_FAILED, enums.WORKFLOW_EXECUTION_STATUS_CANCELED, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED, enums.WORKFLOW_EXECUTION_STATUS_TIMED_OUT:
			default:
				return false, nil
			}
		}
	}
	return true, nil
}

func (mod *Module) retireBreakfix(ctx context.Context, args retireBreakfixArgs, reader retirementWorkflowReader) (string, error) {
	if args.EntryID <= 0 || args.Hostname == "" || len(args.ExpectedTags) == 0 || args.OwnerWorkflowID == "" || args.OwnerRunID == "" || args.WorkflowID == "" || args.RunID == "" || strings.TrimSpace(args.Reason) == "" || args.OccurredAt.IsZero() {
		return "", fmt.Errorf("retirement requires an exact entry, hostname, identity tags, reason and timestamp")
	}
	entries, err := mod.retirementEvents(ctx, mod.pool, QueryConditions{ID: args.EntryID})
	if err != nil {
		return "", err
	}
	if len(entries) != 1 || entries[0].EventType != ENTERED_BREAKFIX || entries[0].Hostname != args.Hostname || entries[0].BreakfixID <= 0 {
		return "", fmt.Errorf("retirement entry does not match")
	}
	entry := entries[0]
	for key, value := range args.ExpectedTags {
		if key == "" || value == "" || entry.Tags[key] != value {
			return "", fmt.Errorf("retirement identity tag %q does not match", key)
		}
	}
	events, err := mod.retirementEvents(ctx, mod.pool, QueryConditions{BreakfixID: entry.BreakfixID})
	if err != nil {
		return "", err
	}
	if status := retirementReady(events); status != "" {
		return status, nil
	}
	if !slices.ContainsFunc(events, func(ev *NodeHistory) bool {
		return ev.WorkflowID == args.OwnerWorkflowID && ev.RunID == args.OwnerRunID
	}) {
		return "", fmt.Errorf("retiring run has no event in the pinned episode")
	}
	complete, err := retirementRunsCompleted(ctx, reader, events, args.OwnerWorkflowID, args.OwnerRunID)
	if err != nil {
		return "", err
	}
	if !complete {
		return "workflow_pending", nil
	}

	tx, err := mod.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	if err = lockHistoryHostnames(ctx, tx, []string{args.Hostname}); err != nil {
		return "", err
	}
	// Serializes retirement attempts for this entry without locking a newer episode.
	var lockedID int
	err = tx.QueryRow(ctx, `SELECT id FROM node_history WHERE id=@id AND tenant_uuid=@tenant_uuid FOR UPDATE`, pgx.NamedArgs{
		"id": args.EntryID, "tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}).Scan(&lockedID)
	if err != nil {
		return "", err
	}
	current, err := mod.retirementEvents(ctx, tx, QueryConditions{BreakfixID: entry.BreakfixID})
	if err != nil {
		return "", err
	}
	if status := retirementReady(current); status != "" {
		return status, nil
	}
	if !slices.EqualFunc(events, current, func(a, b *NodeHistory) bool {
		return a.ID == b.ID && a.Hostname == b.Hostname && a.WorkflowID == b.WorkflowID && a.RunID == b.RunID && a.EventType == b.EventType && a.OccurredAt.Equal(b.OccurredAt) && maps.Equal(a.Tags, b.Tags)
	}) {
		return "history_changed", nil
	}
	if args.OccurredAt.Before(current[len(current)-1].OccurredAt) {
		return "history_changed", nil
	}
	exit := *entry
	exit.ID, exit.CreatedAt, exit.OccurredAt = 0, time.Time{}, args.OccurredAt
	exit.EventType, exit.WorkflowID, exit.RunID = EXITED_BREAKFIX, args.WorkflowID, args.RunID
	exit.Tags = maps.Clone(entry.Tags)
	exit.Tags["status"], exit.Tags["reason"] = "superseded", args.Reason
	if err := mod.insert(ctx, tx, &exit, &entry.BreakfixID); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return "retired", nil
}

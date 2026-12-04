// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Module (node history module) maintains a timeseries of events for each node.
type Module struct {
	pool                 *pgxpool.Pool
	uiBasePath           string
	fn                   activityFuncs
	logger               *slog.Logger
	config               *ModuleConfig
	ticketPrefixURLMap   map[string]TicketSettings
	meter                metric.Meter
	historyEventsCounter metric.Int64Counter
}

func NewModule(mc *ModuleConfig, temporalUIBasePath string, pool *pgxpool.Pool, temporalWorker worker.Worker, logger *slog.Logger) (*Module, error) {
	mod := &Module{
		pool:               pool,
		uiBasePath:         temporalUIBasePath,
		logger:             logger,
		config:             mc,
		ticketPrefixURLMap: getTicketPrefixURLMap(mc),
	}
	mod.registerActivities(temporalWorker)

	// Initialize OTEL meter and define counter for history events
	mod.meter = otel.GetMeterProvider().Meter(
		"maestro-history-metrics",
		metric.WithInstrumentationVersion("1.0.0"),
	)
	counter, err := mod.meter.Int64Counter(
		"maestro_history_events_total",
		metric.WithDescription("Total number of history events recorded by event type"),
	)
	if err != nil {
		logger.Warn("Failed to define history events counter", "error", err)
	} else {
		mod.historyEventsCounter = counter
	}

	return mod, nil
}

func (mod *Module) Doc() string {
	return "This module is used to record node history."
}

// RegisterUI implements the tenant.UIRegistrar interface.
func (mod *Module) RegisterUI() *tenant.ModuleUI {
	return &tenant.ModuleUI{
		ModuleName: "history",
		NavItems: []tenant.NavItem{
			{
				ID:    tenant.NavGroupBreakFix,
				Label: tenant.NavGroupBreakFixLabel,
				Order: tenant.NavGroupBreakFixOrder,
				Children: []tenant.NavItem{
					{ID: "history-events", Label: "History Events", Path: "/history", Order: 30},
					{ID: "history-analytics", Label: "History Analytics", Path: "/history/analytics", Order: 40},
				},
			},
		},
	}
}

func (mod *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A node history record.", &NodeHistory{}),
	}
}

// GetTicketPrefixURLMap returns the ticket prefix to URL mapping for generating ticket links
func (mod *Module) GetTicketPrefixURLMap() map[string]TicketSettings {
	return mod.ticketPrefixURLMap
}

func (mod *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	return scriptrt.StarDict{
		"record_v2": scriptrt.MakeStarFn(
			"Records a node history event.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "The cluster ID the node belongs to."},
				{Name: "hostname", Doc: "The hostname."},
				{Name: "state", Doc: "The state of the node to record."},
				{Name: "occurred_at", Doc: "The time to record the event at.", Optional: true, Default: ""},
				{Name: "tags", Doc: "A dictionary of tags to record with the event.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, clusterID string, hostname string, state string, occurredAtStr string, tags map[string]string) error {
				if err := ValidateEventType(state); err != nil {
					return err
				}
				occurredAt, err := parseDateOrNow(occurredAtStr, workflow.Now(ctx))
				if err != nil {
					return fmt.Errorf("failed to parse date '%s': %w", occurredAtStr, err)
				}
				workflowInfo := workflow.GetInfo(ctx).WorkflowExecution
				_, err = mod.fn.recordHistory(ctx, activityRecordHistoryInputArgs{
					OccurredAt: occurredAt,
					WorkflowID: workflowInfo.ID,
					RunID:      workflowInfo.RunID,
					ClusterID:  clusterID,
					Hostname:   hostname,
					EventType:  state,
					Tags:       tags,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to record node info: %w", err)
				}

				return nil
			},
		),
		"delete": scriptrt.MakeStarFn(
			"Deletes a history record identified by its ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID the history record."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int) error {
				_, err := mod.fn.delete(ctx, activityDeleteInputArgs{
					ID: id,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to delete history: %w", err)
				}
				return nil
			},
		),
		"delete_breakfix": scriptrt.MakeStarFn(
			"Deletes all history records of a breakfix identified by its ID.",
			[]scriptrt.Param{
				{Name: "breakfix_id", Doc: "The ID the breakfix."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, breakfixID int) error {
				_, err := mod.fn.deleteBreakfix(ctx, activityDeleteBreakfixInputArgs{
					BreakfixID: breakfixID,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to delete breakfix: %w", err)
				}
				return nil
			},
		),
		"set_tag_values": scriptrt.MakeStarFn(
			"Sets the values of the specified tags of a history record.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID the history record."},
				{Name: "tags", Doc: "The tags to overwrite."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int, tags map[string]string) error {
				_, err := mod.fn.setTagValues(ctx, activitySetTagValuesInputArgs{
					ID:   id,
					Tags: tags,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to set tag values: %w", err)
				}
				return nil
			},
		),
		"set_occurred_at": scriptrt.MakeStarFn(
			"Updates the occurred at timestamp of the history record identified by its ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID the history record."},
				{Name: "occurred_at", Doc: "The time to set for occcurred at."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int, occurredAtStr string) error {
				occurredAt, err := parseDateOrNow(occurredAtStr, workflow.Now(ctx))
				if err != nil {
					return fmt.Errorf("failed to parse date '%s': %w", occurredAtStr, err)
				}
				_, err = mod.fn.setOccurredAt(ctx, activitySetOccurredAtInputArgs{
					ID:         id,
					OccurredAt: occurredAt,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to set occurred at: %w", err)
				}
				return nil
			},
		),
		"set_breakfix_id": scriptrt.MakeStarFn(
			"Updates the breakfix ID of the history record identified by its ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID the history record."},
				{Name: "breakfix_id", Doc: "The ID of the breakfix to set for the record."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int, breakfixID int) error {
				_, err := mod.fn.setBreakfixID(ctx, activitySetBreakfixIDInputArgs{
					ID:         id,
					BreakfixID: breakfixID,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to set breakfix ID: %w", err)
				}
				return nil
			},
		),
		"set_cluster_id": scriptrt.MakeStarFn(
			"Updates the cluster ID of the history record identified by its ID.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID the history record."},
				{Name: "cluster_id", Doc: "The cluster ID to set for the record."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int, clusterID string) error {
				_, err := mod.fn.setClusterID(ctx, activitySetClusterIDInputArgs{
					ID:        id,
					ClusterID: clusterID,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to set cluster ID: %w", err)
				}
				return nil
			},
		),
		"retire_breakfix": scriptrt.MakeStarFn(
			"Append an administrative exit to an exact episode after its assignments resolve and the retiring run completes and all recorded owning runs stop. Does not resolve assignments or verify replacement hardware. The caller must verify the replacement return. Retries return already_exited without another write. Late assignments remain independently reviewable.",
			[]scriptrt.Param{
				{Name: "entry_id", Doc: "Exact ENTERED_BREAKFIX event ID."},
				{Name: "hostname", Doc: "Expected hostname."},
				{Name: "owner_workflow_id", Doc: "Exact retiring workflow ID."},
				{Name: "owner_run_id", Doc: "Exact retiring run ID. Must be COMPLETED."},
				{Name: "expected_tags", Doc: "Nonempty identity tags that must match the entry exactly."},
				{Name: "reason", Doc: "Reason and replacement verification reference."},
			},
			[]scriptrt.Return{{Name: "status", Doc: "retired, already_exited, assignments_pending, workflow_pending, or history_changed. Unknown workflow state or invalid identity raises an error."}},
			func(ctx workflow.Context, entryID int, hostname, ownerWorkflowID, ownerRunID string, tags map[string]string, reason string) (string, error) {
				info := workflow.GetInfo(ctx).WorkflowExecution
				result, err := mod.fn.retireBreakfix(ctx, retireBreakfixArgs{EntryID: entryID, Hostname: hostname, OwnerWorkflowID: ownerWorkflowID, OwnerRunID: ownerRunID, ExpectedTags: tags, Reason: reason, WorkflowID: info.ID, RunID: info.RunID, OccurredAt: workflow.Now(ctx)}).Get(ctx)
				if err != nil {
					return "", err
				}
				return result.Status, nil
			},
		),
		"close_breakfix": scriptrt.MakeStarFn(
			"Records events to close all tickets associated with the breakfix, and an exit event.",
			[]scriptrt.Param{
				{Name: "breakfix_id", Doc: "The ID the breakfix to close."},
				{Name: "occurred_at", Doc: "The time to set for occcurred at."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, breakfixID int, occurredAtStr string) error {
				occurredAt, err := parseDateOrNow(occurredAtStr, workflow.Now(ctx))
				if err != nil {
					return fmt.Errorf("failed to parse date '%s': %w", occurredAtStr, err)
				}
				_, err = mod.fn.closeBreakfix(ctx, activityCloseBreakfixInputArgs{
					BreakfixID: breakfixID,
					OccurredAt: occurredAt,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to close breakfix: %w", err)
				}
				return nil
			},
		),
		"close_ticket": scriptrt.MakeStarFn(
			"Records a record history to close the tickets associated with the event history record.",
			[]scriptrt.Param{
				{Name: "id", Doc: "The ID of the history record opening the ticket."},
				{Name: "occurred_at", Doc: "The time to set for occcurred at."},
				{Name: "reason", Doc: "The reason to close the ticket.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, id int, occurredAtStr string, reason string) error {
				occurredAt, err := parseDateOrNow(occurredAtStr, workflow.Now(ctx))
				if err != nil {
					return fmt.Errorf("failed to parse date '%s': %w", occurredAtStr, err)
				}
				_, err = mod.fn.closeTicket(ctx, activityCloseTicketInputArgs{
					ID:         id,
					OccurredAt: occurredAt,
					Reason:     reason,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to close ticket: %w", err)
				}
				return nil
			},
		),
		"check_integrity": scriptrt.MakeStarFn(
			"Checks the integrity of the history records.",
			[]scriptrt.Param{
				// cluster_id could be optional when we deal with multiple clusters
				{Name: "cluster_id", Doc: "The cluster ID to check the integrity of.", Optional: true, Default: ""},
				{Name: "start_time", Doc: "Optional: only check records from this time onwards (RFC3339 format)", Optional: true, Default: ""},
				{Name: "end_time", Doc: "Optional: only check records up to this time (RFC3339 format)", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, clusterID string, startTime string, endTime string) error {
				var parsedStartTime time.Time
				if startTime != "" {
					parsedTime, err := parseDateOrNow(startTime, workflow.Now(ctx))
					if err != nil {
						return fmt.Errorf("failed to parse 'start_time': %w", err)
					}
					parsedStartTime = parsedTime
				}

				var parsedEndTime time.Time
				if endTime != "" {
					parsedTime, err := parseDateOrNow(endTime, workflow.Now(ctx))
					if err != nil {
						return fmt.Errorf("failed to parse 'end_time': %w", err)
					}
					parsedEndTime = parsedTime
				}

				_, err := mod.fn.checkIntegrity(ctx, activityCheckIntegrityInputArgs{
					ClusterID: clusterID,
					From:      parsedStartTime,
					To:        parsedEndTime,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("failed to check integrity: %w", err)
				}
				return nil
			},
		),
		"fix_exited_breakfix_open_tickets": scriptrt.MakeStarFn(
			"Fixes integrity issues of type 'exited_breakfix_with_open_ticket' by closing open tickets with proper cleanup reason.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "The cluster ID to check and fix issues for."},
				{Name: "start_time", Doc: "Optional: only fix issues from this time onwards (RFC3339 format)", Optional: true, Default: ""},
				{Name: "end_time", Doc: "Optional: only fix issues up to this time (RFC3339 format)", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "fixed_count", Doc: "Number of tickets that were fixed."},
			},
			func(ctx workflow.Context, clusterID string, start_time string, end_time string) (int, error) {
				var fromTime time.Time
				if start_time != "" {
					parsedTime, err := parseDateOrNow(start_time, workflow.Now(ctx))
					if err != nil {
						return 0, fmt.Errorf("failed to parse 'start_time': %w", err)
					}
					fromTime = parsedTime
				}

				var toTime time.Time
				if end_time != "" {
					parsedTime, err := parseDateOrNow(end_time, workflow.Now(ctx))
					if err != nil {
						return 0, fmt.Errorf("failed to parse 'end_time': %w", err)
					}
					toTime = parsedTime
				}

				return mod.fixExitedBreakfixOpenTickets(ctx, clusterID, fromTime, toTime)
			},
		),
		"is_broken": scriptrt.MakeStarFn(
			"Checks if a host is in the midst of an open breakfix.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "The cluster ID to check."},
				{Name: "hostname", Doc: "The hostname to check."},
			},
			[]scriptrt.Return{
				{Name: "is_broken", Doc: "Whether the node is broken based on its history."},
			},
			func(ctx workflow.Context, clusterID string, hostname string) (bool, error) {
				isBroken, err := mod.fn.isBroken(ctx, activityIsBrokenInputArgs{
					ClusterID: clusterID,
					Hostname:  hostname,
				}).Get(ctx)
				if err != nil {
					return false, err
				}
				return isBroken.IsBroken, nil
			},
		),
		"current_breakfix_events": scriptrt.MakeStarFn(
			"Returns every event in the hostname's current open breakfix record, ordered by occurred_at then id, both ascending.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "The hostname in the current tenant."},
			},
			[]scriptrt.Return{
				{Name: "events", Doc: "A list of NodeHistory values, or an empty list if no record is open."},
			},
			func(ctx workflow.Context, hostname string) ([]*NodeHistory, error) {
				result, err := mod.fn.currentBreakfixEvents(ctx, activityCurrentBreakfixEventsInputArgs{Hostname: hostname}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return result.Events, nil
			},
		),
		"last_event": scriptrt.MakeStarFn(
			"Gets the last event for a host from its history.",
			[]scriptrt.Param{
				{Name: "cluster_id", Doc: "Cluster ID to check.", Default: ""},
				{Name: "hostname", Doc: "The hostname to check."},
				{Name: "exclude_event_types", Doc: "Optional list of event types to exclude from consideration.", Optional: true, Default: []string{}},
				{Name: "include_event_types", Doc: "Optional list of event types to include in consideration.", Optional: true, Default: []string{}},
				{Name: "tags", Doc: "Optional dictionary of tag key/value filters. Matching is case-insensitive; use % as a wildcard. All entries must match.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The last event for the node, or None if no history exists."},
			},
			func(t *starlark.Thread, clusterID string, hostname string, excludeEventTypes []string, includeEventTypes []string, tags map[string]string) (*NodeHistory, error) {
				if clusterID == "" {
					clusterID = scriptrt.ClusterID(t)
				}
				if err := ValidateEventTypes(includeEventTypes); err != nil {
					return nil, err
				}
				if err := ValidateEventTypes(excludeEventTypes); err != nil {
					return nil, err
				}

				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					lastEvent, err := mod.fn.lastEvent(ctx, activityLastEventInputArgs{
						ClusterID:         clusterID,
						Hostname:          hostname,
						IncludeEventTypes: includeEventTypes,
						ExcludeEventTypes: excludeEventTypes,
						Tags:              tags,
					}).Get(ctx)
					if err != nil {
						return nil, err
					}
					return lastEvent.LastEvent, nil
				} else {
					return nil, fmt.Errorf("last_event must be called from a Temporal workflow")
				}
			},
		),
		// See README
		ENTERED_BREAKFIX:         scriptrt.MakeStarValue("Entered breakfix state", ENTERED_BREAKFIX),
		DIAGNOSED:                scriptrt.MakeStarValue("Diagnosed as bad state", DIAGNOSED),
		ASSIGNED_TO_ENGINEER:     scriptrt.MakeStarValue("Assigned to engineer state", ASSIGNED_TO_ENGINEER),
		ASSIGNED_TO_OPERATOR:     scriptrt.MakeStarValue("Assigned to operator state", ASSIGNED_TO_OPERATOR),
		ASSIGNED_TO_PROVIDER:     scriptrt.MakeStarValue("Assigned to provider state", ASSIGNED_TO_PROVIDER),
		AUTOMATED_REMEDIATION:    scriptrt.MakeStarValue("Automated remediation state", AUTOMATED_REMEDIATION),
		VALIDATION:               scriptrt.MakeStarValue("Validation state", VALIDATION),
		REPAIR:                   scriptrt.MakeStarValue("Repair state", REPAIR),
		QUARANTINE:               scriptrt.MakeStarValue("Node is held in breakfix pending bulk action", QUARANTINE),
		EXITED_BREAKFIX:          scriptrt.MakeStarValue("Exited breakfix state", EXITED_BREAKFIX),
		SCREENTEST:               scriptrt.MakeStarValue("Screen test recorded a result for the node", SCREENTEST),
		CHILD_WORKFLOW_SCHEDULED: scriptrt.MakeStarValue("Parent scheduled a child workflow", CHILD_WORKFLOW_SCHEDULED),
		CHILD_WORKFLOW_STARTED:   scriptrt.MakeStarValue("Child workflow began executing", CHILD_WORKFLOW_STARTED),
		CHILD_WORKFLOW_COMPLETED: scriptrt.MakeStarValue("Child workflow finished executing", CHILD_WORKFLOW_COMPLETED),
		SEEN:                     scriptrt.MakeStarValue("Node seen by Slurm sonar", SEEN),
		UNSEEN:                   scriptrt.MakeStarValue("Node not seen by Slurm sonar", UNSEEN),
		GPURTM_FAILURE_PREDICTED: scriptrt.MakeStarValue("GPURTM predicted a failure and drained the node", GPURTM_FAILURE_PREDICTED),

		ROUTED_TO_POOR_PERFORMERS: scriptrt.MakeStarValue("Workload canary measured the node as slow and reserved it for investigation", ROUTED_TO_POOR_PERFORMERS),
		SLOW_NODES_TESTING:        scriptrt.MakeStarValue("Slow-node pipeline moved the node into the screen-test reservation", SLOW_NODES_TESTING),
		SLOW_NODES_RELEASED:       scriptrt.MakeStarValue("Slow-node pipeline handed the node back out of the screen-test reservation", SLOW_NODES_RELEASED),
		SLOW_NODES_TEST_FAILED:    scriptrt.MakeStarValue("Slow-node pipeline drained the node for a failed screen test", SLOW_NODES_TEST_FAILED),
		SLOW_NODES_TEST_DISCARDED: scriptrt.MakeStarValue("Slow-node pipeline discarded a screen test failure because the test never ran", SLOW_NODES_TEST_DISCARDED),
		SLOW_NODES_REVIEW_PENDING: scriptrt.MakeStarValue("Slow-node pipeline parked the node for manual review after it passed", SLOW_NODES_REVIEW_PENDING),
	}
}

func (mod *Module) RecordSeenNodesWF(ctx workflow.Context, clusterID string, hostnames []string) (int, int, error) {
	workflowInfo := workflow.GetInfo(ctx).WorkflowExecution
	// mod.fn.recordSeenNode ends up calling RecordSeenNodes in data.go
	result, err := mod.fn.recordSeenNode(ctx, activityRecordSeenInputArgs{
		WorkflowID: workflowInfo.ID,
		RunID:      workflowInfo.RunID,
		ClusterID:  clusterID,
		Hostnames:  hostnames,
	}).Get(ctx)
	if err != nil {
		return 0, 0, err
	}
	return result.CountSeen, result.CountUnseen, nil
}

func parseDateOrNow(inputStr string, now time.Time) (tm time.Time, err error) {
	if inputStr == "" {
		return now, nil
	}
	if strings.Contains(inputStr, "T") {
		if strings.Contains(inputStr, ".") {
			tm, err = time.Parse(time.RFC3339, inputStr)
		} else {
			tm, err = time.Parse(time.RFC3339Nano, inputStr)
		}
	} else {
		pattern := time.DateTime
		if strings.Contains(inputStr, ".") {
			pattern += ".000"
		}
		if strings.Contains(inputStr, "+") || strings.Contains(inputStr, "-") {
			pattern += " -07:00"
		} else if strings.Contains(inputStr, "z") || strings.Contains(inputStr, "Z") {
			pattern += " Z07:00"
		}
		tm, err = time.Parse(pattern, inputStr)
	}
	return tm, err
}

// IntegrityIssue represents a data integrity problem found in the history records
type IntegrityIssue struct {
	Type        string            `json:"type"`
	Description string            `json:"description"`
	Severity    string            `json:"severity"` // "error", "warning", "info"
	RecordID    int               `json:"record_id,omitempty"`
	BreakfixID  int               `json:"breakfix_id,omitempty"`
	Hostname    string            `json:"hostname,omitempty"`
	ClusterID   string            `json:"cluster_id,omitempty"`
	OccurredAt  time.Time         `json:"occurred_at,omitempty"`
	ExitTime    time.Time         `json:"exit_time,omitempty"`
	Details     map[string]string `json:"details,omitempty"`
}

// CheckIntegrity performs comprehensive integrity checks on history records
func (mod *Module) CheckIntegrity(ctx context.Context, clusterID string, from time.Time, to time.Time) ([]IntegrityIssue, error) {
	if clusterID == "" {
		// TODO: Handle multi-node scenarios when cluster ID is nil/empty
		return nil, fmt.Errorf("multi-node scenarios not yet supported, cluster_id is required")
	}

	var issues []IntegrityIssue

	// Query all relevant records once upfront
	filter := QueryConditions{
		EventTypes: []string{
			ENTERED_BREAKFIX,
			EXITED_BREAKFIX,
			ASSIGNED_TO_ENGINEER,
			ASSIGNED_TO_OPERATOR,
			ASSIGNED_TO_PROVIDER,
			// Add other event types as needed for future checks
		},
		ClusterID: clusterID,
	}
	if !from.IsZero() {
		filter.FromTime = from
	}
	if !to.IsZero() {
		filter.ToTime = to
	}

	_, allRecords, err := mod.QueryBreakfix(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("failed to query breakfix records: %w", err)
	}

	// Check for exited breakfixes with open tickets
	exitedWithOpenTickets := mod.checkExitedBreakfixWithOpenTicket(allRecords)
	issues = append(issues, exitedWithOpenTickets...)

	// Check for empty ticket numbers
	emptyTicketIssues := mod.checkEmptyTicketNumbers(allRecords)
	issues = append(issues, emptyTicketIssues...)

	// Check for missing required tags (including resolved tag validation)
	missingRequiredTagsIssues := mod.checkMissingRequiredTags(allRecords)
	issues = append(issues, missingRequiredTagsIssues...)

	// Check for zero breakfix IDs
	zeroBreakfixIDIssues := mod.checkZeroBreakfixIDs(allRecords)
	issues = append(issues, zeroBreakfixIDIssues...)

	// Check for duplicate breakfix entries
	duplicateBreakfixEntryIssues := mod.checkDuplicateBreakfixEntry(allRecords)
	issues = append(issues, duplicateBreakfixEntryIssues...)

	// Check for orphaned records (events without ENTERED_BREAKFIX for the same breakfix ID)
	orphanedRecords := mod.checkOrphanedRecords(allRecords)
	issues = append(issues, orphanedRecords...)

	return issues, nil
}

// checkExitedBreakfixWithOpenTicket identifies exited breakfixes that still have open (unresolved) ticket assignments.
func (mod *Module) checkExitedBreakfixWithOpenTicket(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	// Group by BreakfixID
	breakfixRecords := make(map[int][]*NodeHistory)
	for _, record := range allRecords {
		if record.BreakfixID > 0 {
			breakfixRecords[record.BreakfixID] = append(breakfixRecords[record.BreakfixID], record)
		}
	}

	for breakfixID, records := range breakfixRecords {
		if !hasEvent(records, EXITED_BREAKFIX) {
			continue
		}

		// Find the EXITED_BREAKFIX event to get its occurred_at time
		var exitTime time.Time
		for _, record := range records {
			if record.EventType == EXITED_BREAKFIX {
				exitTime = record.OccurredAt
				break
			}
		}

		// Sort records by occurred_at to ensure chronological processing
		slices.SortFunc(records, func(a, b *NodeHistory) int {
			return a.OccurredAt.Compare(b.OccurredAt)
		})

		openTickets := make(map[string]*NodeHistory)

		for _, record := range records {
			if !record.IsAssignmentEvent() {
				continue
			}

			ticket := strings.TrimSpace(record.Tags["ticket"])
			if ticket == "" {
				continue
			}

			resolved := strings.ToLower(strings.TrimSpace(record.Tags["resolved"]))
			switch resolved {
			case "false":
				openTickets[ticket] = record
			case "true":
				delete(openTickets, ticket)
			default:
				// Treat missing or malformed values as unresolved
				openTickets[ticket] = record
			}
		}

		for ticket, record := range openTickets {
			issues = append(issues, IntegrityIssue{
				Type:        "exited_breakfix_with_open_ticket",
				Description: "Breakfix has exited but still has open ticket(s)",
				Severity:    "error",
				RecordID:    record.ID,
				BreakfixID:  breakfixID,
				Hostname:    record.Hostname,
				ClusterID:   record.ClusterID,
				ExitTime:    exitTime,
				OccurredAt:  record.OccurredAt,
				Details: map[string]string{
					"ticket":     ticket,
					"resolved":   record.Tags["resolved"],
					"event_type": record.EventType,
				},
			})
		}
	}

	return issues
}

// hasEvent checks if any of the records contain the given event type
func hasEvent(records []*NodeHistory, target string) bool {
	for _, r := range records {
		if r.EventType == target {
			return true
		}
	}
	return false
}

// checkEmptyTicketNumbers identifies assignment events that have empty ticket numbers
func (mod *Module) checkEmptyTicketNumbers(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	for _, record := range allRecords {
		if !record.IsAssignmentEvent() {
			continue
		}

		ticket := strings.TrimSpace(record.Tags["ticket"])
		if ticket == "" {
			issues = append(issues, IntegrityIssue{
				Type:        "empty_ticket_number",
				Description: "Assignment event has empty or missing ticket number",
				Severity:    "warning",
				RecordID:    record.ID,
				BreakfixID:  record.BreakfixID,
				Hostname:    record.Hostname,
				ClusterID:   record.ClusterID,
				Details: map[string]string{
					"event_type": record.EventType,
					"ticket":     ticket,
				},
			})
		}
	}

	return issues
}

// checkZeroBreakfixIDs identifies breakfix events that have zero breakfix IDs
func (mod *Module) checkZeroBreakfixIDs(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	breakfixEvents := map[string]bool{
		ENTERED_BREAKFIX:      true,
		DIAGNOSED:             true,
		ASSIGNED_TO_ENGINEER:  true,
		ASSIGNED_TO_PROVIDER:  true,
		ASSIGNED_TO_OPERATOR:  true,
		AUTOMATED_REMEDIATION: true,
		VALIDATION:            true,
		REPAIR:                true,
		QUARANTINE:            true,
		EXITED_BREAKFIX:       true,
	}

	for _, record := range allRecords {
		if !breakfixEvents[record.EventType] {
			continue
		}

		if record.BreakfixID == 0 {
			issues = append(issues, IntegrityIssue{
				Type:        "zero_breakfix_id",
				Description: "Breakfix event has zero breakfix ID which indicates data integrity issue",
				Severity:    "error",
				RecordID:    record.ID,
				BreakfixID:  record.BreakfixID,
				Hostname:    record.Hostname,
				ClusterID:   record.ClusterID,
				Details: map[string]string{
					"event_type": record.EventType,
				},
			})
		}
	}

	return issues
}

// checkDuplicateBreakfixEntry identifies nodes that entered breakfix while already in breakfix
func (mod *Module) checkDuplicateBreakfixEntry(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	// Group records by hostname to track each node's breakfix state
	nodeRecords := make(map[string][]*NodeHistory)
	for _, record := range allRecords {
		if record.BreakfixID > 0 { // Only process records with valid breakfix IDs
			nodeRecords[record.Hostname] = append(nodeRecords[record.Hostname], record)
		}
	}

	for hostname, records := range nodeRecords {
		// Sort records chronologically
		slices.SortFunc(records, func(a, b *NodeHistory) int {
			return a.OccurredAt.Compare(b.OccurredAt)
		})

		// Track breakfix state for this node
		inBreakfix := false
		var currentBreakfixID int

		for _, record := range records {
			switch record.EventType {
			case ENTERED_BREAKFIX:
				if inBreakfix {
					// Node entered breakfix while already in breakfix - this is an issue
					issues = append(issues, IntegrityIssue{
						Type:        "duplicate_breakfix_entry",
						Description: "Node entered breakfix while already in breakfix state",
						Severity:    "error",
						RecordID:    record.ID,
						BreakfixID:  record.BreakfixID,
						Hostname:    hostname,
						ClusterID:   record.ClusterID,
						Details: map[string]string{
							"event_type":            record.EventType,
							"previous_breakfix_id":  fmt.Sprintf("%d", currentBreakfixID),
							"duplicate_breakfix_id": fmt.Sprintf("%d", record.BreakfixID),
						},
					})
				}
				inBreakfix = true
				currentBreakfixID = record.BreakfixID

			case EXITED_BREAKFIX:
				inBreakfix = false
				currentBreakfixID = 0
			}
		}
	}

	return issues
}

// checkOrphanedRecords identifies events that have a breakfix_id but lack a corresponding ENTERED_BREAKFIX event with that same breakfix_id
func (mod *Module) checkOrphanedRecords(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	// Group by BreakfixID
	breakfixRecords := make(map[int][]*NodeHistory)
	for _, record := range allRecords {
		if record.BreakfixID > 0 {
			breakfixRecords[record.BreakfixID] = append(breakfixRecords[record.BreakfixID], record)
		}
	}

	for breakfixID, records := range breakfixRecords {
		if !hasEvent(records, ENTERED_BREAKFIX) {
			// Report each orphaned record individually for better tracking
			for _, record := range records {
				issues = append(issues, IntegrityIssue{
					Type:        "orphaned_record",
					Description: fmt.Sprintf("Event %s exists without ENTERED_BREAKFIX for breakfix ID %d", record.EventType, breakfixID),
					Severity:    "error",
					RecordID:    record.ID,
					BreakfixID:  breakfixID,
					Hostname:    record.Hostname,
					ClusterID:   record.ClusterID,
					Details: map[string]string{
						"event_type":  record.EventType,
						"breakfix_id": fmt.Sprintf("%d", breakfixID),
						"occurred_at": record.OccurredAt.Format(time.RFC3339),
					},
				})
			}
		}
	}

	return issues
}

// checkMissingRequiredTags identifies events that are missing required tags based on event type
// and validates specific tag values where applicable
func (mod *Module) checkMissingRequiredTags(allRecords []*NodeHistory) []IntegrityIssue {
	var issues []IntegrityIssue

	// Define required tags for each event type based on README
	eventRequiredTags := map[string][]string{
		ENTERED_BREAKFIX:      {"reason"},
		DIAGNOSED:             {"component"},
		ASSIGNED_TO_ENGINEER:  {"reason", "ticket", "status", "resolved"},
		ASSIGNED_TO_OPERATOR:  {"reason", "ticket", "status", "resolved"},
		ASSIGNED_TO_PROVIDER:  {"reason", "ticket", "status", "resolved"},
		AUTOMATED_REMEDIATION: {"reason"},
		QUARANTINE:            {"reason"},
		// VALIDATION, REPAIR, EXITED_BREAKFIX, SEEN, UNSEEN, GPURTM_FAILURE_PREDICTED have no required tags
	}

	// Define valid values for specific tags with case-sensitivity control
	type tagValidation struct {
		validValues   map[string]bool
		caseSensitive bool
	}

	tagValidations := map[string]tagValidation{
		"resolved": {
			validValues: map[string]bool{
				"true":  true,
				"false": true,
			},
			caseSensitive: false, // Allow "True", "FALSE", etc.
		},
	}

	// Normalize validValues keys to lowercase when caseSensitive is false
	for tagName, validation := range tagValidations {
		if !validation.caseSensitive {
			normalizedValues := make(map[string]bool)
			for key, value := range validation.validValues {
				normalizedKey := strings.ToLower(key)
				normalizedValues[normalizedKey] = value
			}
			validation.validValues = normalizedValues
			tagValidations[tagName] = validation
		}
	}

	for _, record := range allRecords {
		requiredTags, exists := eventRequiredTags[record.EventType]
		if !exists {
			// Event type has no required tags
			continue
		}

		for _, requiredTag := range requiredTags {
			value, exists := record.Tags[requiredTag]
			trimmedValue := strings.TrimSpace(value)

			// Check if tag is missing or empty
			if !exists || trimmedValue == "" {
				issues = append(issues, IntegrityIssue{
					Type:        "missing_required_tag",
					Description: fmt.Sprintf("Event %s is missing required tag: %s", record.EventType, requiredTag),
					Severity:    "warning",
					RecordID:    record.ID,
					BreakfixID:  record.BreakfixID,
					Hostname:    record.Hostname,
					ClusterID:   record.ClusterID,
					Details: map[string]string{
						"event_type":   record.EventType,
						"missing_tag":  requiredTag,
						"actual_value": value,
					},
				})
				continue
			}

			// Validate tag value format if tag has validation rules
			if validation, hasValidation := tagValidations[requiredTag]; hasValidation {
				var valueToCheck string
				if validation.caseSensitive {
					valueToCheck = trimmedValue
				} else {
					valueToCheck = strings.ToLower(trimmedValue)
				}

				if _, isValid := validation.validValues[valueToCheck]; !isValid {
					issues = append(issues, IntegrityIssue{
						Type:        "invalid_tag_value",
						Description: fmt.Sprintf("Tag '%s' has invalid value '%s'", requiredTag, value),
						Severity:    "warning",
						RecordID:    record.ID,
						BreakfixID:  record.BreakfixID,
						Hostname:    record.Hostname,
						ClusterID:   record.ClusterID,
						Details: map[string]string{
							"event_type":    record.EventType,
							"invalid_tag":   requiredTag,
							"invalid_value": value,
						},
					})
				}
			}
		}
	}

	return issues
}

// fixExitedBreakfixOpenTickets fixes integrity issues of type 'exited_breakfix_with_open_ticket'
// by closing open tickets with proper cleanup reason.
func (mod *Module) fixExitedBreakfixOpenTickets(ctx workflow.Context, clusterID string, from time.Time, to time.Time) (int, error) {
	logger := workflow.GetLogger(ctx)
	// Get integrity issues
	result, err := mod.fn.checkIntegrity(ctx, activityCheckIntegrityInputArgs{
		ClusterID: clusterID,
		From:      from,
		To:        to,
	}).Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to check integrity: %w", err)
	}

	fixedCount := 0
	var errors []error

	for _, issue := range result.Issues {
		if issue.Type != "exited_breakfix_with_open_ticket" {
			continue
		}

		// Check if ticket was opened after breakfix exit (corner case from manual engineer work)
		if ticketOpenedAt := issue.OccurredAt; ticketOpenedAt.After(issue.ExitTime) {
			logger.Info("Skipping ticket opened after breakfix exit",
				"record_id", issue.RecordID,
				"ticket_opened_at", ticketOpenedAt,
				"breakfix_exited_at", issue.ExitTime,
				"ticket", issue.Details["ticket"])
			continue
		}

		_, err = mod.fn.closeTicket(ctx, activityCloseTicketInputArgs{
			ID:         issue.RecordID,
			OccurredAt: issue.ExitTime,
			Reason:     "Integrity auto fix",
		}).Get(ctx)
		if err != nil {
			errors = append(errors, fmt.Errorf("failed to close ticket for record %d: %w", issue.RecordID, err))
			continue
		}

		fixedCount++
	}

	// If there were any errors, return them as an aggregated error
	if len(errors) > 0 {
		return fixedCount, fmt.Errorf("encountered %d errors while fixing issues (fixed %d successfully): %v", len(errors), fixedCount, errors)
	}

	return fixedCount, nil
}

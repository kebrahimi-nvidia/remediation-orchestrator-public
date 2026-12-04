// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

/*
activities.go includes the functions that respond to requests from a Starlark workflow.
These functions are private and begin with the prefix "activity".
*/

type activityFuncs struct {
	retireBreakfix        temporalutil.ExecuteActivityFunc[retireBreakfixArgs, retireBreakfixResult]
	currentBreakfixEvents temporalutil.ExecuteActivityFunc[activityCurrentBreakfixEventsInputArgs, activityCurrentBreakfixEventsOutputArgs]
	recordHistory         temporalutil.ExecuteActivityFunc[activityRecordHistoryInputArgs, activityRecordHistoryOutputArgs]
	recordSeenNode        temporalutil.ExecuteActivityFunc[activityRecordSeenInputArgs, activityRecordSeenOutputArgs]

	delete         temporalutil.ExecuteActivityFunc[activityDeleteInputArgs, activityDeleteOutputArgs]
	deleteBreakfix temporalutil.ExecuteActivityFunc[activityDeleteBreakfixInputArgs, activityDeleteBreakfixOutputArgs]
	setTagValues   temporalutil.ExecuteActivityFunc[activitySetTagValuesInputArgs, activitySetTagValuesOutputArgs]
	setOccurredAt  temporalutil.ExecuteActivityFunc[activitySetOccurredAtInputArgs, activitySetOccurredAtOutputArgs]
	setBreakfixID  temporalutil.ExecuteActivityFunc[activitySetBreakfixIDInputArgs, activitySetBreakfixIDOutputArgs]
	setClusterID   temporalutil.ExecuteActivityFunc[activitySetClusterIDInputArgs, activitySetClusterIDOutputArgs]
	closeBreakfix  temporalutil.ExecuteActivityFunc[activityCloseBreakfixInputArgs, activityCloseBreakfixOutputArgs]
	closeTicket    temporalutil.ExecuteActivityFunc[activityCloseTicketInputArgs, activityCloseTicketOutputArgs]
	checkIntegrity temporalutil.ExecuteActivityFunc[activityCheckIntegrityInputArgs, activityCheckIntegrityOutputArgs]
	isBroken       temporalutil.ExecuteActivityFunc[activityIsBrokenInputArgs, activityIsBrokenOutputArgs]
	lastEvent      temporalutil.ExecuteActivityFunc[activityLastEventInputArgs, activityLastEventOutputArgs]
	lastEvents     temporalutil.ExecuteActivityFunc[activityLastEventsByTypeInputArgs, activityLastEventsByTypeOutputArgs]
}

func (mod *Module) registerActivities(temporalWorker worker.Worker) {
	mod.fn.retireBreakfix = temporalutil.RegisterActivity(temporalWorker, "history", "retire_breakfix", mod.activityRetireBreakfix, temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: time.Minute}, temporalutil.WithActivityMaximumAttempts(1))
	mod.fn.currentBreakfixEvents = temporalutil.RegisterActivity(temporalWorker, "history", "current_breakfix_events", mod.activityCurrentBreakfixEvents, temporalutil.DefaultFastTimeout)
	mod.fn.recordHistory = temporalutil.RegisterActivity(temporalWorker, "history", "record", mod.activityRecordHistory, temporalutil.DefaultFastTimeout)
	mod.fn.recordSeenNode = temporalutil.RegisterActivity(temporalWorker, "history", "record_seen", mod.activityRecordSeenNodes, temporalutil.DefaultFastTimeout)

	mod.fn.delete = temporalutil.RegisterActivity(temporalWorker, "history", "delete", mod.activityDelete, temporalutil.DefaultFastTimeout)
	mod.fn.deleteBreakfix = temporalutil.RegisterActivity(temporalWorker, "history", "delete_breakfix", mod.activityDeleteBreakfix, temporalutil.DefaultFastTimeout)
	mod.fn.setTagValues = temporalutil.RegisterActivity(temporalWorker, "history", "set_tag_values", mod.activitySetTagValues, temporalutil.DefaultFastTimeout)
	mod.fn.setOccurredAt = temporalutil.RegisterActivity(temporalWorker, "history", "set_occurred_at", mod.activitySetOccurredAt, temporalutil.DefaultFastTimeout)
	mod.fn.setBreakfixID = temporalutil.RegisterActivity(temporalWorker, "history", "set_breakfix_id", mod.activitySetBreakfixID, temporalutil.DefaultFastTimeout)
	mod.fn.setClusterID = temporalutil.RegisterActivity(temporalWorker, "history", "set_cluster_id", mod.activitySetClusterID, temporalutil.DefaultFastTimeout)
	mod.fn.closeBreakfix = temporalutil.RegisterActivity(temporalWorker, "history", "close_breakfix", mod.activityCloseBreakfix, temporalutil.DefaultFastTimeout)
	mod.fn.closeTicket = temporalutil.RegisterActivity(temporalWorker, "history", "close_ticket", mod.activityCloseTicket, temporalutil.DefaultFastTimeout)
	mod.fn.checkIntegrity = temporalutil.RegisterActivity(temporalWorker, "history", "check_integrity", mod.activityCheckIntegrity, temporalutil.DefaultFastTimeout)
	mod.fn.isBroken = temporalutil.RegisterActivity(temporalWorker, "history", "is_broken", mod.activityIsBroken, temporalutil.DefaultFastTimeout)
	mod.fn.lastEvent = temporalutil.RegisterActivity(temporalWorker, "history", "last_event", mod.activityLastEvent, temporalutil.DefaultFastTimeout)
	mod.fn.lastEvents = temporalutil.RegisterActivity(temporalWorker, "history", "last_events_by_type", mod.activityLastEventsByType, temporalutil.DefaultFastTimeout)
}

type (
	activityCloseTicketInputArgs struct {
		ID         int
		OccurredAt time.Time
		Reason     string // Optional: custom reason for closing the ticket
	}
	activityCloseTicketOutputArgs struct{}
)

func (mod *Module) activityCloseTicket(ctx context.Context, args activityCloseTicketInputArgs) (*activityCloseTicketOutputArgs, error) {
	reason := args.Reason
	if reason == "" {
		reason = "Ticket closed" // Default reason for backward compatibility
	}
	err := mod.CloseTicket(ctx, args.ID, args.OccurredAt, reason)
	if err != nil {
		return nil, err
	}
	return &activityCloseTicketOutputArgs{}, nil
}

type (
	activityCloseBreakfixInputArgs struct {
		BreakfixID int
		OccurredAt time.Time
	}
	activityCloseBreakfixOutputArgs struct{}
)

func (mod *Module) activityCloseBreakfix(ctx context.Context, args activityCloseBreakfixInputArgs) (*activityCloseBreakfixOutputArgs, error) {
	err := mod.CloseBreakfix(ctx, args.BreakfixID, args.OccurredAt)
	if err != nil {
		return nil, err
	}
	return &activityCloseBreakfixOutputArgs{}, nil
}

type (
	activitySetClusterIDInputArgs struct {
		ID        int
		ClusterID string
	}
	activitySetClusterIDOutputArgs struct{}
)

func (mod *Module) activitySetClusterID(ctx context.Context, args activitySetClusterIDInputArgs) (*activitySetClusterIDOutputArgs, error) {
	err := mod.SetClusterID(ctx, args.ID, args.ClusterID)
	if err != nil {
		return nil, err
	}
	return &activitySetClusterIDOutputArgs{}, nil
}

type (
	activitySetBreakfixIDInputArgs struct {
		ID         int
		BreakfixID int
	}
	activitySetBreakfixIDOutputArgs struct{}
)

func (mod *Module) activitySetBreakfixID(ctx context.Context, args activitySetBreakfixIDInputArgs) (*activitySetBreakfixIDOutputArgs, error) {
	err := mod.SetBreakfixID(ctx, args.ID, args.BreakfixID)
	if err != nil {
		return nil, err
	}
	return &activitySetBreakfixIDOutputArgs{}, nil
}

type (
	activitySetOccurredAtInputArgs struct {
		ID         int
		OccurredAt time.Time
	}
	activitySetOccurredAtOutputArgs struct{}
)

func (mod *Module) activitySetOccurredAt(ctx context.Context, args activitySetOccurredAtInputArgs) (*activitySetOccurredAtOutputArgs, error) {
	err := mod.SetOccurredAt(ctx, args.ID, args.OccurredAt)
	if err != nil {
		return nil, err
	}
	return &activitySetOccurredAtOutputArgs{}, nil
}

type (
	activitySetTagValuesInputArgs struct {
		ID   int
		Tags map[string]string
	}
	activitySetTagValuesOutputArgs struct{}
)

func (mod *Module) activitySetTagValues(ctx context.Context, args activitySetTagValuesInputArgs) (*activitySetTagValuesOutputArgs, error) {
	err := mod.SetTagValues(ctx, args.ID, args.Tags)
	if err != nil {
		return nil, err
	}
	return &activitySetTagValuesOutputArgs{}, nil
}

type (
	activityDeleteBreakfixInputArgs struct {
		BreakfixID int
	}
	activityDeleteBreakfixOutputArgs struct{}
)

func (mod *Module) activityDeleteBreakfix(ctx context.Context, args activityDeleteBreakfixInputArgs) (*activityDeleteBreakfixOutputArgs, error) {
	err := mod.DeleteBreakfix(ctx, args.BreakfixID)
	if err != nil {
		return nil, err
	}
	return &activityDeleteBreakfixOutputArgs{}, nil
}

type (
	activityDeleteInputArgs struct {
		ID int
	}
	activityDeleteOutputArgs struct{}
)

func (mod *Module) activityDelete(ctx context.Context, args activityDeleteInputArgs) (*activityDeleteOutputArgs, error) {
	err := mod.Delete(ctx, args.ID)
	if err != nil {
		return nil, err
	}
	return &activityDeleteOutputArgs{}, nil
}

type (
	activityRecordHistoryInputArgs struct {
		OccurredAt time.Time
		WorkflowID string
		RunID      string
		ClusterID  string
		Hostname   string
		EventType  string
		Tags       map[string]string
	}
	activityRecordHistoryOutputArgs struct{}
)

func (mod *Module) activityRecordHistory(ctx context.Context, args activityRecordHistoryInputArgs) (*activityRecordHistoryOutputArgs, error) {
	err := mod.Insert(ctx, &NodeHistory{
		// Not allowed to set ID or CreatedAt
		OccurredAt: args.OccurredAt,
		WorkflowID: args.WorkflowID,
		RunID:      args.RunID,
		ClusterID:  args.ClusterID,
		Hostname:   args.Hostname,
		EventType:  args.EventType,
		Tags:       args.Tags,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to insert into db: %w", err)
	}

	return &activityRecordHistoryOutputArgs{}, nil
}

type (
	activityRecordSeenInputArgs struct {
		WorkflowID string
		RunID      string
		ClusterID  string
		Hostnames  []string
	}
	activityRecordSeenOutputArgs struct {
		CountSeen   int
		CountUnseen int
	}
)

// activityRecordSeenNodes adds SEEN history records for the indicated nodes, if they have not been seen recently.
func (mod *Module) activityRecordSeenNodes(ctx context.Context, args activityRecordSeenInputArgs) (*activityRecordSeenOutputArgs, error) {
	countSeen, countUnseen, err := mod.RecordSeenNodes(ctx, args.WorkflowID, args.RunID, args.ClusterID, args.Hostnames)
	if err != nil {
		return nil, err
	}
	return &activityRecordSeenOutputArgs{
		CountSeen:   countSeen,
		CountUnseen: countUnseen,
	}, nil
}

type (
	activityCheckIntegrityInputArgs struct {
		ClusterID string
		From      time.Time `json:"from,omitempty"` // Optional: only check records from this time onwards
		To        time.Time `json:"to,omitempty"`   // Optional: only check records up to this time
	}
	activityCheckIntegrityOutputArgs struct {
		Issues []IntegrityIssue
	}
)

// activityCheckIntegrity performs comprehensive integrity checks on history records
func (mod *Module) activityCheckIntegrity(ctx context.Context, args activityCheckIntegrityInputArgs) (*activityCheckIntegrityOutputArgs, error) {
	issues, err := mod.CheckIntegrity(ctx, args.ClusterID, args.From, args.To)
	if err != nil {
		return nil, err
	}
	return &activityCheckIntegrityOutputArgs{Issues: issues}, nil
}

type (
	activityIsBrokenInputArgs struct {
		ClusterID string
		Hostname  string
	}
	activityIsBrokenOutputArgs struct {
		IsBroken bool
	}
)

func (mod *Module) activityIsBroken(ctx context.Context, args activityIsBrokenInputArgs) (*activityIsBrokenOutputArgs, error) {
	isBroken, err := mod.IsBroken(ctx, args.ClusterID, args.Hostname)
	if err != nil {
		return nil, err
	}
	return &activityIsBrokenOutputArgs{IsBroken: isBroken}, nil
}

type (
	activityLastEventInputArgs struct {
		ClusterID         string
		Hostname          string
		ExcludeEventTypes []string
		IncludeEventTypes []string
		Tags              map[string]string
	}
	activityLastEventOutputArgs struct {
		LastEvent *NodeHistory
	}
)

func (mod *Module) activityLastEvent(ctx context.Context, args activityLastEventInputArgs) (*activityLastEventOutputArgs, error) {
	lastEvent, err := mod.LastEvent(ctx, args.ClusterID, args.Hostname, args.ExcludeEventTypes, args.IncludeEventTypes, args.Tags)
	if err != nil {
		return nil, err
	}
	return &activityLastEventOutputArgs{LastEvent: lastEvent}, nil
}

type (
	activityLastEventsByTypeInputArgs struct {
		Hostnames  []string
		EventTypes []string
	}
	activityLastEventsByTypeOutputArgs struct {
		LastEvents map[string]map[string]*NodeHistory
	}
)

func (mod *Module) activityLastEventsByType(ctx context.Context, args activityLastEventsByTypeInputArgs) (*activityLastEventsByTypeOutputArgs, error) {
	events, err := mod.LastEventsByType(ctx, args.Hostnames, args.EventTypes)
	if err != nil {
		return nil, err
	}
	return &activityLastEventsByTypeOutputArgs{LastEvents: events}, nil
}

// LastEventsByTypeForWorkflow is LastEventsByType through the registered
// activity, for callers outside this module reaching it from workflow code —
// the one entry point a workflow uses instead of the direct-DB form other
// modules keep private
func (mod *Module) LastEventsByTypeForWorkflow(ctx workflow.Context, hostnames []string, eventTypes []string) (map[string]map[string]*NodeHistory, error) {
	result, err := mod.fn.lastEvents(ctx, activityLastEventsByTypeInputArgs{Hostnames: hostnames, EventTypes: eventTypes}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get last events by type for %d hostnames: %w", len(hostnames), err)
	}
	return result.LastEvents, nil
}

type activityCurrentBreakfixEventsInputArgs struct {
	Hostname string
}

type activityCurrentBreakfixEventsOutputArgs struct {
	Events []*NodeHistory
}

func (mod *Module) activityCurrentBreakfixEvents(ctx context.Context, args activityCurrentBreakfixEventsInputArgs) (*activityCurrentBreakfixEventsOutputArgs, error) {
	events, err := mod.CurrentBreakfixEvents(ctx, args.Hostname)
	if err != nil {
		return nil, err
	}
	return &activityCurrentBreakfixEventsOutputArgs{Events: events}, nil
}

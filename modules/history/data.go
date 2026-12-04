// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
)

/*
data.go includes all functions that access the database.
Other files or modules should not access the module's database table directly.
These methods defined at package level and are public.
They are stateless and cannot refer to state held by the module.
*/

// postgresOperator stands for a Postgres connection pool or a transaction.
type postgresOperator interface {
	Exec(ctx context.Context, sql string, arguments ...interface{}) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const distinctTagKeysLookback = 30 * 24 * time.Hour

// Insert inserts a single node history record.
func (mod *Module) Insert(ctx context.Context, rec *NodeHistory) (err error) {
	return mod.BatchInsert(ctx, []*NodeHistory{rec})
}

// BatchInsert inserts a list of node history record in a transaction.
func (mod *Module) BatchInsert(ctx context.Context, records []*NodeHistory) (err error) {
	if len(records) == 0 {
		return nil
	}
	tx, err := mod.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	hosts := make([]string, 0, len(records))
	for _, rec := range records {
		hosts = append(hosts, rec.Hostname)
	}
	if err = lockHistoryHostnames(ctx, tx, hosts); err != nil {
		return err
	}
	for _, rec := range records {
		err = mod.insert(ctx, tx, rec, nil)
		if err != nil {
			return fmt.Errorf("failed to insert history for node %s: %w", rec.Hostname, err)
		}
	}
	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	return nil
}

// SeedBatchInsert inserts a batch of NodeHistory records preserving their original BreakfixID values.
// Unlike BatchInsert (which calls NEXTVAL for ENTERED_BREAKFIX and re-derives breakfix_id for other
// events via a hostname lookup), this function writes the BreakfixID field exactly as supplied.
// This is the correct path for seeding data imported from an external Remediation Orchestrator instance, where the
// original breakfix groupings must be maintained regardless of whether all ENTERED_BREAKFIX events
// fall within the fetch time window.
func (mod *Module) SeedBatchInsert(ctx context.Context, records []*NodeHistory) error {
	if len(records) == 0 {
		return nil
	}
	tx, err := mod.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	for _, rec := range records {
		if err = mod.seedInsert(ctx, tx, rec); err != nil {
			return fmt.Errorf("failed to seed insert history for node %s: %w", rec.Hostname, err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit seed transaction: %w", err)
	}
	return nil
}

// seedInsert writes a single NodeHistory record using the record's BreakfixID verbatim.
// Events without a breakfix_id (BreakfixID == 0) are inserted without that column.
func (mod *Module) seedInsert(ctx context.Context, pg postgresOperator, rec *NodeHistory) error {
	tags := rec.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	occurredAt := sql.NullTime{Time: rec.OccurredAt, Valid: !rec.OccurredAt.IsZero()}
	createdAt := sql.NullTime{Time: rec.CreatedAt, Valid: !rec.CreatedAt.IsZero()}

	if rec.BreakfixID == 0 {
		_, err := pg.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, cluster_id)
			VALUES ($1, $2, $3, $4, $5,
				COALESCE($6, now()),
				COALESCE($7, now()),
				$8
			)`,
			rec.Hostname, rec.WorkflowID, rec.RunID, rec.EventType, tags, createdAt, occurredAt, rec.ClusterID)
		return err
	}
	_, err := pg.Exec(ctx,
		`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id)
		VALUES ($1, $2, $3, $4, $5,
			COALESCE($6, now()),
			COALESCE($7, now()),
			$8,
			$9
		)`,
		rec.Hostname, rec.WorkflowID, rec.RunID, rec.EventType, tags, createdAt, occurredAt, rec.BreakfixID, rec.ClusterID)
	return err
}

// Delete deletes a history record identified by its ID.
// Use with caution. This is a low level function and there is no check of data integrity.
// Deleting events might create gaps in the timeline.
func (mod *Module) Delete(ctx context.Context, id int) (err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, "DELETE FROM node_history WHERE id=$1 AND tenant_uuid=$2", id, tenantUUID)
	return err
}

// DeleteBreakfix deletes all history records of a breakfix identified by its ID.
func (mod *Module) DeleteBreakfix(ctx context.Context, breakfixID int) (err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, "DELETE FROM node_history WHERE breakfix_id=$1 AND tenant_uuid=$2", breakfixID, tenantUUID)
	return err
}

// SetTagValues sets the values of the specified tags of a history record.
// Tags that already exist are overwritten. New tags are added.
func (mod *Module) SetTagValues(ctx context.Context, id int, tagValues map[string]string) (err error) {
	if len(tagValues) == 0 {
		return nil
	}
	m, err := json.Marshal(tagValues)
	if err != nil {
		return err
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, `UPDATE node_history SET tags = tags || $1::jsonb WHERE id=$2 AND tenant_uuid=$3`, string(m), id, tenantUUID)
	return err
}

// SetOccurredAt updates the occurred at timestamp of the history record identified by its ID.
// Use with caution. This is a low level function and there is no check of data integrity.
// Setting an incorrect timestamp can put the event out of place.
func (mod *Module) SetOccurredAt(ctx context.Context, id int, occurredAt time.Time) (err error) {
	if occurredAt.IsZero() {
		return errors.New("zero time can't be set")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, `UPDATE node_history SET occurred_at=$1 WHERE id=$2 AND tenant_uuid=$3`, occurredAt, id, tenantUUID)
	return err
}

// SetBreakfixID updates the breakfix ID of the history record identified by its ID.
// Use with caution. This is a low level function and there is no check of data integrity.
// Setting an incorrect breakfix ID can put the event out of place.
func (mod *Module) SetBreakfixID(ctx context.Context, id int, breakfixID int) (err error) {
	if breakfixID < 0 {
		return errors.New("expecting non-negative breakfix ID")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, `UPDATE node_history SET breakfix_id=$1 WHERE id=$2 AND tenant_uuid=$3`, breakfixID, id, tenantUUID)
	return err
}

// SetClusterID updates the cluster ID of the history record identified by its ID.
// Use with caution. This is a low level function and there is no check of data integrity.
// Setting an incorrect cluster ID can put the event out of place.
func (mod *Module) SetClusterID(ctx context.Context, id int, clusterID string) (err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	_, err = mod.pool.Exec(ctx, `UPDATE node_history SET cluster_id=$1 WHERE id=$2 AND tenant_uuid=$3`, clusterID, id, tenantUUID)
	return err
}

// CloseTicket records a record history to close the tickets associated with the event history record.
func (mod *Module) CloseTicket(ctx context.Context, id int, occurredAt time.Time, reason string) (err error) {
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}
	if reason == "" {
		reason = "Ticket closed" // Default reason
	}
	_, records, err := mod.Query(ctx, QueryConditions{
		ID:        id,
		SortBy:    "occurred_at",
		SortOrder: "ASC",
	})
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return fmt.Errorf("record %d not found", id)
	}
	recordToClose := records[0]
	if !recordToClose.IsAssignmentEvent() {
		return fmt.Errorf("record %d has no ticket to close", id)
	}
	if recordToClose.Tags["ticket"] == "" {
		return fmt.Errorf("record %d has no ticket to close", id)
	}
	if recordToClose.Tags["resolved"] == "true" {
		return nil // Already closed
	}
	_, records, err = mod.Query(ctx, QueryConditions{
		BreakfixID: recordToClose.BreakfixID,
		EventTypes: []string{recordToClose.EventType, EXITED_BREAKFIX},
		SortBy:     "occurred_at",
		SortOrder:  "ASC",
	})
	if err != nil {
		return err
	}
	for _, rec := range records {
		if rec.EventType == EXITED_BREAKFIX {
			if occurredAt.After(rec.OccurredAt) {
				return fmt.Errorf("ticket can't be closed after %v because that is when the breakfix was closed", rec.OccurredAt)
			}
		} else if rec.Tags["ticket"] == recordToClose.Tags["ticket"] {
			// Only consider records that happened AFTER the record we're trying to close
			if rec.OccurredAt.After(recordToClose.OccurredAt) && rec.Tags["resolved"] == "true" {
				return nil // Already closed by a later record
			}
			if occurredAt.Before(rec.OccurredAt) {
				return fmt.Errorf("ticket can't be closed before %v because that is when it was opened", rec.OccurredAt)
			}
		}
	}
	closeTicketEvent := *recordToClose
	closeTicketEvent.ID = 0
	closeTicketEvent.Tags["status"] = "CLOSED"
	closeTicketEvent.Tags["resolved"] = "true"
	closeTicketEvent.Tags["reason"] = reason
	closeTicketEvent.OccurredAt = occurredAt

	err = mod.Insert(ctx, &closeTicketEvent)
	return err
}

// CloseBreakfix records events to close all tickets associated with the breakfix, and an exit event.
func (mod *Module) CloseBreakfix(ctx context.Context, breakfixID int, occurredAt time.Time) (err error) {
	if occurredAt.IsZero() {
		occurredAt = time.Now()
	}
	_, exitingEvents, err := mod.Query(ctx, QueryConditions{
		BreakfixID: breakfixID,
		SortBy:     "occurred_at",
		SortOrder:  "ASC",
	})
	if err != nil {
		return err
	}
	if len(exitingEvents) == 0 {
		return fmt.Errorf("breakfix %d not found", breakfixID)
	}
	latestEventTime := exitingEvents[len(exitingEvents)-1].OccurredAt
	if occurredAt.Before(latestEventTime) {
		return fmt.Errorf("breakfix can't be closed before %v because it has events happening on that time", latestEventTime)
	}
	// Analyze existing events
	unresolvedTicketEvents := map[string]*NodeHistory{}
	var enteredEvent *NodeHistory
	var exitedEvent *NodeHistory
	for _, ev := range exitingEvents {
		if ev.EventType == ENTERED_BREAKFIX {
			enteredEvent = ev
		}
		if ev.EventType == EXITED_BREAKFIX {
			exitedEvent = ev
		}
		ticket := ev.Tags["ticket"]
		resolved := ev.Tags["resolved"]
		if ticket == "" {
			continue
		}
		if resolved == "true" {
			delete(unresolvedTicketEvents, ticket)
		} else {
			unresolvedTicketEvents[ticket] = ev
		}
	}
	if enteredEvent == nil {
		return fmt.Errorf("breakfix can't be closed becuse it doesn't have an ENTERED_BREAKFIX event")
	}
	if exitedEvent != nil && occurredAt.After(exitedEvent.OccurredAt) {
		return fmt.Errorf("breakfix can't be closed after %v because an EXITED_BREAKFIX event already exists at that time", exitedEvent.OccurredAt)
	}
	// Create new events to close tickets
	newEvents := []*NodeHistory{}
	for _, unresolvedTicketEvent := range unresolvedTicketEvents {
		closeTicketEvent := *unresolvedTicketEvent
		closeTicketEvent.ID = 0
		closeTicketEvent.Tags["status"] = "CLOSED"
		closeTicketEvent.Tags["resolved"] = "true"
		closeTicketEvent.Tags["reason"] = "Breakfix closed"
		closeTicketEvent.OccurredAt = occurredAt
		newEvents = append(newEvents, &closeTicketEvent)
	}
	// Create exit event if needed
	if exitedEvent == nil {
		exitedBreakfixEvent := *enteredEvent
		exitedBreakfixEvent.ID = 0
		exitedBreakfixEvent.EventType = EXITED_BREAKFIX
		exitedBreakfixEvent.Tags["reason"] = "Breakfix closed"
		exitedBreakfixEvent.OccurredAt = occurredAt
		newEvents = append(newEvents, &exitedBreakfixEvent)
	}
	err = mod.BatchInsert(ctx, newEvents)
	return err
}

func (mod *Module) insert(ctx context.Context, pg postgresOperator, rec *NodeHistory, parent *int) (err error) {
	tags := rec.Tags
	if tags == nil {
		tags = map[string]string{}
	}
	occurredAt := sql.NullTime{Time: rec.OccurredAt, Valid: !rec.OccurredAt.IsZero()}
	createdAt := sql.NullTime{Time: rec.CreatedAt, Valid: !rec.CreatedAt.IsZero()}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// count history events
	mod.countHistoryEvent(ctx, rec)

	switch rec.EventType {
	case ENTERED_BREAKFIX:
		// break_fix ID should be a new number - use sequence to prevent race conditions
		_, err = pg.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id, tenant_uuid)
			VALUES ($1, $2, $3, $4, $5,
				COALESCE($6, now()),
				COALESCE($7, now()),
				NEXTVAL('breakfix_id_seq'),
				$8,
				$9
			)`,
			rec.Hostname, rec.WorkflowID, rec.RunID, rec.EventType, tags, createdAt, occurredAt, rec.ClusterID, tenantUUID)
	case SEEN, UNSEEN, GPURTM_FAILURE_PREDICTED,
		ROUTED_TO_POOR_PERFORMERS, SLOW_NODES_TESTING, SLOW_NODES_RELEASED,
		SLOW_NODES_TEST_FAILED, SLOW_NODES_TEST_DISCARDED, SLOW_NODES_REVIEW_PENDING:
		// These events are not associated with a breakfix_id. The canary and the slow-node
		// pipeline run outside breakfix, so the default branch below would either adopt the
		// node's last breakfix, dropping these events into a timeline that already closed, or
		// take a sequence number and invent a breakfix nothing else belongs to.
		_, err = pg.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, cluster_id, tenant_uuid)
			VALUES ($1, $2, $3, $4, $5,
				COALESCE($6, now()),
				COALESCE($7, now()),
				$8,
				$9
			)`,
			rec.Hostname, rec.WorkflowID, rec.RunID, rec.EventType, tags, createdAt, occurredAt, rec.ClusterID, tenantUUID)
	default:
		_, err = pg.Exec(ctx,
			`INSERT INTO node_history (hostname, workflow_id, run_id, event_type, tags, created_at, occurred_at, breakfix_id, cluster_id, tenant_uuid)
			VALUES (@hostname, @workflow_id, @run_id, @event_type, @tags,
				COALESCE(@created_at, now()),
				COALESCE(@occurred_at, now()),
				COALESCE(
					@parent,
					(SELECT breakfix_id FROM node_history
					 WHERE hostname=@hostname AND tenant_uuid=@tenant_uuid AND event_type=@entered_breakfix
					   AND occurred_at<=COALESCE(@occurred_at, now())
					   AND cluster_id=@cluster_id
					 ORDER BY occurred_at DESC, breakfix_id DESC
					 LIMIT 1),
					NEXTVAL('breakfix_id_seq')
				),
				@cluster_id,
				@tenant_uuid
			)`,
			pgx.NamedArgs{
				"parent":           parent,
				"hostname":         rec.Hostname,
				"workflow_id":      rec.WorkflowID,
				"run_id":           rec.RunID,
				"event_type":       rec.EventType,
				"tags":             tags,
				"created_at":       createdAt,
				"occurred_at":      occurredAt,
				"cluster_id":       rec.ClusterID,
				"tenant_uuid":      tenantUUID,
				"entered_breakfix": ENTERED_BREAKFIX,
			})
	}
	return err
}

// Query returns all node history records that match a set of query conditions.
// The number of records returned is limited by the query conditions.
// The total count of all matching records is returned separately.
func (mod *Module) Query(ctx context.Context, filter QueryConditions) (totalCount int, records []*NodeHistory, err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if err := filter.Validate(); err != nil {
		return 0, nil, err
	}
	selectClause, whereClause, orderByClause, limitClause, queryArgs := filter.prepareSQL(tenantUUID)

	// Execute the count and actual queries in parallel
	var wg sync.WaitGroup
	wg.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer wg.Done()
		query := selectClause + ` FROM node_history ` + whereClause + orderByClause + limitClause
		rows, queryErr := mod.pool.Query(ctx, query, queryArgs)
		if queryErr != nil {
			errs <- fmt.Errorf("failed to execute query: %w", queryErr)
			return
		}
		records, queryErr = pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
		if queryErr != nil {
			errs <- fmt.Errorf("failed to collect query results: %w", queryErr)
		}
	}()
	go func() {
		defer wg.Done()
		query := `SELECT COUNT(id) FROM node_history ` + whereClause
		row := mod.pool.QueryRow(ctx, query, queryArgs)
		scanErr := row.Scan(&totalCount)
		if scanErr != nil {
			errs <- fmt.Errorf("failed to scan query results: %w", scanErr)
		}
	}()
	wg.Wait()
	close(errs)
	firstErr := <-errs
	if firstErr != nil {
		return 0, nil, firstErr
	}

	return totalCount, records, nil
}

// QueryBreakfix returns all node history records belonging to breafixes that match a set of query conditions.
// That is, it is guaranteed to return whole breakfixes even if only some of its records match the query conditions.
//
// Example use case: Give me all breakfixes that EXITED_BREAKFIX today, including the full history records of each,
// even if that history occurred before today.
//
// The number of records returned is limited by the query conditions.
// The total count of all matching records is returned separately.
func (mod *Module) QueryBreakfix(ctx context.Context, filter QueryConditions) (totalCount int, records []*NodeHistory, err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if err := filter.Validate(); err != nil {
		return 0, nil, err
	}
	selectClause, whereClause, orderByClause, limitClause, queryArgs := filter.prepareSQL(tenantUUID)

	// Execute the count and actual queries in parallel
	var wg sync.WaitGroup
	wg.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer wg.Done()
		query := selectClause + ` FROM node_history WHERE tenant_uuid = @tenant_uuid AND breakfix_id IN (SELECT breakfix_id FROM node_history` + whereClause + `)` + orderByClause + limitClause
		rows, queryErr := mod.pool.Query(ctx, query, queryArgs)
		if queryErr != nil {
			errs <- fmt.Errorf("failed to execute query: %w", queryErr)
			return
		}
		records, queryErr = pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
		if queryErr != nil {
			errs <- fmt.Errorf("failed to collect query results: %w", queryErr)
		}
	}()
	go func() {
		defer wg.Done()
		query := `SELECT COUNT(id) FROM node_history WHERE tenant_uuid = @tenant_uuid AND breakfix_id IN (SELECT breakfix_id FROM node_history` + whereClause + `)`
		row := mod.pool.QueryRow(ctx, query, queryArgs)
		scanErr := row.Scan(&totalCount)
		if scanErr != nil {
			errs <- fmt.Errorf("failed to scan query results: %w", scanErr)
		}
	}()
	wg.Wait()
	close(errs)
	firstErr := <-errs
	if firstErr != nil {
		return 0, nil, firstErr
	}

	return totalCount, records, nil
}

// BrokenNodes returns the recent node history events for breakfix workflows that are in progress at the moment.
// The keys of the returned map are the breakfix ID.
func (mod *Module) BrokenNodes(ctx context.Context) (brokenNodeHistory map[int][]*NodeHistory, err error) {
	mostRecentBreakfixes, err := mod.RecentBreakfixes(ctx)
	if err != nil {
		return nil, err
	}
	brokenNodeHistory = map[int][]*NodeHistory{}
	for k, v := range mostRecentBreakfixes {
		exited := false
		for _, record := range v {
			if record.EventType == EXITED_BREAKFIX {
				exited = true
				break
			}
		}
		if !exited {
			// Return only breakfixes that are still open, i.e. the node is broken
			brokenNodeHistory[k] = v
		}
	}
	return brokenNodeHistory, nil
}

// RecentBreakfixes returns the history events for the most recent breakfix workflow of each host.
// The keys of the returned map are the breakfix ID.
// The value of the returned map are the history records sorted chronologically.
func (mod *Module) RecentBreakfixes(ctx context.Context) (mostRecentBreakfixes map[int][]*NodeHistory, err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Query for events from the last breakfix
	rows, queryErr := mod.pool.Query(ctx,
		`SELECT id, created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id FROM node_history
		WHERE tenant_uuid = @tenant_uuid
		  AND breakfix_id IN (
			  SELECT max(breakfix_id)
			  FROM node_history
			  WHERE tenant_uuid = @tenant_uuid
			  GROUP BY cluster_id, hostname
		  )
		  AND breakfix_id != 0`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if queryErr != nil {
		return nil, fmt.Errorf("failed to execute query: %w", queryErr)
	}
	defer rows.Close()
	records, collectErr := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
	if collectErr != nil {
		return nil, fmt.Errorf("failed to collect query results: %w", collectErr)
	}
	mostRecentBreakfixes = map[int][]*NodeHistory{}
	for _, record := range records {
		mostRecentBreakfixes[record.BreakfixID] = append(mostRecentBreakfixes[record.BreakfixID], record)
	}
	// Sort each history
	for _, records := range mostRecentBreakfixes {
		sort.Slice(records, func(i, j int) bool {
			return records[i].OccurredAt.Before(records[j].OccurredAt)
		})
	}
	return mostRecentBreakfixes, nil
}

// IsBroken checks if the breakfix workflow node is currently in a broken state (i.e., in an active breakfix).
// It determines this by checking if the latest breakfix for the node has an 'EXITED_BREAKFIX' event.
func (mod *Module) IsBroken(ctx context.Context, clusterID string, hostname string) (bool, error) {
	if clusterID == "" {
		return false, errors.New("clusterID cannot be empty")
	}
	if hostname == "" {
		return false, errors.New("hostname cannot be empty")
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	const query = `
		SELECT EXISTS (
			WITH latest_breakfix AS (
				SELECT MAX(breakfix_id) as id
				FROM node_history
				WHERE tenant_uuid = @tenant_uuid AND hostname = @hostname AND cluster_id = @cluster_id AND breakfix_id != 0
			)
			SELECT 1
			FROM latest_breakfix lb
			WHERE lb.id IS NOT NULL AND NOT EXISTS (
				SELECT 1
				FROM node_history nh
				WHERE nh.tenant_uuid = @tenant_uuid AND nh.breakfix_id = lb.id AND nh.event_type = @exited_breakfix
			)
		)`

	var isBroken bool
	err := mod.pool.QueryRow(ctx, query, pgx.NamedArgs{
		"tenant_uuid":     tenantUUID,
		"hostname":        hostname,
		"cluster_id":      clusterID,
		"exited_breakfix": EXITED_BREAKFIX,
	}).Scan(&isBroken)
	if err != nil {
		return false, fmt.Errorf("failed to check if node %s in cluster %s is broken: %w", hostname, clusterID, err)
	}

	return isBroken, nil
}

// CurrentBreakfixEvents returns every event in the hostname's latest breakfix record
// if that record has an ENTERED_BREAKFIX event and no EXITED_BREAKFIX event.
// Results are tenant scoped and ordered by occurred_at, then id, both ascending.
// A hostname with no open record returns an empty slice.
func (mod *Module) CurrentBreakfixEvents(ctx context.Context, hostname string) ([]*NodeHistory, error) {
	if hostname == "" {
		return nil, errors.New("hostname cannot be empty")
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := mod.pool.Query(ctx, `
		SELECT COALESCE(MAX(breakfix_id), 0)
		FROM node_history
		WHERE tenant_uuid = @tenant_uuid AND hostname = @hostname
		  AND event_type = @entered_breakfix AND breakfix_id != 0`, pgx.NamedArgs{
		"tenant_uuid":      tenantUUID,
		"hostname":         hostname,
		"entered_breakfix": ENTERED_BREAKFIX,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query current breakfix ID: %w", err)
	}
	breakfixID, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int])
	if err != nil {
		return nil, fmt.Errorf("failed to collect current breakfix ID: %w", err)
	}
	if breakfixID == 0 {
		return []*NodeHistory{}, nil
	}
	eventsByBreakfixID, err := mod.EventsByBreakfixIDs(ctx, []int{breakfixID})
	if err != nil {
		return nil, err
	}
	events := eventsByBreakfixID[breakfixID]
	for _, event := range events {
		if event.EventType == EXITED_BREAKFIX {
			return []*NodeHistory{}, nil
		}
	}
	return events, nil
}

func (mod *Module) LastEvent(ctx context.Context, clusterID string, hostname string, excludeEventTypes []string, includeEventTypes []string, tags map[string]string) (*NodeHistory, error) {
	if hostname == "" {
		return nil, errors.New("hostname cannot be empty")
	}
	if clusterID == "" {
		return nil, errors.New("clusterID cannot be empty")
	}

	// guard against silent empty results when the same type appears in both filters
	// PostgreSQL is `event_type IN (includes) AND event_type NOT IN (excludes)`, so exclude wins
	// and the caller gets no error — surface the misuse explicitly instead
	if len(includeEventTypes) > 0 && len(excludeEventTypes) > 0 {
		excludeSet := make(map[string]struct{}, len(excludeEventTypes))
		for _, e := range excludeEventTypes {
			excludeSet[e] = struct{}{}
		}
		for _, i := range includeEventTypes {
			if _, clash := excludeSet[i]; clash {
				return nil, fmt.Errorf("event type %q appears in both include and exclude lists", i)
			}
		}
	}

	_, events, err := mod.Query(ctx, QueryConditions{
		Hostname:           hostname,
		ClusterID:          clusterID,
		EventTypes:         includeEventTypes,
		ExcludedEventTypes: excludeEventTypes,
		Tags:               tags,
		SortBy:             "occurred_at",
		SortOrder:          "DESC",
		Limit:              1,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get last event for node %s in cluster %s: %w", hostname, clusterID, err)
	}

	if len(events) == 0 {
		return nil, nil
	}
	return events[0], nil
}

// LastEventsByType returns the newest row per hostname per requested type,
// not just the newest overall, so a caller asking for two types gets both:
// an entry attestation survives beside the exit that followed it. No
// cluster_id parameter — cluster identity is legacy
func (mod *Module) LastEventsByType(ctx context.Context, hostnames []string, eventTypes []string) (map[string]map[string]*NodeHistory, error) {
	if len(hostnames) == 0 {
		return map[string]map[string]*NodeHistory{}, nil
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	rows, err := mod.pool.Query(ctx, `
		SELECT DISTINCT ON (hostname, event_type)
			id, created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id
		FROM node_history
		WHERE tenant_uuid = @tenant_uuid
		  AND hostname = ANY(@hostnames)
		  AND event_type = ANY(@event_types)
		ORDER BY hostname, event_type, occurred_at DESC, id DESC`,
		pgx.NamedArgs{
			"tenant_uuid": tenantUUID,
			"hostnames":   hostnames,
			"event_types": eventTypes,
		})
	if err != nil {
		return nil, fmt.Errorf("failed to get last events for %d hostnames: %w", len(hostnames), err)
	}
	defer rows.Close()

	records, err := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
	if err != nil {
		return nil, fmt.Errorf("failed to collect last events: %w", err)
	}
	result := make(map[string]map[string]*NodeHistory, len(hostnames))
	for _, record := range records {
		byType, ok := result[record.Hostname]
		if !ok {
			byType = make(map[string]*NodeHistory, len(eventTypes))
			result[record.Hostname] = byType
		}
		byType[record.EventType] = record
	}
	return result, nil
}

// NodePresence summarises one host's census record: when the fleet first
// learned it existed, and whether its most recent event was an arrival or a
// departure.
type NodePresence struct {
	Hostname   string     `db:"hostname"`
	FirstSeen  *time.Time `db:"first_seen"`
	LastSeen   *time.Time `db:"last_seen"`
	LastUnseen *time.Time `db:"last_unseen"`
}

// Departed reports whether the host's last census event was a departure, and
// when it left.
//
// SEEN and UNSEEN strictly alternate per host — RecordSeenNodes only emits SEEN
// for a host it does not already know and UNSEEN for one it does — so comparing
// the two latest events is enough to tell which state the host is in now.
func (p NodePresence) Departed() (time.Time, bool) {
	if p.LastUnseen == nil {
		return time.Time{}, false
	}
	if p.LastSeen != nil && !p.LastUnseen.After(*p.LastSeen) {
		return time.Time{}, false
	}
	return *p.LastUnseen, true
}

// NodePresences returns the census record for every host: first arrival, and
// the latest arrival and departure.
//
// Hosts churn in and out constantly, because a node whose row is not refreshed
// inside the sync window gets an UNSEEN and a SEEN on the next pass. Only the
// first arrival and the latest pair carry meaning; every intermediate flap is
// refresh noise.
func (mod *Module) NodePresences(ctx context.Context) ([]NodePresence, error) {
	return mod.nodePresences(ctx, "")
}

// nodePresences is the shared census read behind NodePresences and KnownHosts,
// so the SEEN/UNSEEN alternation rule is expressed in exactly one place.
func (mod *Module) nodePresences(ctx context.Context, clusterID string) ([]NodePresence, error) {
	queryArgs := pgx.NamedArgs{
		"tenant_uuid":       tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"event_type_seen":   SEEN,
		"event_type_unseen": UNSEEN,
	}
	clusterIDCondition := ""
	if clusterID != "" {
		clusterIDCondition = " AND cluster_id = @cluster_id"
		queryArgs["cluster_id"] = clusterID
	}
	query := `SELECT hostname,
			MIN(occurred_at) FILTER (WHERE event_type = @event_type_seen) AS first_seen,
			MAX(occurred_at) FILTER (WHERE event_type = @event_type_seen) AS last_seen,
			MAX(occurred_at) FILTER (WHERE event_type = @event_type_unseen) AS last_unseen
		FROM node_history
		WHERE tenant_uuid = @tenant_uuid AND event_type IN ( @event_type_seen, @event_type_unseen )` + clusterIDCondition +
		` GROUP BY hostname
		ORDER BY hostname`

	rows, queryErr := mod.pool.Query(ctx, query, queryArgs)
	if queryErr != nil {
		return nil, fmt.Errorf("failed to execute query: %w", queryErr)
	}
	defer rows.Close()

	presences, collectErr := pgx.CollectRows(rows, pgx.RowToStructByName[NodePresence])
	if collectErr != nil {
		return nil, fmt.Errorf("failed to collect node presence rows: %w", collectErr)
	}
	return presences, nil
}

// KnownHosts returns the hostnames currently present in a cluster: those whose
// latest census event is an arrival rather than a departure. If clusterID is
// empty the result covers every hostname the history module knows about. The
// result is sorted alphabetically.
func (mod *Module) KnownHosts(ctx context.Context, clusterID string) (hostnames []string, err error) {
	presences, err := mod.nodePresences(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	result := []string{}
	for _, presence := range presences {
		if presence.FirstSeen == nil {
			continue
		}
		if _, departed := presence.Departed(); departed {
			continue
		}
		result = append(result, presence.Hostname)
	}
	sort.Strings(result)
	return result, nil
}

// RecordSeenNodes adds SEEN history records for the indicated nodes, if they have not been seen recently.
func (mod *Module) RecordSeenNodes(ctx context.Context, workflowID string, runID string, clusterID string, hostnames []string) (countSeen int, countUnseen int, err error) {
	knownList, err := mod.KnownHosts(ctx, clusterID)
	if err != nil {
		return countSeen, countUnseen, fmt.Errorf("failed to get known hosts: %w", err)
	}
	isAlreadyKnown := make(map[string]bool, len(knownList))
	for _, k := range knownList {
		isAlreadyKnown[k] = true
	}
	records := []*NodeHistory{}

	// Add SEEN events
	isJustSeen := map[string]bool{}
	for _, hostname := range hostnames {
		isJustSeen[hostname] = true
		if isAlreadyKnown[hostname] {
			// Skip adding a new SEEN event if the node is already known to exist
			continue
		}
		records = append(records, &NodeHistory{
			ClusterID:  clusterID,
			Hostname:   hostname,
			WorkflowID: workflowID,
			RunID:      runID,
			EventType:  SEEN,
		})
		countSeen++
	}

	// Add UNSEEN events
	for hostname := range isAlreadyKnown {
		if isJustSeen[hostname] {
			continue
		}
		// A known host is not seen now, so add an UNSEEN event
		records = append(records, &NodeHistory{
			ClusterID:  clusterID,
			Hostname:   hostname,
			WorkflowID: workflowID,
			RunID:      runID,
			EventType:  UNSEEN,
		})
		countUnseen++
	}

	err = mod.BatchInsert(ctx, records)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to insert SEEN and UNSEEN event: %w", err)
	}

	return countSeen, countUnseen, nil
}

// TotalCount returns the total number of history records in the database.
func (mod *Module) TotalCount(ctx context.Context) (totalCount int, err error) {
	if err := mod.pool.QueryRow(ctx, `SELECT COUNT(*) FROM node_history WHERE tenant_uuid = @tenant_uuid`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	}).Scan(&totalCount); err != nil {
		return 0, fmt.Errorf("failed to get total event count: %w", err)
	}
	return totalCount, nil
}

// DistinctEventTypes returns the list of event types with events.
func (mod *Module) DistinctEventTypes(ctx context.Context) (states []string, err error) {
	rows, err := mod.pool.Query(ctx, `
		SELECT candidate.event_type
		FROM unnest(enum_range(NULL::node_history_event_type)) AS candidate(event_type)
		WHERE EXISTS (
			SELECT 1
			FROM node_history
			WHERE tenant_uuid = @tenant_uuid
			  AND event_type = candidate.event_type
		)`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		err = rows.Scan(&s)
		if err != nil {
			return nil, err
		}
		states = append(states, s)
	}
	return states, nil
}

// DistinctTagKeys returns all distinct top-level keys present in the tags column.
func (mod *Module) DistinctTagKeys(ctx context.Context) ([]string, error) {
	rows, err := mod.pool.Query(ctx, `SELECT DISTINCT jsonb_object_keys(tags) FROM node_history WHERE tenant_uuid = @tenant_uuid AND occurred_at >= @since AND tags IS NOT NULL AND tags != '{}' ORDER BY 1`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"since":       time.Now().Add(-distinctTagKeysLookback).UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query distinct tag keys: %w", err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// DistinctTicketStatuses returns the list of ticket statuses with events.
func (mod *Module) DistinctTicketStatuses(ctx context.Context) (statuses []string, err error) {
	rows, err := mod.pool.Query(ctx, `SELECT DISTINCT(tags->>'status') FROM node_history WHERE tenant_uuid = @tenant_uuid AND tags ? 'status' LIMIT 10`, pgx.NamedArgs{
		"tenant_uuid": tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		err = rows.Scan(&s)
		if err != nil {
			return nil, err
		}
		statuses = append(statuses, s)
	}
	return statuses, nil
}

// ExitedNodesEvents returns events of nodes that have exited breakfix in the given time range ordered by hostname (asc) and occurred_at (desc).
// The first return value is the total number of exited nodes.
// The second return value is a map of breakfix_id to a list of events.
func (mod *Module) ExitedNodesEvents(ctx context.Context, filter QueryConditions) (totalCount int, events []*NodeHistory, err error) {
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	if err := filter.Validate(); err != nil {
		return 0, nil, err
	}

	queryArgs := pgx.NamedArgs{
		"tenant_uuid": tenantUUID,
	}
	queryArgs["exited_breakfix"] = EXITED_BREAKFIX

	whereClause := " WHERE tenant_uuid = @tenant_uuid AND event_type = @exited_breakfix AND breakfix_id != 0"
	if !filter.FromTime.IsZero() {
		whereClause += " AND occurred_at >= @from"
		queryArgs["from"] = filter.FromTime.UTC()
	}
	if !filter.ToTime.IsZero() {
		whereClause += " AND occurred_at < @to"
		queryArgs["to"] = filter.ToTime.UTC()
	}

	orderByClause := " ORDER BY cluster_id, hostname, occurred_at DESC"
	limitClause := ""
	if filter.Limit > 0 {
		limitClause = " LIMIT @limit"
		queryArgs["limit"] = filter.Limit
	}
	if filter.Offset > 0 {
		limitClause += " OFFSET @offset"
		queryArgs["offset"] = filter.Offset
	}

	// Execute the count and actual queries in parallel
	var wg sync.WaitGroup
	wg.Add(2)
	errs := make(chan error, 2)
	go func() {
		defer wg.Done()
		// Get total count of events for nodes exited breakfix in the given time range
		row := mod.pool.QueryRow(ctx, `SELECT COUNT(id) FROM node_history WHERE tenant_uuid = @tenant_uuid AND breakfix_id IN (
			SELECT DISTINCT(breakfix_id) FROM node_history`+whereClause+`)`, queryArgs)
		scanErr := row.Scan(&totalCount)
		if scanErr != nil {
			errs <- fmt.Errorf("failed to get total count of exited node's events: %w", scanErr)
		}
	}()
	go func() {
		defer wg.Done()
		query := `WITH exited_breakfix_ids AS (
			SELECT DISTINCT(breakfix_id)
			FROM node_history` + whereClause + `
		)
		SELECT id, created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id
		FROM node_history
		WHERE tenant_uuid = @tenant_uuid AND breakfix_id IN (SELECT * FROM exited_breakfix_ids)` + orderByClause + limitClause

		rows, queryErr := mod.pool.Query(ctx, query, queryArgs)
		if queryErr != nil {
			errs <- fmt.Errorf("failed to execute exited nodes query: %w", queryErr)
			return
		}
		defer rows.Close()
		events, queryErr = pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
		if queryErr != nil {
			errs <- fmt.Errorf("failed to collect exited nodes events: %w", queryErr)
		}
	}()
	wg.Wait()
	close(errs)
	firstErr := <-errs
	if firstErr != nil {
		return 0, nil, firstErr
	}

	return totalCount, events, nil
}

// BrokenNodeCountOverTime returns the count of nodes that were in breakfix at different points in time.
// It takes a time range (start to end) and divides it into buckets of the specified size.
// Returns a slice of counts, where each count represents the number of nodes in breakfix at that time bucket.
func (mod *Module) BrokenNodeCountOverTime(ctx context.Context, start, end time.Time, bucketSize time.Duration) ([]int, error) {
	if start.After(end) {
		return nil, fmt.Errorf("start time must be before end time")
	}
	if bucketSize <= 0 {
		return nil, fmt.Errorf("bucket size must be positive")
	}

	// Calculate number of buckets
	bucketCount := int((end.Sub(start) + bucketSize - 1) / bucketSize)
	if bucketCount == 0 {
		return []int{}, nil
	}

	// Limit the number of buckets to prevent excessive results
	if bucketCount > 128 {
		return nil, fmt.Errorf("too many buckets (%d), reduce time range or increase bucket size", bucketCount)
	}

	// Single query to get counts for all buckets
	// passes tests, avoids making N queries.
	//
	query := `
	WITH time_buckets AS (
		SELECT generate_series(@start::timestamptz, @end::timestamptz - interval '1 second', @bucket_interval::interval) AS bucket_time
	),
	nodes_with_breakfix AS (
		SELECT DISTINCT cluster_id, hostname 
		FROM node_history 
		WHERE tenant_uuid = @tenant_uuid AND event_type = @entered_breakfix AND breakfix_id != 0
	),
	node_breakfix_status AS (
		SELECT 
			tb.bucket_time,
			nh.cluster_id,
			nh.hostname,
			(
				SELECT MAX(breakfix_id)
				FROM node_history nh2
				WHERE nh2.cluster_id = nh.cluster_id
				  AND nh2.hostname = nh.hostname
				  AND nh2.tenant_uuid = @tenant_uuid
				  AND nh2.event_type = @entered_breakfix
				  AND nh2.occurred_at <= tb.bucket_time
			) as latest_breakfix_id
		FROM time_buckets tb
		LEFT JOIN nodes_with_breakfix nh ON true
	),
	exits AS (
		SELECT breakfix_id, MIN(occurred_at) as exit_time
		FROM node_history
		WHERE tenant_uuid = @tenant_uuid AND event_type = @exited_breakfix
		GROUP BY breakfix_id
	)
	SELECT 
		tb.bucket_time,
		COALESCE(counts.node_count, 0) as node_count
	FROM time_buckets tb
	LEFT JOIN (
		SELECT 
			nbs.bucket_time,
			COUNT(CASE 
				WHEN nbs.latest_breakfix_id IS NOT NULL 
				AND (e.exit_time IS NULL OR e.exit_time > nbs.bucket_time) 
				THEN 1 
			END) as node_count
		FROM node_breakfix_status nbs
		LEFT JOIN exits e ON nbs.latest_breakfix_id = e.breakfix_id
		WHERE nbs.cluster_id IS NOT NULL
		GROUP BY nbs.bucket_time
	) counts ON tb.bucket_time = counts.bucket_time
	ORDER BY tb.bucket_time
	`

	queryArgs := pgx.NamedArgs{
		"tenant_uuid":      tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"start":            start,
		"end":              end,
		"bucket_interval":  fmt.Sprintf("%d seconds", int(bucketSize.Seconds())),
		"entered_breakfix": ENTERED_BREAKFIX,
		"exited_breakfix":  EXITED_BREAKFIX,
	}

	rows, err := mod.pool.Query(ctx, query, queryArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to query broken nodes over time: %w", err)
	}
	defer rows.Close()

	result := make([]int, 0, bucketCount)
	for rows.Next() {
		var bucketTime time.Time
		var count int
		if err := rows.Scan(&bucketTime, &count); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		result = append(result, count)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return result, nil
}

// BrokenNodeCountOverTimeWithTimestamps is a variant that returns both timestamps and counts for easier charting.
// Returns parallel slices of timestamps and counts.
func (mod *Module) BrokenNodeCountOverTimeWithTimestamps(ctx context.Context, start, end time.Time, bucketSize time.Duration) ([]time.Time, []int, error) {
	counts, err := mod.BrokenNodeCountOverTime(ctx, start, end, bucketSize)
	if err != nil {
		return nil, nil, err
	}

	// Generate timestamps for the buckets
	timestamps := make([]time.Time, len(counts))
	i := 0
	for t := start; t.Before(end) && i < len(counts); t = t.Add(bucketSize) {
		timestamps[i] = t
		i++
	}

	return timestamps, counts, nil
}

// EventCountOverTimeByType returns the count of events per event type over time buckets.
// It takes a time range (start to end), bucket size, and list of event types to track.
// Returns timestamps slice and a map where keys are event types and values are slices of counts per bucket.
func (mod *Module) EventCountOverTimeByType(ctx context.Context, start, end time.Time, bucketSize time.Duration, eventTypes []string) ([]time.Time, map[string][]int, error) {
	if start.After(end) {
		return nil, nil, fmt.Errorf("start time must be before end time")
	}
	if bucketSize <= 0 {
		return nil, nil, fmt.Errorf("bucket size must be positive")
	}
	if len(eventTypes) == 0 {
		return nil, nil, fmt.Errorf("at least one event type must be specified")
	}

	// Calculate number of buckets
	bucketCount := int((end.Sub(start) + bucketSize - 1) / bucketSize)
	if bucketCount == 0 {
		return []time.Time{}, map[string][]int{}, nil
	}

	// Limit the number of buckets to prevent excessive results
	if bucketCount > 128 {
		return nil, nil, fmt.Errorf("too many buckets (%d), reduce time range or increase bucket size", bucketCount)
	}

	// Query to count events by type for each time bucket
	query := `
	WITH time_buckets AS (
		SELECT generate_series(@start::timestamptz, @end::timestamptz - interval '1 second', @bucket_interval::interval) AS bucket_time
	),
	event_counts AS (
		SELECT
			tb.bucket_time,
			nh.event_type,
			COUNT(nh.id) as event_count
		FROM time_buckets tb
		LEFT JOIN node_history nh ON
			nh.occurred_at >= tb.bucket_time
			AND nh.occurred_at < tb.bucket_time + @bucket_interval::interval
			AND nh.tenant_uuid = @tenant_uuid
			AND nh.event_type = ANY(@event_types)
		GROUP BY tb.bucket_time, nh.event_type
	)
	SELECT
		bucket_time,
		event_type,
		COALESCE(event_count, 0) as event_count
	FROM event_counts
	WHERE event_type IS NOT NULL
	ORDER BY bucket_time, event_type
	`

	queryArgs := pgx.NamedArgs{
		"tenant_uuid":     tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID),
		"start":           start,
		"end":             end,
		"bucket_interval": fmt.Sprintf("%d seconds", int(bucketSize.Seconds())),
		"event_types":     eventTypes,
	}

	rows, err := mod.pool.Query(ctx, query, queryArgs)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to query event counts over time: %w", err)
	}
	defer rows.Close()

	// Initialize result map with empty slices for each event type
	result := make(map[string][]int, len(eventTypes))
	for _, et := range eventTypes {
		result[et] = make([]int, bucketCount)
	}

	// Generate timestamps for the buckets
	timestamps := make([]time.Time, bucketCount)
	for i := 0; i < bucketCount; i++ {
		timestamps[i] = start.Add(time.Duration(i) * bucketSize)
	}

	// Fill in the counts from query results
	for rows.Next() {
		var bucketTime time.Time
		var eventType string
		var count int
		if err := rows.Scan(&bucketTime, &eventType, &count); err != nil {
			return nil, nil, fmt.Errorf("failed to scan row: %w", err)
		}

		// Find the bucket index for this timestamp
		bucketIdx := int(bucketTime.Sub(start) / bucketSize)
		if bucketIdx >= 0 && bucketIdx < bucketCount {
			if _, ok := result[eventType]; ok {
				result[eventType][bucketIdx] = count
			}
		}
	}

	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("error iterating rows: %w", err)
	}

	return timestamps, result, nil
}

// ScreenTestNodesForHosts returns the most recent SCREENTEST event for the specified hosts within a cluster.
// Only hosts that have SCREENTEST events are included. Results are ordered by hostname.
func (mod *Module) ScreenTestNodesForHosts(ctx context.Context, clusterID string, hostnames []string) ([]*NodeHistory, error) {
	if len(hostnames) == 0 {
		return nil, nil
	}
	if clusterID == "" {
		return nil, errors.New("clusterID cannot be empty")
	}

	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)
	// Query for the most recent SCREENTEST event for each specified host in the cluster
	rows, queryErr := mod.pool.Query(ctx,
		`WITH latest_screentest AS (
			SELECT DISTINCT ON (hostname) 
				id, created_at, occurred_at, hostname, workflow_id, run_id, event_type, tags, breakfix_id, cluster_id
			FROM node_history
			WHERE event_type = $1 AND cluster_id = $2 AND hostname = ANY($3) AND tenant_uuid = $4
			ORDER BY hostname, occurred_at DESC, id DESC
		)
		SELECT * FROM latest_screentest`, SCREENTEST, clusterID, hostnames, tenantUUID)
	if queryErr != nil {
		return nil, fmt.Errorf("failed to execute query: %w", queryErr)
	}
	defer rows.Close()
	records, collectErr := pgx.CollectRows(rows, pgx.RowToAddrOfStructByName[NodeHistory])
	if collectErr != nil {
		return nil, fmt.Errorf("failed to collect query results: %w", collectErr)
	}

	return records, nil
}

// NodeIdentifier identifies a node in history workflow lookups.
type NodeIdentifier struct {
	Hostname  string
	ClusterID string
}

// NodeWorkflow associates a node with its active breakfix workflow.
type NodeWorkflow struct {
	NodeIdentifier
	WorkflowID string
	RunID      string
}

// ActiveWorkflowsForNodes returns the current workflow execution for nodes that are currently in an
// active breakfix (most recent breakfix has no EXITED_BREAKFIX event). Only nodes with active
// breakfixes are returned.
func (mod *Module) ActiveWorkflowsForNodes(ctx context.Context, nodes []NodeIdentifier) ([]NodeWorkflow, error) {
	if len(nodes) == 0 {
		return nil, nil
	}

	hostnames := make([]string, len(nodes))
	clusterIDs := make([]string, len(nodes))
	for i, n := range nodes {
		hostnames[i] = n.Hostname
		clusterIDs[i] = n.ClusterID
	}
	tenantUUID := tenantcontext.ResolveUUIDFromContextWithDefault(ctx, tenant.DefaultTenantUUID)

	// For each requested (hostname, cluster_id) pair, find the most recent breakfix that has no
	// EXITED_BREAKFIX event and return the newest event in that breakfix. The newest event carries
	// the current workflow execution after restarts, while ENTERED_BREAKFIX may still point at the
	// original run.
	query := `
		WITH node_pairs AS (
			SELECT * FROM UNNEST(@hostnames::text[], @cluster_ids::text[]) AS t(hostname, cluster_id)
		),
		entered_breakfix AS (
			SELECT DISTINCT np.hostname, np.cluster_id, nh.breakfix_id
			FROM node_pairs np
			JOIN node_history nh ON nh.hostname = np.hostname AND nh.cluster_id = np.cluster_id
			WHERE nh.tenant_uuid = @tenant_uuid AND nh.breakfix_id != 0 AND nh.event_type = @entered_breakfix
		),
		latest_breakfix AS (
			SELECT eb.hostname, eb.cluster_id, MAX(eb.breakfix_id) AS breakfix_id
			FROM entered_breakfix eb
			GROUP BY eb.hostname, eb.cluster_id
		),
		active_breakfix AS (
			SELECT lb.hostname, lb.cluster_id, lb.breakfix_id
			FROM latest_breakfix lb
			WHERE NOT EXISTS (
				SELECT 1 FROM node_history nh
				WHERE nh.hostname = lb.hostname
					AND nh.cluster_id = lb.cluster_id
					AND nh.breakfix_id = lb.breakfix_id
					AND nh.tenant_uuid = @tenant_uuid
					AND nh.event_type = @exited_breakfix
			)
		)
		SELECT DISTINCT ON (ab.hostname, ab.cluster_id)
			ab.hostname, ab.cluster_id, nh.workflow_id, nh.run_id
		FROM active_breakfix ab
		JOIN node_history nh ON nh.hostname = ab.hostname AND nh.cluster_id = ab.cluster_id AND nh.breakfix_id = ab.breakfix_id
		WHERE nh.tenant_uuid = @tenant_uuid
		ORDER BY ab.hostname, ab.cluster_id, nh.occurred_at DESC, nh.id DESC`

	rows, err := mod.pool.Query(ctx, query, pgx.NamedArgs{
		"hostnames":        hostnames,
		"cluster_ids":      clusterIDs,
		"tenant_uuid":      tenantUUID,
		"entered_breakfix": ENTERED_BREAKFIX,
		"exited_breakfix":  EXITED_BREAKFIX,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query active workflows for nodes: %w", err)
	}
	defer rows.Close()

	var results []NodeWorkflow
	for rows.Next() {
		var m NodeWorkflow
		if err := rows.Scan(&m.Hostname, &m.ClusterID, &m.WorkflowID, &m.RunID); err != nil {
			return nil, fmt.Errorf("failed to scan active workflow mapping: %w", err)
		}
		results = append(results, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating active workflow rows: %w", err)
	}

	return results, nil
}

// increments the history events counter with relevant attributes
func (mod *Module) countHistoryEvent(ctx context.Context, rec *NodeHistory) {
	if mod.historyEventsCounter == nil {
		return
	}

	// standard labels
	attrs := []attribute.KeyValue{}
	if rec.EventType != "" {
		attrs = append(attrs, attribute.String("event_type", rec.EventType))
	}
	if rec.ClusterID != "" {
		attrs = append(attrs, attribute.String("cluster_id", rec.ClusterID))
	}

	// include optional tag-based labels
	tagKeys := []string{"model", "failure", "resolved", "status"}
	for _, tagKey := range tagKeys {
		if v := rec.Tags[tagKey]; v != "" {
			attrs = append(attrs, attribute.String(tagKey, v))
		}
	}
	mod.historyEventsCounter.Add(ctx, 1, metric.WithAttributes(attrs...))
}

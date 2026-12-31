// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	cron "github.com/robfig/cron/v3"
	temporal_enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/agent"
	nodehistory "github.com/dsx-ai-factory/remediation-orchestrator/modules/history"
	httpmodule "github.com/dsx-ai-factory/remediation-orchestrator/modules/http"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/results"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sniff"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/slurm/slurmutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/knowledge"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalindexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflownames"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	ScopeScreentestView   = rbac.ScopeScreentestView
	ScopeScreentestManage = rbac.ScopeScreentestManage
)

// ResultsStoreProvider defines the interface for reading screen test results.
// This interface enables dependency injection and mocking in tests.
// The concrete implementation is results.Store from the results/ package.
type ResultsStoreProvider interface {
	// GetResultsBySummaryID retrieves all test results for a summary.
	GetResultsBySummaryID(ctx context.Context, summaryID int64) ([]*results.ScreentestRunResult, error)
	// GetResultsBySummaryIDPaginated retrieves test results with DB-level sorting, filtering, and pagination.
	GetResultsBySummaryIDPaginated(ctx context.Context, opts results.GetResultsBySummaryIDArgs) (*results.GetResultsBySummaryIDResult, error)
	// GetFailuresBySummaryID retrieves all failures across all results for a summary.
	GetFailuresBySummaryID(ctx context.Context, summaryID int64) ([]*results.ScreentestTestFailure, error)
	// GetFailedTestNames returns the names of failed tests for a summary.
	GetFailedTestNames(ctx context.Context, summaryID int64) ([]string, error)
	// GetFailuresByResultID retrieves failure details for a specific result.
	GetFailuresByResultID(ctx context.Context, resultID int64) ([]*results.ScreentestTestFailure, error)
	// GetNodesByResultID retrieves node information for a specific result.
	GetNodesByResultID(ctx context.Context, resultID int64) ([]*results.ScreentestRunResultNode, error)
	// GetFailureCategorySummary returns a count of failures by category.
	GetFailureCategorySummary(ctx context.Context, summaryID int64) (map[string]int, error)
	// GetTests retrieves recent failed/errored tests with filtering, sorting, and pagination.
	GetTests(ctx context.Context, opts results.GetTestsOptions) (*results.GetTestsResult, error)
	// GetTestResults retrieves test results keyed by datacenter node ID, for the JSON API.
	GetTestResults(ctx context.Context, opts results.GetTestResultsOptions) (*results.GetTestResultsPage, error)
	// GetNodeHealthHistory retrieves node health history with cursor-based pagination.
	GetNodeHealthHistory(ctx context.Context, offsetID int64, limit int) ([]*results.NodeHealthHistory, error)
	// GetMaxNodeHealthHistoryID returns the high-water mark from screentest_node_health.
	GetMaxNodeHealthHistoryID(ctx context.Context) (int64, error)
	// UpsertNodeHealth persists normalized node health records (delete on reset, upsert otherwise).
	UpsertNodeHealth(ctx context.Context, records []*results.NodeHealthHistory) error
	// GetSummariesForWorkflow retrieves test summaries for an orchestration workflow with pagination.
	GetSummariesForWorkflow(ctx context.Context, orchestrationWorkflowID string, page int, pageSize int) ([]*results.ScreentestRunSummary, int, error)
	// GetFailedTestNamesForSummaries batch fetches failed test names for multiple summaries.
	GetFailedTestNamesForSummaries(ctx context.Context, summaryIDs []int64) (map[int64][]string, error)
	// InsertNodeHealthHistory inserts node health history records and returns inserted IDs.
	InsertNodeHealthHistory(ctx context.Context, records []*results.NodeHealthHistory) ([]int64, error)
	// GetScreenTestProcessStatuses retrieves process statuses for the given datacenter node IDs.
	GetScreenTestProcessStatuses(ctx context.Context, datacenterNodeIDs []string) ([]*results.ScreenTestProcessStatus, error)
	// GetNodesForSummaries batch-fetches per-node participation data for multiple summaries.
	GetNodesForSummaries(ctx context.Context, summaryIDs []int64) (map[int64][]*results.NodeWithStatus, error)
	// GetTestResultsWithNodes batch-fetches test results with per-node status for building matrices/breakdowns.
	GetTestResultsWithNodes(ctx context.Context, summaryIDs []int64) ([]*results.TestResultWithNode, error)
	// GetScreenTestRunOutputReportsByRunID retrieves parsed per-test result rows for a child run.
	GetScreenTestRunOutputReportsByRunID(ctx context.Context, args *results.GetScreenTestRunOutputReportsByRunIDOptions) ([]*results.ScreenTestRunOutputReport, error)
	// GetSummaryGroupContext links summaries to their orchestration group and phase via screentest_history.
	GetSummaryGroupContext(ctx context.Context, runIDs []string) (map[string]*results.GroupContext, error)
	// ClassifyTestResults classifies test results as transient failures or false positives.
	// For false positives, cascades status to PASSED on results, nodes, and summary counts.
	ClassifyTestResults(ctx context.Context, resultIDs []int64, category, reason, performedBy string) ([]*results.ScreentestOverride, error)
	// GetOverrides returns override history grouped by result_id.
	GetOverrides(ctx context.Context, resultIDs []int64) (map[int64][]*results.ScreentestOverride, error)
	// GetScreentestRunSummary retrieves a parsed summary by run ID.
	GetScreentestRunSummary(ctx context.Context, runID string) (*results.ParsedSummary, error)
	// GetResults batch-fetches all test results for multiple summaries.
	GetResults(ctx context.Context, summaryIDs []int64) (map[int64][]*results.ScreentestRunResult, error)
	// GetSummariesForExecution returns the tenant's summaries for exactly one
	// workflow/run pair, oldest first, or an empty slice when it has none.
	GetSummariesForExecution(ctx context.Context, workflowID, runID string) ([]*results.ScreentestRunSummary, error)
	// GetMetricOutcomes returns insertion-ordered outcomes by result ID, preserving NULLs.
	// Results without metrics are absent.
	GetMetricOutcomes(ctx context.Context, summaryID int64) (map[int64][]*bool, error)
	// GetFailures batch-fetches all failure details for multiple summaries.
	GetFailures(ctx context.Context, summaryIDs []int64) (map[int64][]*results.ScreentestTestFailure, error)
	// GetFailuresForWorkflow retrieves one page of an orchestration's failures, for the JSON API.
	GetFailuresForWorkflow(ctx context.Context, orchestrationWorkflowID string, page, pageSize int) (*results.GetFailuresForWorkflowPage, error)
	// GetSummaryByID returns one summary of the caller's tenant.
	GetSummaryByID(ctx context.Context, summaryID int64) (*results.ScreentestRunSummary, error)
	// GetArtifactPathByResultID returns the S3 object key for the artifact of a test result.
	GetArtifactPathByResultID(ctx context.Context, resultID int64) (string, error)
	// GetArtifactsForSummaries batch-fetches v2 run-level artifacts for multiple summaries.
	GetArtifactsForSummaries(ctx context.Context, summaryIDs []int64) (map[int64][]*results.ScreentestRunArtifact, error)
	// GetArtifactByID returns the v2 run-level artifact for a given
	// bigserial id. The compound PK is (tenant_uuid, id).
	GetArtifactByID(ctx context.Context, id int64) (*results.ScreentestRunArtifact, error)
	// GetArtifactsForWorkflow retrieves one page of an orchestration's run-level artifacts, for the JSON API.
	GetArtifactsForWorkflow(ctx context.Context, orchestrationWorkflowID string, page, pageSize int) (*results.GetArtifactsForWorkflowPage, error)
	// GetScreenTestReports returns screen test reports for a given hostname within a workflow.
	GetScreenTestReports(ctx context.Context, args *results.GetScreenTestReportsOptions) (*results.GetScreenTestReportsResult, error)
	// GetTestMetricMap returns a map of test_name → sorted metric names for tests with numeric metrics.
	// The map is non-nil on success, so callers can serialize it without a nil guard.
	GetTestMetricMap(ctx context.Context) (map[string][]string, error)
	// GetMetricTrend returns scatter, trend, histogram, box-plot, and summary stats for a metric.
	GetMetricTrend(ctx context.Context, opts results.MetricTrendOptions) (*results.MetricTrendResult, error)
	// GetOutliers returns metric observations outside active dynamic thresholds within the lookback window.
	// The second return is true when the row cap was hit.
	GetOutliers(ctx context.Context, lookbackDays int) ([]results.OutlierResult, bool, error)
	// GetAvailableConfigPairs returns distinct (hw_config, sw_config) tuples
	// observed on the same run, sorted by (hardware_config, software_config).
	GetAvailableConfigPairs(ctx context.Context) ([]results.ConfigPair, error)
	// GetMetricAggregatesForConfigs returns per-(test, metric, hw_config, sw_config)
	// aggregates restricted to the supplied (hw, sw) tuples.
	GetMetricAggregatesForConfigs(ctx context.Context, configs []results.ConfigPair) ([]results.MetricAggregate, error)
	// GetThresholdForMetric returns the active threshold for (testName, metricName),
	// preferring a per-config match when both configs are non-empty; wraps
	// results.ErrThresholdNotFound when none exists.
	GetThresholdForMetric(ctx context.Context, testName, metricName, hwConfig, swConfig string) (*results.DynamicThreshold, error)
}

// NodeRegistryProvider abstracts the noderegistry module dependency.
type NodeRegistryProvider interface {
	ListNodesWithFilters(ctx workflow.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error)
	ListNodesWithFiltersCtx(ctx context.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error)
	ListCategoryNamesCtx(ctx context.Context) ([]string, error)
	GetNodeByHostnameCtx(ctx context.Context, clusterID, hostname string) (*noderegistry.DatacenterNode, error)
	WaitForNodeRegistryUpdate(ctx workflow.Context) error
}

// NicoProvider reports the raw instances in a data hall; screentest projects
// its claimed-node view on top. Satisfied by the nico module.
type NicoProvider interface {
	ListInstancesCtx(ctx context.Context, dataHall, status string) ([]*nico.Instance, error)
	// DataHallContexts describes the data halls a selection may scope to.
	DataHallContexts() []*nico.DataHallContext
	GetInstance(ctx workflow.Context, args nico.GetInstanceArgs) (*nico.GetInstanceResult, error)
	// The workflow-side entries below back the claim workflow, which owns the
	// claim semantics while nico stays a raw instance source.
	FindMachine(ctx workflow.Context, machineID string) (*nico.GetMachineResult, error)
	GetVPC(ctx workflow.Context, args nico.GetVPCArgs) (*nico.GetVPCResult, error)
	ResolveScreeningOperatingSystem(ctx workflow.Context, dataHall string) (*nico.OperatingSystem, error)
	CreateRepairInstance(ctx workflow.Context, args nico.CreateRepairInstanceArgs) (*nico.CreateRepairInstanceResult, error)
}

// PresignedURLProvider generates time-limited download URLs for S3 objects.
type PresignedURLProvider interface {
	CreateReadOnlyPresignedURLDirect(ctx context.Context, path string, duration time.Duration, l *slog.Logger) (*objectstore.PresignedRequest, error)
}

// SlackSender abstracts sending Slack messages from a Temporal workflow context.
type SlackSender interface {
	SendMessage(ctx workflow.Context, message string, channel string) error
	SendMessageToThread(ctx workflow.Context, message string, channel string) (string, error)
	ReplyToThread(ctx workflow.Context, message string, channel string, threadTS string) error
	LookupUserByEmail(ctx workflow.Context, email string) (string, error)
}

// SlackDirectSender sends Slack messages from activity/non-workflow code.
type SlackDirectSender interface {
	SendMessageToThreadCtx(ctx context.Context, message string, channel string) (string, error)
	ReplyToThreadCtx(ctx context.Context, message string, channel string, threadTS string) error
	LookupUserByEmailCtx(ctx context.Context, email string) (string, error)
}

// TopologyProvider is the interface that the screentest module requires for
// cluster topology. It references no slurm types, so non-slurm deployments
// can supply an alternate implementation (e.g. LaunchLayer domain membership).
type TopologyProvider interface {
	// GetTopologyCtx fetches the topology of the cluster.
	// Implementations must return a non-nil topology on success.
	GetTopologyCtx(ctx context.Context) (*topology.Topology, error)

	// GetTopologyHierarchyCtx returns the topology as explicit domain, rack,
	// and node containment scopes. Summary and detail pages use this instead of
	// re-deriving membership from provider-specific block representations.
	GetTopologyHierarchyCtx(ctx context.Context) (*topology.Hierarchy, error)

	// GetHostnamesInDomain returns every hostname that shares a topology domain
	// with the given hostname. Used by pipeline_reset_domain to bound a reset
	// to one domain via the topology source of truth.
	GetHostnamesInDomain(ctx context.Context, hostname string) ([]string, error)

	// GetDomainName returns the domain a hostname belongs to. Returns
	// topology.ErrRackNamingNotConfigured when the deployment cannot answer
	// for any hostname, and wraps topology.ErrNoDomainForHostname when only
	// this hostname cannot be placed. Callers skip on those two and propagate
	// everything else, so a failure to answer must not wrap either sentinel.
	GetDomainName(ctx context.Context, hostname string) (string, error)

	// GetNodeLocation returns a hostname's domain and rack placement from the
	// provider's naming scheme or membership data rather than from the current
	// topology, so hosts that have left the cluster still resolve. RackName is
	// empty when the provider has no rack placement for the host. Same error
	// contract as GetDomainName: topology.ErrRackNamingNotConfigured when the
	// deployment cannot answer for any hostname, a wrapped
	// topology.ErrNoDomainForHostname when only this hostname cannot be placed,
	// and neither sentinel on a failure to answer.
	GetNodeLocation(ctx context.Context, hostname string) (topology.NodeLocation, error)

	// GetNodeLocations places every hostname in one read, so a caller with a
	// whole population pays for one lookup instead of one per host. A hostname
	// the provider cannot place is absent from the map. Returns
	// topology.ErrRackNamingNotConfigured when the deployment cannot answer
	// for any hostname, and any other error is a failure to answer. Empty
	// input returns an empty map
	GetNodeLocations(ctx context.Context, hostnames []string) (map[string]topology.NodeLocation, error)
}

// SlurmProvider is the slurm-specific remainder of the screentest module's
// node dependency: reservation listing and reservation/state-filtered node
// selection.
type SlurmProvider interface {
	// GetNodesCtx fetches nodes with pagination and filtering. Only used for
	// selections that need slurm semantics (reservation/state filters);
	// everything else lists nodes through NodeRegistryProvider.
	GetNodesCtx(ctx context.Context, paginationArgs slurm.PaginationArgs, nodeFilters slurm.NodeFilters) (*slurm.PaginatedNodes, error)

	// GetActiveReservationsCtx returns a list of all active SLURM reservations with full details
	GetActiveReservationsCtx(ctx context.Context) ([]*slurm.Reservation, error)
}

// NodePresenceProvider reports when each host entered and left the node
// census. node_history belongs to the history module, which owns the
// SEEN/UNSEEN alternation the presence record encodes.
//
// Optional: only the burnup chart reads it, so a deployment without the
// history module keeps the rest of screentest and 404s that one page.
type NodePresenceProvider interface {
	// NodePresences returns every host's first arrival and its latest arrival
	// and departure.
	NodePresences(ctx context.Context) ([]nodehistory.NodePresence, error)
}

type NodeGroup struct {
	ID    string   `json:"id"`
	Nodes []string `json:"nodes"`
}

func (ng *NodeGroup) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id":    scriptrt.MakeStarValue("the id of the node group", ng.ID),
		"nodes": scriptrt.MakeStarValue("the nodes in the node group", ng.Nodes),
	}
}

// LaunchArgDefinition defines a single keyword argument
type LaunchArgDefinition struct {
	Name        string `json:"name"`        // The argument name
	Type        string `json:"type"`        // "string", "number", or "boolean"
	Default     any    `json:"default"`     // Default value for the argument
	Description string `json:"description"` // Optional description for the UI
	// Optional UI metadata (backward-compatible: absent fields render as before).
	Group       string   `json:"group,omitempty"`       // Form section this arg renders under; empty = ungrouped
	Choices     []string `json:"choices,omitempty"`     // Legal values for a string arg (renders as a select)
	Multi       bool     `json:"multi,omitempty"`       // With Choices: multi-select; the VALUE stays a comma-separated string
	Order       *int     `json:"order,omitempty"`       // Render-order hint (lower first); absent = self-organize alphabetically after ordered args
	Multiline   bool     `json:"multiline,omitempty"`   // String args without choices: always render a textarea
	Placeholder string   `json:"placeholder,omitempty"` // HTML placeholder hint on text/number/textarea inputs; not for boolean args
}

func (k *LaunchArgDefinition) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"name":        scriptrt.MakeStarValue("the name of the keyword argument", k.Name),
		"type":        scriptrt.MakeStarValue("the type of the keyword argument (string, number, boolean)", k.Type),
		"default":     scriptrt.MakeStarValue("the default value of the keyword argument", k.Default),
		"description": scriptrt.MakeStarValue("the description of the keyword argument (optional)", k.Description),
		"group":       scriptrt.MakeStarValue("the UI form section for the keyword argument (optional)", k.Group),
		"choices":     scriptrt.MakeStarValue("the legal values for a string argument (optional; renders as a select)", k.Choices),
		"multi":       scriptrt.MakeStarValue("whether choices is a multi-select whose value is a comma-separated string (optional)", k.Multi),
		"order":       scriptrt.MakeStarValue("the render-order hint, lower first (-1 = unset/self-organize)", k.orderOrUnset()),
		"multiline":   scriptrt.MakeStarValue("whether a string argument always renders as a textarea (optional)", k.Multiline),
		"placeholder": scriptrt.MakeStarValue("the HTML placeholder hint for text/number/textarea inputs (optional)", k.Placeholder),
	}
}

func (k *LaunchArgDefinition) orderOrUnset() int {
	if k.Order == nil {
		return -1
	}
	return *k.Order
}

// LaunchArgsConfig defines the available launch args for an entrypoint
type LaunchArgsConfig []*LaunchArgDefinition

const (
	// ScreenTestEntrypoint is the entrypoint type for multi-rack screen testing
	ScreenTestEntrypoint scriptrt.EntrypointType = "screen_test"

	// ScreenTestEntrypointPrefix is the prefix we add to an entrypoint to differentiate a screentest entrypoint from a regular entrypoint.
	// The prefix is added when we are registering the entrypoint with core.RegisterEntrypoint().
	// It is defined in testnames because the pipeline reset store normalizes against it too.
	ScreenTestEntrypointPrefix = testnames.ScreenTestEntrypointPrefix

	// ScreenTestPresetOptionsKey is the entrypoint options key for a screentest entrypoint's preset configuration
	ScreenTestPresetOptionsKey = "preset_config"

	// ScreenTestLaunchArgsOptionsKey is the entrypoint options key for a screentest entrypoint's launch args configuration
	ScreenTestLaunchArgsOptionsKey = "launch_args_config"

	// ScreenTestCanLaunchOptionsKey is the entrypoint options key for a screentest entrypoint's can launch configuration
	ScreenTestCanLaunchOptionsKey = "can_launch"

	// ScreenTestNodeLockModeOptionsKey is the entrypoint options key for a screentest entrypoint's node lock mode
	ScreenTestNodeLockModeOptionsKey = "node_lock_mode"

	// ScreenTestContractOptionsKey identifies the validator's declared input/output protocol.
	ScreenTestContractOptionsKey = "contract"

	screenTestFrameworkNameOptionsKey = "framework_name"

	// ModuleName is the name screentest registers under and its config table.
	ModuleName = "screentest"

	ScreenTestOrchestrationWorkflowName = workflownames.ScreenTestOrchestration
	ScreenTestPhaseWorkflowName         = workflownames.ScreenTestPhase

	// Memo field keys for workflow metadata
	MemoKeyScriptName     = "ScriptName"
	MemoKeyScriptID       = "ScriptID"
	MemoKeyEntrypointName = "EntrypointName"

	// e2e touchless pipeline tag
	E2ETouchlessPipelineTag = pipeline.E2ETouchlessPipelineTag

	// MaxWorkflowIDLength bounds workflow IDs derived in screen test workflows:
	// Temporal on Postgres stores workflow_id as VARCHAR(255), and a longer ID
	// passes API validation but never persists, so the start hangs
	MaxWorkflowIDLength = 255

	// legacyMaxWorkflowIDLength is Temporal's API bound, which histories recorded
	// before the Postgres bound keep using on replay
	legacyMaxWorkflowIDLength = 999

	// Runtime config defaults applied by applyRuntimeDefaults when the operator
	// leaves a field unset. These are the single source of truth for both the
	// runtime and the onboarding form's pre-filled values; init_test.go asserts
	// the form's Default values match these so the two cannot drift.
	defaultMaxParallelTests              = 50
	defaultMaxParallelTestsCap           = 5000
	defaultRetryAttempts                 = 3
	defaultNodeLockCleanupInterval       = 10 * time.Minute
	defaultSyncNodeHealthHistoryInterval = 30 * time.Minute
	defaultMinSamplesForThreshold        = 50
)

// ModuleConfig configures the screentest module.
//
// Every field carries a json tag mirroring its toml tag (matching ssh/command):
// the onboarding create path marshals the parsed TOML table to JSON before
// ParseConfig (server.go), so a missing json tag would silently drop that field
// on create. The two time.Duration fields are decoded by the custom UnmarshalJSON
// below, which accepts either a Go duration string ("10m", from the onboarding
// form) or an integer number of nanoseconds (how encoding/json marshals a
// time.Duration), so a ModuleConfig round-trips through json.Marshal/Unmarshal.
//
// omitempty drops a zero or false on Marshal, so a re-marshaled struct cannot
// tell an explicitly-set 0/false from an unset field. A day-2 config-edit UI
// must reconstruct a form's current values from the persisted TOML, not from
// json.Marshal.
type ModuleConfig struct {
	// GroupingStrategiesDisabled prevents the listed grouping strategies from appearing in the launch form
	GroupingStrategiesDisabled []string `toml:"disable_grouping_strategies" json:"disable_grouping_strategies,omitempty"`
	// GroupingStrategiesEnabled allows only the listed grouping strategies. Overrides the Disabled strategies if supplied
	GroupingStrategiesEnabled []string `toml:"enable_grouping_strategies" json:"enable_grouping_strategies,omitempty"`

	// MaxParallelTests is the default maximum number of parallel test executions
	MaxParallelTests int `toml:"max_parallel_tests" json:"max_parallel_tests,omitempty"`
	// MaxParallelTestsCap is the maximum value a user can set for parallel test executions
	MaxParallelTestsCap int `toml:"max_parallel_tests_cap" json:"max_parallel_tests_cap,omitempty"`
	// RetryAttempts is the default number of retry attempts for failed tests.
	// A pointer so an omitted value (nil) takes the runtime default while an
	// explicit 0 is honored as "no retries"; the plain-int fields cannot express
	// 0 because their zero value already means "unset".
	RetryAttempts *int `toml:"retry_attempts" json:"retry_attempts,omitempty"`
	// NodeLockCleanupInterval is the interval at which to cleanup old node locks.
	// Decoded by UnmarshalJSON (string or integer nanoseconds); see the type doc.
	NodeLockCleanupInterval time.Duration `toml:"node_lock_cleanup_interval" json:"node_lock_cleanup_interval,omitempty"`
	// SyncNodeHealthHistoryEnabled enables the periodic sync of node health history
	SyncNodeHealthHistoryEnabled bool `toml:"sync_node_health_history_enabled" json:"sync_node_health_history_enabled,omitempty"`
	// SyncNodeHealthHistoryInterval is the interval at which to sync node health history.
	// Decoded by UnmarshalJSON (string or integer nanoseconds); see the type doc.
	SyncNodeHealthHistoryInterval time.Duration `toml:"sync_node_health_history_interval" json:"sync_node_health_history_interval,omitempty"`
	// SyncNodeHealthHistoryBaseURL is the base URL of the Remediation Orchestrator instance that serves
	// the /screen-test/node-health-history endpoint (e.g. "http://maestro:8080")
	SyncNodeHealthHistoryBaseURL string `toml:"sync_node_health_history_base_url" json:"sync_node_health_history_base_url,omitempty"`
	// SyncNodeHealthHistorySourceTenantUUID is the tenant UUID on the source Remediation Orchestrator instance
	// whose node health history is being synced. Optional; defaults to DefaultTenantUUID when empty.
	// When set, must be a valid UUID.
	SyncNodeHealthHistorySourceTenantUUID string `toml:"sync_node_health_history_source_tenant_uuid" json:"sync_node_health_history_source_tenant_uuid,omitempty"`
	// SyncNodeHealthHistoryTokenAuthEnabled enables Azure Entra token authentication for the sync HTTP client
	SyncNodeHealthHistoryTokenAuthEnabled bool `toml:"sync_node_health_history_token_auth_enabled" json:"sync_node_health_history_token_auth_enabled,omitempty"`
	// SyncNodeHealthHistoryEntraTenantID defaults to empty so each deployment chooses
	// its authentication tenant. Set sync_node_health_history_entra_tenant_id in
	// deployment configuration when sync_node_health_history_token_auth_enabled
	// is true; otherwise authenticated sync requests fail. There is no fallback tenant.
	// The authentication provider tenant is separate from the source Maestro tenant.
	SyncNodeHealthHistoryEntraTenantID string `toml:"sync_node_health_history_entra_tenant_id" json:"sync_node_health_history_entra_tenant_id,omitempty"`
	// SyncNodeHealthHistoryAppScope is the Azure Entra app scope for token authentication
	SyncNodeHealthHistoryAppScope string `toml:"sync_node_health_history_app_scope" json:"sync_node_health_history_app_scope,omitempty"`
	// SyncNodeHealthHistoryEntraClientID is the Azure Entra client ID for token authentication
	SyncNodeHealthHistoryEntraClientID string `toml:"sync_node_health_history_entra_client_id" json:"sync_node_health_history_entra_client_id,omitempty"`
	// SyncNodeHealthHistoryEntraClientSecret is the Azure Entra client secret for token authentication
	SyncNodeHealthHistoryEntraClientSecret string `toml:"sync_node_health_history_entra_client_secret" json:"sync_node_health_history_entra_client_secret,omitempty"`

	// MinSamplesForThreshold is the minimum sample count required for an
	// aggregate to be eligible for threshold generation. Below this, the
	// group is excluded from the SPC computation.
	MinSamplesForThreshold int `toml:"min_samples_for_threshold" json:"min_samples_for_threshold,omitempty"`
	// ThresholdGenerationCron is the cron expression that drives the daily
	// threshold regeneration workflow. Empty disables the schedule (useful
	// for tests and dev environments). Recommended value for production:
	// "0 2 * * *" (02:00 UTC daily). No default is applied — operators must
	// opt in by setting the cron in TOML.
	ThresholdGenerationCron string `toml:"threshold_generation_cron" json:"threshold_generation_cron,omitempty"`

	// NotificationSlackChannelV2 is the Slack channel for completion notifications sent outside workflow replay.
	NotificationSlackChannelV2 string `toml:"notification_slack_channel_v2" json:"notification_slack_channel_v2,omitempty"`
	// NotificationExcludedTags suppresses completion notifications for runs matching any listed tag.
	NotificationExcludedTags []string `toml:"notification_excluded_tags" json:"notification_excluded_tags,omitempty"`

	// PRISM failure classification flags. All default false.
	// FailureClassificationEnabled is the master kill-switch for the entire PRISM pipeline.
	FailureClassificationEnabled bool `toml:"failure_classification_enabled" json:"failure_classification_enabled,omitempty"`
	// FailureClassificationRegexEnabled controls whether regex pre-classification runs.
	FailureClassificationRegexEnabled bool `toml:"failure_classification_regex_enabled" json:"failure_classification_regex_enabled,omitempty"`
	// FailureClassificationAgentEnabled controls whether per-failure agent classification runs.
	FailureClassificationAgentEnabled bool `toml:"failure_classification_agent_enabled" json:"failure_classification_agent_enabled,omitempty"`
	// RunRecommendationEnabled controls whether run-level agent recommendation runs.
	RunRecommendationEnabled bool `toml:"run_recommendation_enabled" json:"run_recommendation_enabled,omitempty"`
	// CorrectionCaptureEnabled gates every writer of screentest_classification_corrections:
	// the operator-override side path and the classification-correction endpoint.
	CorrectionCaptureEnabled bool `toml:"correction_capture_enabled" json:"correction_capture_enabled,omitempty"`
	// FailureClassificationShadowModeEnabled enables agent-shadow writes on regex-matched
	// failures to measure regex/agent classification agreement without overwriting the
	// primary classification.
	FailureClassificationShadowModeEnabled bool `toml:"failure_classification_shadow_mode_enabled" json:"failure_classification_shadow_mode_enabled,omitempty"`
	// DefaultLookback is the default value for the lookback parameter in get_status(),
	// expressed as a Go duration string (e.g. "72h", "30m"). Empty disables the filter.
	// Defaults to "720h" (30 days) if unset.
	DefaultLookback string `toml:"default_lookback" json:"default_lookback,omitempty"`

	// CategoryIgnoreList is a list of patterns for categories that users are
	// not permitted to use for category-based selection.
	// Patterns use path.Match syntax (* and ? wildcards, character ranges); ** and {a,b} are not supported.
	// When empty, no categories are blocked.
	CategoryIgnoreList []string `toml:"category_ignore_list" json:"category_ignore_list,omitempty"`

	// CategorySelectionEnabled gates category-based node selection (today
	// powered by BCM categories). Defaults to false: the category UI is hidden
	// and any selection carrying categories — form POSTs, direct API calls, and
	// Starlark scripts — is rejected. NodeRegistry is a required dependency of
	// the module, so its presence no longer implies that category selection
	// should be offered.
	CategorySelectionEnabled bool `toml:"category_selection_enabled" json:"category_selection_enabled,omitempty"`

	// ClaimScopedSelectionEnabled scopes every node selection to the set of
	// nodes the screening claim workflow claimed in NICo (DSX-class deployments,
	// where screening capacity is provisioned by the claim workflow). It is an
	// explicit flag because loading the nico module is not a marker for this:
	// a tenant can use nico for break-fix alone and still screen through
	// slurm. Defaults to false; requires the nico module when set.
	ClaimScopedSelectionEnabled bool `toml:"claim_scoped_selection_enabled" json:"claim_scoped_selection_enabled,omitempty"`

	// SharedResultStorePublisher configures publication of Go pipeline dispatches and
	// decision records. Nil disables publication.
	SharedResultStorePublisher *sharedresultstore.Config `toml:"shared_result_store_publisher" json:"shared_result_store_publisher,omitempty"`
}

// UnmarshalJSON decodes a ModuleConfig, treating the two interval fields as
// either a Go duration string ("10m", how the onboarding form submits them) or
// an integer number of nanoseconds (how encoding/json marshals a time.Duration).
// Every other field decodes normally. This keeps the duration bridging inside
// the standard json.Unmarshaler contract, so it applies to any json decode of a
// ModuleConfig and lets a Go-marshaled ModuleConfig round-trip.
func (mc *ModuleConfig) UnmarshalJSON(data []byte) error {
	// alias drops the UnmarshalJSON method so json decodes it as a plain struct
	// (no recursion). The shadow fields capture the interval values as raw JSON
	// so the alias's time.Duration fields are not decoded by json directly.
	type alias ModuleConfig
	aux := &struct {
		*alias
		NodeLockCleanupInterval       json.RawMessage `json:"node_lock_cleanup_interval"`
		SyncNodeHealthHistoryInterval json.RawMessage `json:"sync_node_health_history_interval"`
	}{alias: (*alias)(mc)}
	if err := json.Unmarshal(data, aux); err != nil {
		return err
	}
	if err := decodeDurationJSON(aux.NodeLockCleanupInterval, &mc.NodeLockCleanupInterval); err != nil {
		return fmt.Errorf("node_lock_cleanup_interval: %w", err)
	}
	if err := decodeDurationJSON(aux.SyncNodeHealthHistoryInterval, &mc.SyncNodeHealthHistoryInterval); err != nil {
		return fmt.Errorf("sync_node_health_history_interval: %w", err)
	}
	return nil
}

// decodeDurationJSON parses a JSON value as a Go duration string or an integer
// number of nanoseconds. An absent, null, or empty value leaves dst unchanged so
// the runtime default applies. A negative duration is rejected: these fields are
// tick intervals, and a negative value would neither be caught by the == 0
// default guard nor by Validate, and would panic time.NewTicker at runtime.
func decodeDurationJSON(raw json.RawMessage, dst *time.Duration) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if s == "" {
			return nil
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		if d < 0 {
			return fmt.Errorf("duration must not be negative, got %q", s)
		}
		*dst = d
		return nil
	}
	var ns int64
	if err := json.Unmarshal(raw, &ns); err != nil {
		return fmt.Errorf("must be a duration string or integer nanoseconds, got %s", raw)
	}
	if ns < 0 {
		return fmt.Errorf("duration must not be negative, got %d ns", ns)
	}
	*dst = time.Duration(ns)
	return nil
}

const fallbackLookback = "720h"

// defaultLookback() is used to determine the default time window for the get_status() starlark functions
// It shold return a valid duration string
func (mc *ModuleConfig) defaultLookback() string {
	if mc.DefaultLookback != "" {
		return mc.DefaultLookback
	}
	return fallbackLookback
}

// GetFailureClassificationAgentEnabled reads the agent-classification sub-flag
// inside a workflow via workflow.SideEffect, so the value is recorded in history
// and replay stays deterministic even if the config changes between executions.
// The fan-out workflow uses it as a defense-in-depth gate; the master kill-switch
// is enforced one layer up at the dispatcher.
func (mc *ModuleConfig) GetFailureClassificationAgentEnabled(ctx workflow.Context) (bool, error) {
	var enabled bool
	if err := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return mc.FailureClassificationAgentEnabled
	}).Get(&enabled); err != nil {
		return false, fmt.Errorf("read failure_classification_agent_enabled via SideEffect: %w", err)
	}
	return enabled, nil
}

// GetFailureClassificationShadowModeEnabled reads the shadow-mode sub-flag inside
// a workflow via workflow.SideEffect for deterministic replay.
func (mc *ModuleConfig) GetFailureClassificationShadowModeEnabled(ctx workflow.Context) (bool, error) {
	var enabled bool
	if err := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return mc.FailureClassificationShadowModeEnabled
	}).Get(&enabled); err != nil {
		return false, fmt.Errorf("read failure_classification_shadow_mode_enabled via SideEffect: %w", err)
	}
	return enabled, nil
}

// RunAnalysisFlags is the snapshot of PRISM flags the run-level analysis
// workflow gates on. The master kill-switch and the per-step sub-flags are read
// together so a resumed workflow honors the config snapshot it started with.
type RunAnalysisFlags struct {
	Master         bool
	Regex          bool
	Agent          bool
	Recommendation bool
}

// GetRunAnalysisFlags reads the run-level analysis flag set inside a workflow
// via a single workflow.SideEffect, so the snapshot is recorded as one history
// marker and replay stays deterministic even if the config changes between
// executions. Reading the flags together (rather than one SideEffect each)
// keeps the per-flag values mutually consistent within a run.
func (mc *ModuleConfig) GetRunAnalysisFlags(ctx workflow.Context) (RunAnalysisFlags, error) {
	var f RunAnalysisFlags
	if err := workflow.SideEffect(ctx, func(workflow.Context) interface{} {
		return RunAnalysisFlags{
			Master:         mc.FailureClassificationEnabled,
			Regex:          mc.FailureClassificationRegexEnabled,
			Agent:          mc.FailureClassificationAgentEnabled,
			Recommendation: mc.RunRecommendationEnabled,
		}
	}).Get(&f); err != nil {
		return f, fmt.Errorf("read run-analysis flags via SideEffect: %w", err)
	}
	return f, nil
}

func (mc *ModuleConfig) ApplyDefaults() {
	// GroupingStrategiesEnabled overrides GroupingStrategiesDisabled by populating the latter with the former's complement
	if len(mc.GroupingStrategiesEnabled) > 0 {
		mc.GroupingStrategiesDisabled = make([]string, 0, len(validGroupingStrategyKeys))
		for key := range validGroupingStrategyKeys {
			if !slices.Contains(mc.GroupingStrategiesEnabled, key) {
				mc.GroupingStrategiesDisabled = append(mc.GroupingStrategiesDisabled, key)
			}
		}
	}
}

// disableSlurmTopologyGrouping hides the slurm_topology strategy from the
// launch form. With per-node topology every slurm_topology block is one host,
// so the strategy degenerates to individual while mislabelling results MNST.
// It errors instead when the tenant explicitly enabled the strategy, so the
// contradiction fails the load rather than being silently overridden.
func (mc *ModuleConfig) disableSlurmTopologyGrouping() error {
	if slices.Contains(mc.GroupingStrategiesEnabled, fixedPhaseTypeSlurmTopology) {
		return fmt.Errorf("grouping strategy %q cannot be enabled with per-node topology: every block would be a single host", fixedPhaseTypeSlurmTopology)
	}
	if !slices.Contains(mc.GroupingStrategiesDisabled, fixedPhaseTypeSlurmTopology) {
		mc.GroupingStrategiesDisabled = append(mc.GroupingStrategiesDisabled, fixedPhaseTypeSlurmTopology)
	}
	return nil
}

// applyRuntimeDefaults fills execution parameters left unset by the operator
// with the module's built-in defaults. Kept separate from ApplyDefaults (which
// derives grouping state) so the defaults can be asserted against the onboarding
// form's pre-filled values without constructing a full Module.
func (mc *ModuleConfig) applyRuntimeDefaults() {
	if mc.MaxParallelTests <= 0 {
		mc.MaxParallelTests = defaultMaxParallelTests
	}
	if mc.MaxParallelTestsCap <= 0 {
		mc.MaxParallelTestsCap = defaultMaxParallelTestsCap
	}
	// nil means the operator omitted the field, so apply the default; a negative
	// value is invalid and also falls back. An explicit 0 is left untouched so an
	// operator can configure "no retries".
	if mc.RetryAttempts == nil || *mc.RetryAttempts < 0 {
		d := defaultRetryAttempts
		mc.RetryAttempts = &d
	}
	if mc.NodeLockCleanupInterval == 0 {
		mc.NodeLockCleanupInterval = defaultNodeLockCleanupInterval
	}
	if mc.SyncNodeHealthHistoryInterval == 0 {
		mc.SyncNodeHealthHistoryInterval = defaultSyncNodeHealthHistoryInterval
	}
	if mc.MinSamplesForThreshold <= 0 {
		mc.MinSamplesForThreshold = defaultMinSamplesForThreshold
	}
}

// Dependencies declares modules that must be configured alongside screentest,
// so onboarding can reject an incomplete combination upfront rather than
// having it silently skip screentest at runtime load. noderegistry is a hard
// LoadDependency failure: the loader errors directly if it's absent.
//
// The topology requirement ("slurm OR nautobot.topology OR
// [modules.noderegistry] topology_provider = per_node") is deliberately not
// declared, even though onboarding's
// checkModuleDependencies does call this method on the parsed config: the
// wizard's auto-lock closure comes from ModuleDependencies, which parses a
// null config, so a value-dependent slurm entry would re-lock slurm for every
// tenant at module selection — before topology_provider is even entered —
// defeating per-node and nautobot-only tenants. pickTopologyProvider enforces
// the requirement at load time instead, via the not-configured sentinel.
func (ModuleConfig) Dependencies() []string {
	return []string{"noderegistry"}
}

// LegacyWorkflowNames lists the screentest workflows, which register under
// bare names. Every workflow the module registers must appear here, or the
// dynamic dispatcher cannot route it.
func (ModuleConfig) LegacyWorkflowNames() []string {
	return []string{
		ScreenTestOrchestrationWorkflowName,
		ScreenTestPhaseWorkflowName,
		CleanUpNodeLocksWorkflowName,
		SyncNodeHealthHistoryWorkflowName,
		RegenerateThresholdsWorkflowName,
		AgentClassificationWorkflowName,
		AgentClassificationFanOutWorkflowName,
		ScreenTestRunAnalysisWorkflowName,
	}
}

// PagePrefix is where the screentest UI lives. The JSON API under
// /api/v1/screen-test is not a page, so a disabled tenant keeps its 404 there.
func (ModuleConfig) PagePrefix() string { return "/screen-test" }

// PageName is the name the UI uses for the screentest pages.
func (ModuleConfig) PageName() string { return "Screen Tests" }

func (mc ModuleConfig) Validate() error {
	if len(mc.GroupingStrategiesDisabled) > 0 && len(mc.GroupingStrategiesEnabled) > 0 {
		return fmt.Errorf("grouping_strategies_disabled and grouping_strategies_enabled are mutually exclusive. specify one or the other.")
	}
	for _, key := range mc.GroupingStrategiesDisabled {
		if _, ok := validGroupingStrategyKeys[key]; !ok {
			return fmt.Errorf("unknown grouping strategy %q in disable_grouping_strategies", key)
		}
	}
	for _, key := range mc.GroupingStrategiesEnabled {
		if _, ok := validGroupingStrategyKeys[key]; !ok {
			return fmt.Errorf("unknown grouping strategy %q in enable_grouping_strategies", key)
		}
	}
	if mc.DefaultLookback != "" {
		if _, err := time.ParseDuration(mc.DefaultLookback); err != nil {
			return fmt.Errorf("invalid default_lookback %q: %w", mc.DefaultLookback, err)
		}
	}
	if mc.ThresholdGenerationCron != "" {
		if _, err := cron.ParseStandard(mc.ThresholdGenerationCron); err != nil {
			return fmt.Errorf("invalid threshold_generation_cron %q: %w", mc.ThresholdGenerationCron, err)
		}
	}
	if mc.SyncNodeHealthHistoryEnabled {
		if mc.SyncNodeHealthHistoryBaseURL == "" {
			return fmt.Errorf("sync_node_health_history_base_url is required when sync is enabled")
		}
		if mc.SyncNodeHealthHistorySourceTenantUUID != "" {
			if _, err := uuid.Parse(mc.SyncNodeHealthHistorySourceTenantUUID); err != nil {
				return fmt.Errorf("sync_node_health_history_source_tenant_uuid is not a valid UUID: %w", err)
			}
		}
		if mc.SyncNodeHealthHistoryTokenAuthEnabled {
			// TODO: Tenant validation is deferred to requests so recorded configurations
			// without this field can still replay. Do not move it into Validate until
			// active and pinned configurations are ready and the incompatibility with
			// replayable histories recorded before this field is resolved.
			if mc.SyncNodeHealthHistoryAppScope == "" {
				return fmt.Errorf("sync_node_health_history_app_scope is required when token auth is enabled")
			}
			if mc.SyncNodeHealthHistoryEntraClientID == "" {
				return fmt.Errorf("sync_node_health_history_entra_client_id is required when token auth is enabled")
			}
			if mc.SyncNodeHealthHistoryEntraClientSecret == "" {
				return fmt.Errorf("sync_node_health_history_entra_client_secret is required when token auth is enabled")
			}
		}
	}
	var invalidPatterns []string
	for _, pattern := range mc.CategoryIgnoreList {
		if _, err := path.Match(pattern, ""); err != nil {
			invalidPatterns = append(invalidPatterns, pattern)
		}
	}
	if len(invalidPatterns) > 0 {
		return fmt.Errorf("invalid category_ignore_list patterns: %v", invalidPatterns)
	}
	if mc.SharedResultStorePublisher != nil {
		if err := mc.SharedResultStorePublisher.Validate(); err != nil {
			return fmt.Errorf("shared_result_store_publisher: %w", err)
		}
	}

	// PRISM failure-classification flags are intentionally independent.
	// failure_classification_enabled is a runtime kill-switch: when false, no step
	// runs regardless of the sub-flags. Operators can stage or keep sub-flag state
	// while master is off, the same way a car can have interior toggles in any
	// position while the engine is off. Each workflow step checks its own flag at
	// runtime and short-circuits if disabled.

	return nil
}

// ScreentestWorkflowOperations abstracts the core Remediation Orchestrator operations needed by the screentest module.
type ScreentestWorkflowOperations interface {
	GetLatestScript(workflow.Context, string) (*scriptrt.Script, error)
	GetWorkflowArgs(context.Context, string, string, any) error
	ExecuteChildWorkflow(workflow.Context, core.WorkflowExecutionRequest) (*core.ChildWorkflowResult, error)
	QueryWorkflowResult(workflow.Context, string, string, string, string, bool) (any, error)
	HasEntrypoint(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error)
	GetEntrypoints(workflow.Context, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)
	GetEntrypoint(workflow.Context, scriptrt.EntrypointType, string, string) (*scriptrt.Entrypoint, error)
	ExecuteFn(context.Context, *starlark.Function, map[string]any, ...scriptrt.ThreadModifier) (*scriptrt.ExecuteHandle, error)
	GetEntrypointsByScriptID(workflow.Context, uuid.UUID, scriptrt.EntrypointType) ([]*scriptrt.Entrypoint, error)
}

// Module is the screentest module for multi-rack screen testing
type Module struct {
	config                   *ModuleConfig
	logger                   *slog.Logger
	Runtime                  *scriptrt.Runtime
	Worker                   worker.Worker
	topologyProvider         TopologyProvider
	slurmProvider            SlurmProvider
	categoryIgnoreList       []string
	categorySelectionEnabled bool

	claimScopedSelectionEnabled bool
	temporalUIBaseURL           string
	workflowLogsBaseURL         string
	pool                        *pgxpool.Pool
	mainStore                   store.Store
	temporalStore               *temporalindexer.TemporalStore
	nodeRegistryProvider        NodeRegistryProvider
	nicoProvider                NicoProvider
	nodePresenceProvider        NodePresenceProvider
	// touchlessPlatform is the platform the tenant's touchless module runs on,
	// empty when touchless is not configured; set by setTouchlessPlatform
	touchlessPlatform string

	kg                     knowledge.Graph
	slackSender            SlackSender
	slackDirectSender      SlackDirectSender
	wfOps                  ScreentestWorkflowOperations
	metrics                *ScreenTestMetrics
	datacenter             string
	maestroURL             string
	resultsModule          *results.Module
	thresholdGenerator     *results.ThresholdGenerator
	resultsStore           ResultsStoreProvider        // Store for querying test results from DB (interface for testability)
	classificationStore    *FailureClassificationStore // concrete (no interface); exercised via dbtest-backed tests only
	runAnalysisStore       *RunAnalysisStore           // concrete (no interface); exercised via dbtest-backed tests only
	agentIndexStore        *agent.AgentIndexStore      // concrete (no interface); exercised via dbtest-backed tests only
	syncHTTPClient         *http.Client
	artifactViewClient     *http.Client
	objectstoreModule      *objectstore.Module
	sharedResultStore      *sharedresultstore.Publisher
	presignedURLProvider   PresignedURLProvider
	archiveCache           sync.Map // archiveCacheEntry values keyed by UUID
	tenantWorkflowExecutor *workflowexec.TenantExecutor

	// Activity functions
	validateDispatchContractFn        temporalutil.ExecuteActivityFunc[validateDispatchContractArgs, validatedDispatch]
	publishDispatchFn                 temporalutil.ExecuteActivityFunc[publishDispatchArgs, struct{}]
	prepareDispatchRecordFn           temporalutil.ExecuteActivityFunc[prepareDispatchRecordArgs, preparedDispatchRecord]
	executeScreenTestWorkflowFn       temporalutil.ExecuteActivityFunc[executeScreenTestWorkflowArgs, executeScreenTestWorkflowResult]
	executeScreenTestCanLaunchFn      temporalutil.ExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult]
	launchScreenTestsFn               temporalutil.ExecuteActivityFunc[launchScreenTestsArgs, launchScreenTestsResult]
	resolveScreenTestOptionsFn        temporalutil.ExecuteActivityFunc[resolveScreenTestOptionsArgs, screenTestOptions]
	fetchCandidateNodesFn             temporalutil.ExecuteActivityFunc[fetchCandidateNodesArgs, fetchCandidateNodesResult]
	listClaimedNodesFn                temporalutil.ExecuteActivityFunc[ListClaimedNodesArgs, ListClaimedNodesResult]
	createRunRecordFn                 temporalutil.ExecuteActivityFunc[createRunRecordArgs, createRunRecordResult]
	checkpointScreentestRunFn         temporalutil.ExecuteActivityFunc[checkpointScreentestRunArgs, checkpointScreentestRunResult]
	sendCompletionNotificationV2Fn    temporalutil.ExecuteActivityFunc[checkpointScreentestRunArgs, sendCompletionNotificationV2Result]
	sendPipelineNotificationFn        temporalutil.ExecuteActivityFunc[sendPipelineNotificationArgs, sendPipelineNotificationResult]
	listRaisedPipelineNotificationsFn temporalutil.ExecuteActivityFunc[listRaisedPipelineNotificationsArgs, listRaisedPipelineNotificationsResult]
	sendPipelineNotificationsFn       temporalutil.ExecuteActivityFunc[sendPipelineNotificationsArgs, sendPipelineNotificationsResult]
	dispatchRunAnalysisFn             temporalutil.ExecuteActivityFunc[dispatchRunAnalysisArgs, dispatchRunAnalysisResult]
	checkpointPhaseRunInsertFn        temporalutil.ExecuteActivityFunc[checkpointPhaseRunStartArgs, checkpointPhaseRunStartResult]
	checkpointPhaseRunUpdateFn        temporalutil.ExecuteActivityFunc[checkpointPhaseRunUpdateArgs, checkpointPhaseRunUpdateResult]
	updateRunNodesFn                  temporalutil.ExecuteActivityFunc[updateRunNodesArgs, updateRunNodesResult]
	getTopologyFn                     temporalutil.ExecuteActivityFunc[getTopologyArgs, getTopologyResult]
	getHostnamesInDomainFn            temporalutil.ExecuteActivityFunc[getHostnamesInDomainArgs, getHostnamesInDomainResult]
	getNodeLocationsFn                temporalutil.ExecuteActivityFunc[getNodeLocationsArgs, getNodeLocationsResult]
	getScreenTestProcessStatusFn      temporalutil.ExecuteActivityFunc[GetScreenTestProcessStatusArgs, GetScreenTestProcessStatusResult]
	acquireNodeLocksFn                temporalutil.ExecuteActivityFunc[AcquireNodeLocksArgs, AcquireNodeLocksResult]
	releaseNodeLocksFn                temporalutil.ExecuteActivityFunc[ReleaseNodeLocksArgs, ReleaseNodeLocksResult]
	cleanupOldNodeLocksFn             temporalutil.ExecuteActivityFunc[CleanupOldNodeLocksArgs, CleanupOldNodeLocksResult]
	regenerateThresholdsFn            temporalutil.ExecuteActivityFunc[struct{}, RegenerateThresholdsResult]
	markNodeStateFn                   temporalutil.ExecuteActivityFunc[MarkNodeStateArgs, MarkNodeStateResult]
	markNodeProcessedFn               temporalutil.ExecuteActivityFunc[MarkNodeProcessedArgs, MarkNodeProcessedResult]
	getMaxNodeHealthHistoryIDFn       temporalutil.ExecuteActivityFunc[getMaxNodeHealthHistoryIDArgs, getMaxNodeHealthHistoryIDResult]
	fetchRemoteNodeHealthHistoryFn    temporalutil.ExecuteActivityFunc[fetchRemoteNodeHealthHistoryArgs, fetchRemoteNodeHealthHistoryResult]
	upsertNodeHealthFn                temporalutil.ExecuteActivityFunc[upsertNodeHealthArgs, upsertNodeHealthResult]
	listLockedNodesFn                 temporalutil.ExecuteActivityFunc[ListLockedNodesArgs, ListLockedNodesResult]
	updateScreenTestRunScriptIDFn     temporalutil.ExecuteActivityFunc[UpdateScreenTestRunScriptIDArgs, UpdateScreenTestRunScriptIDResult]
	getScreentestRunSummaryFn         temporalutil.ExecuteActivityFunc[GetScreentestRunSummaryArgs, GetScreentestRunSummaryResult]
	getFailureMessageFn               temporalutil.ExecuteActivityFunc[GetFailureMessageArgs, GetFailureMessageResult]
	runRegexClassificationFn          temporalutil.ExecuteActivityFunc[runRegexClassificationArgs, runRegexClassificationResult]
	getFailureDetailsFn               temporalutil.ExecuteActivityFunc[getFailureDetailsArgs, getFailureDetailsResult]
	getSimilarPastFailuresFn          temporalutil.ExecuteActivityFunc[getSimilarPastFailuresArgs, getSimilarPastFailuresResult]
	getNodeFailureHistoryFn           temporalutil.ExecuteActivityFunc[getNodeFailureHistoryArgs, getNodeFailureHistoryResult]
	getClassifiedFailuresFn           temporalutil.ExecuteActivityFunc[getClassifiedFailuresArgs, getClassifiedFailuresResult]
	getTopologyContextFn              temporalutil.ExecuteActivityFunc[getTopologyContextArgs, getTopologyContextResult]
	getNodeFailureHistoryBySummaryFn  temporalutil.ExecuteActivityFunc[getNodeFailureHistoryBySummaryArgs, getNodeFailureHistoryBySummaryResult]
	upsertRunAnalysisFn               temporalutil.ExecuteActivityFunc[UpsertRunAnalysisArgs, upsertRunAnalysisResult]
	writeRunRecommendationMetricsFn   temporalutil.ExecuteActivityFunc[WriteAgentClassificationMetricsArgs, writeRunRecommendationMetricsResult]
	acquireAgentLockFn                temporalutil.ExecuteActivityFunc[acquireAgentLockArgs, acquireAgentLockResult]
	writeAgentClassificationFn        temporalutil.ExecuteActivityFunc[WriteAgentClassificationArgs, writeAgentClassificationResult]
	writeAgentClassificationMetricsFn temporalutil.ExecuteActivityFunc[WriteAgentClassificationMetricsArgs, writeAgentClassificationMetricsResult]
	writeShadowClassificationFn       temporalutil.ExecuteActivityFunc[writeShadowClassificationArgs, writeShadowClassificationResult]
	markUnprocessedFailureTerminalFn  temporalutil.ExecuteActivityFunc[markUnprocessedFailureTerminalArgs, markUnprocessedFailureTerminalResult]
	sumAgentClassificationTokensFn    temporalutil.ExecuteActivityFunc[sumAgentClassificationTokensArgs, sumAgentClassificationTokensResult]
	getCanonicalCategoryFn            temporalutil.ExecuteActivityFunc[getCanonicalCategoryArgs, getCanonicalCategoryResult]
	getFailuresByStateFn              temporalutil.ExecuteActivityFunc[getFailuresByStateArgs, getFailuresByStateResult]
	insertPhaseTemporalRunFn          temporalutil.ExecuteActivityFunc[insertPhaseTemporalRunArgs, insertPhaseTemporalRunResult]
	insertOrchestrationTemporalRunFn  temporalutil.ExecuteActivityFunc[insertOrchestrationTemporalRunArgs, insertOrchestrationTemporalRunResult]
	scriptFuncs                       *history.ScriptFunctions
	checkpointNodeGroupBatchInsertFn  temporalutil.ExecuteActivityFunc[checkpointNodeGroupBatchInsertArgs, checkpointNodeGroupBatchInsertResult]
	checkpointNodeGroupRunUpdateFn    temporalutil.ExecuteActivityFunc[checkpointNodeGroupRunUpdateArgs, checkpointNodeGroupRunUpdateResult]

	findCurrentDatacenterNodeIDsFn             temporalutil.ExecuteActivityFunc[findCurrentDatacenterNodeIDsArgs, findCurrentDatacenterNodeIDsResult]
	getLatestEventsFn                          temporalutil.ExecuteActivityFunc[history.GetLatestEventsArgs, history.GetLatestEventsResult]
	getLatestEventForAllScreenTestRunsFn       temporalutil.ExecuteActivityFunc[history.GetLatestEventForAllScreenTestRunsArgs, history.GetLatestEventForAllScreenTestRunsResult]
	getHistoryEventsByDatacenterNodeIDsFn      temporalutil.ExecuteActivityFunc[history.GetHistoryEventsByDatacenterNodeIDsArgs, history.GetHistoryEventsByDatacenterNodeIDsResult]
	getScreenTestStatusesByDatacenterNodeIDsFn temporalutil.ExecuteActivityFunc[history.GetScreenTestStatusesByDatacenterNodeIDsArgs, history.GetScreenTestStatusesByDatacenterNodeIDsResult]
	getRunParticipantsFn                       temporalutil.ExecuteActivityFunc[history.GetRunParticipantsArgs, history.GetRunParticipantsResult]
	getLatestHistoryEventsByRunFn              temporalutil.ExecuteActivityFunc[history.GetLatestHistoryEventsByRunArgs, history.GetLatestHistoryEventsByRunResult]
	resetPipelineDomainFn                      temporalutil.ExecuteActivityFunc[pipeline.ResetPipelineDomainArgs, pipeline.ResetPipelineDomainResult]
	resetPipelineTestsFn                       temporalutil.ExecuteActivityFunc[pipeline.ResetPipelineTestsArgs, pipeline.ResetPipelineTestsResult]
	applyNodeTransitionFn                      temporalutil.ExecuteActivityFunc[pipeline.ApplyNodeTransitionArgs, pipeline.ApplyNodeTransitionResult]
	batchApplyNodeTransitionFn                 temporalutil.ExecuteActivityFunc[pipeline.BatchApplyNodeTransitionArgs, pipeline.BatchApplyNodeTransitionResult]
	applyTransitionRecordsFn                   temporalutil.ExecuteActivityFunc[pipeline.ApplyTransitionRecordsArgs, pipeline.ApplyTransitionRecordsResult]
	overrideRunFn                              temporalutil.ExecuteActivityFunc[OverrideRunArgs, OverrideRunResult]
	recordEventFn                              temporalutil.ExecuteActivityFunc[history.RecordEventArgs, history.RecordEventResult]
	recordEventForWorkflowFn                   temporalutil.ExecuteActivityFunc[history.RecordEventForWorkflowArgs, history.RecordEventForWorkflowResult]
	batchRecordEventFn                         temporalutil.ExecuteActivityFunc[history.BatchRecordEventArgs, history.RecordEventResult]
	batchRecordEventForWorkflowFn              temporalutil.ExecuteActivityFunc[history.BatchRecordEventForWorkflowArgs, history.RecordEventResult]
	recordSniffCoverageFn                      temporalutil.ExecuteActivityFunc[sniff.RecordCoverageArgs, sniff.RecordCoverageResult]
	recordSniffTickSummaryFn                   temporalutil.ExecuteActivityFunc[sniff.RecordTickSummaryArgs, sniff.RecordTickSummaryResult]

	// pipeline store activities
	getOrCreatePipelineRunFn                    temporalutil.ExecuteActivityFunc[pipeline.GetOrCreatePipelineRunActivityArgs, pipeline.GetOrCreatePipelineRunResult]
	registerPipelineFn                          temporalutil.ExecuteActivityFunc[pipeline.RegisterPipelineArgs, pipeline.RegisterPipelineResult]
	listPipelinesFn                             temporalutil.ExecuteActivityFunc[pipeline.ListPipelinesArgs, pipeline.ListPipelinesResult]
	getPipelineFn                               temporalutil.ExecuteActivityFunc[pipeline.GetPipelineArgs, pipeline.GetPipelineResult]
	appendPipelineEligibleNodesFilterFn         temporalutil.ExecuteActivityFunc[pipeline.AppendPipelineEligibleNodesFilterArgs, pipeline.AppendPipelineEligibleNodesFilterResult]
	setPipelineEligibleNodesFilterFn            temporalutil.ExecuteActivityFunc[pipeline.SetPipelineEligibleNodesFilterArgs, pipeline.SetPipelineEligibleNodesFilterResult]
	getPipelineEligibleNodesFilterFn            temporalutil.ExecuteActivityFunc[pipeline.GetPipelineEligibleNodesFilterArgs, pipeline.GetPipelineEligibleNodesFilterResult]
	getNodeLastTransitionsFn                    temporalutil.ExecuteActivityFunc[pipeline.GetNodeLastTransitionsArgs, pipeline.GetNodeLastTransitionsResult]
	getPipelineRetestMarksFn                    temporalutil.ExecuteActivityFunc[pipeline.GetPipelineRetestMarksArgs, pipeline.GetPipelineRetestMarksResult]
	setE2EDynamicThresholdTagsFn                temporalutil.ExecuteActivityFunc[setE2EDynamicThresholdTagsArgs, e2eDynamicThresholdTags]
	getE2EDynamicThresholdTagsFn                temporalutil.ExecuteActivityFunc[getE2EDynamicThresholdTagsArgs, e2eDynamicThresholdTags]
	createPipelineDomainThresholdOverrideFn     temporalutil.ExecuteActivityFunc[pipeline.CreatePipelineDomainThresholdOverrideArgs, pipeline.CreatePipelineDomainThresholdOverrideResult]
	getActivePipelineDomainThresholdOverridesFn temporalutil.ExecuteActivityFunc[pipeline.GetActivePipelineDomainThresholdOverridesArgs, pipeline.GetActivePipelineDomainThresholdOverridesResult]
	markPipelineDomainThresholdOverridesUsedFn  temporalutil.ExecuteActivityFunc[pipeline.MarkPipelineDomainThresholdOverridesUsedArgs, pipeline.MarkPipelineDomainThresholdOverridesUsedResult]
}

// strPtrOrEmpty returns nil for empty strings, a pointer to s otherwise
func strPtrOrEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func strPtrDeref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type nodeTransitionArgs struct {
	pipeline.NodeTransitionArgs
}

func (a *nodeTransitionArgs) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pipeline_run_id":             scriptrt.MakeStarValue("pipeline run id", a.PipelineRunID),
		"datacenter_node_id":          scriptrt.MakeStarValue("datacenter node id", a.DatacenterNodeID),
		"hostname":                    scriptrt.MakeStarValue("hostname", strPtrDeref(a.Hostname)),
		"domain_name":                 scriptrt.MakeStarValue("domain name", strPtrDeref(a.DomainName)),
		"transition_type":             scriptrt.MakeStarValue("transition type", string(a.TransitionType)),
		"from_reservation":            scriptrt.MakeStarValue("from reservation", strPtrDeref(a.FromReservation)),
		"to_reservation":              scriptrt.MakeStarValue("to reservation", strPtrDeref(a.ToReservation)),
		"phase":                       scriptrt.MakeStarValue("phase", string(a.Phase)),
		"test_workflow_name":          scriptrt.MakeStarValue("test workflow name", strPtrDeref(a.TestWorkflowName)),
		"screentest_orchestration_id": scriptrt.MakeStarValue("screentest orchestration id", strPtrDeref(a.ScreentestOrchestrationID)),
		"reason_code":                 scriptrt.MakeStarValue("reason code", string(a.ReasonCode)),
		"reason":                      scriptrt.MakeStarValue("reason", strPtrDeref(a.Reason)),
	}
}

type nodeStateArgs struct {
	pipeline.NodeStateArgs
}

func (a *nodeStateArgs) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"datacenter_node_id":                  scriptrt.MakeStarValue("datacenter node id", a.DatacenterNodeID),
		"hostname":                            scriptrt.MakeStarValue("hostname", strPtrDeref(a.Hostname)),
		"domain_name":                         scriptrt.MakeStarValue("domain name", strPtrDeref(a.DomainName)),
		"current_phase":                       scriptrt.MakeStarValue("current phase", string(a.CurrentPhase)),
		"current_phase_status":                scriptrt.MakeStarValue("current phase status", string(a.CurrentPhaseStatus)),
		"current_test_workflow_name":          scriptrt.MakeStarValue("current test workflow name", strPtrDeref(a.CurrentTestWorkflowName)),
		"current_screentest_orchestration_id": scriptrt.MakeStarValue("current screentest orchestration id", strPtrDeref(a.CurrentScreentestOrchestrationID)),
		"next_step":                           scriptrt.MakeStarValue("next step", string(a.NextStep)),
	}
}

func (a *pipelineNotificationArgs) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"status":            scriptrt.MakeStarValue("notification status", a.Status),
		"phase":             scriptrt.MakeStarValue("pipeline phase", a.Phase),
		"test_name":         scriptrt.MakeStarValue("pipeline test name", a.TestName),
		"node_hostnames":    scriptrt.MakeStarValue("affected node hostnames", a.NodeHostnames),
		"reason":            scriptrt.MakeStarValue("notification reason", a.Reason),
		"action":            scriptrt.MakeStarValue("notification action", a.Action),
		"footer_link_label": scriptrt.MakeStarValue("footer link label", a.FooterLinkLabel),
		"footer_link_path":  scriptrt.MakeStarValue("footer link path", a.FooterLinkPath),
		"notification_key":  scriptrt.MakeStarValue("notification key", a.NotificationKey),
		"domain_name":       scriptrt.MakeStarValue("notification domain", a.DomainName),
		"rack_name":         scriptrt.MakeStarValue("notification rack", a.RackName),
	}
}

type appendPipelineEligibleNodesFilterResult struct {
	*pipeline.AppendPipelineEligibleNodesFilterResult
}

func (r *appendPipelineEligibleNodesFilterResult) Attrs() scriptrt.StarDict {
	var result pipeline.AppendPipelineEligibleNodesFilterResult
	if r != nil && r.AppendPipelineEligibleNodesFilterResult != nil {
		result = *r.AppendPipelineEligibleNodesFilterResult
	}
	return scriptrt.StarDict{
		"previous_node_id_filter": scriptrt.MakeStarValue("node_id_filter before this append", result.PreviousNodeIDFilter),
		"current_node_id_filter":  scriptrt.MakeStarValue("node_id_filter after this append", result.CurrentNodeIDFilter),
		"warnings":                scriptrt.MakeStarValue("non-fatal warnings for this append", result.Warnings),
		"created_by":              scriptrt.MakeStarValue("actor that created this append", result.CreatedBy),
		"created_at":              scriptrt.MakeStarValue("append creation timestamp", result.CreatedAt.Format(time.RFC3339)),
		"reason":                  scriptrt.MakeStarValue("operator-supplied reason", result.Reason),
	}
}

type setPipelineEligibleNodesFilterResult struct {
	*pipeline.SetPipelineEligibleNodesFilterResult
}

func (r *setPipelineEligibleNodesFilterResult) Attrs() scriptrt.StarDict {
	var result pipeline.SetPipelineEligibleNodesFilterResult
	if r != nil && r.SetPipelineEligibleNodesFilterResult != nil {
		result = *r.SetPipelineEligibleNodesFilterResult
	}
	return scriptrt.StarDict{
		"previous_node_id_filter": scriptrt.MakeStarValue("node_id_filter before this set", result.PreviousNodeIDFilter),
		"current_node_id_filter":  scriptrt.MakeStarValue("node_id_filter after this set", result.CurrentNodeIDFilter),
		"warnings":                scriptrt.MakeStarValue("non-fatal warnings for this set", result.Warnings),
		"created_by":              scriptrt.MakeStarValue("actor that created this set", result.CreatedBy),
		"created_at":              scriptrt.MakeStarValue("set creation timestamp", result.CreatedAt.Format(time.RFC3339)),
		"reason":                  scriptrt.MakeStarValue("operator-supplied reason", result.Reason),
	}
}

// skipReasonNoRegistryEntry is the only reason a reset currently skips a domain node. The reason
// travels next to the hostname rather than being implied by the field, so a second cause can be
// added later without the operator having to guess which one applied.
const skipReasonNoRegistryEntry = "no node registry entry"

// What a reset did to a node it covered. Every one of these nodes got a cutoff and a marker; the
// outcome describes only what its pipeline projection needed on top of that.
const (
	// outcomeCleared is the domain reset: the projection row is deleted outright.
	outcomeCleared = "cleared"
	// outcomeFlipped is a test reset moving a node FAILED or CANCELED at the phase back to IN_PROGRESS.
	outcomeFlipped = "flipped"
	// outcomeAlreadyInProgress is a test reset landing on a node that was already re-running.
	outcomeAlreadyInProgress = "already_in_progress"
)

// pipelineResetResult reports what a reset actually did. Both reset bindings take a single
// hostname and expand it to a domain, so without this the caller cannot tell a reset that
// covered every node from one that quietly skipped some. ResetHostnames and
// ResetHostnamesDetails describe the same set: the flat list answers "which nodes did this touch"
// without a comprehension, and the detailed one carries each node's outcome.
type pipelineResetResult struct {
	DomainName            string
	ResetHostnames        []string
	ResetHostnamesDetails []map[string]any
	SkippedNodes          []map[string]any
	ResetAt               time.Time
}

type pipelineResetResultArgs struct {
	DomainName              string
	DatacenterNodeIDs       []string
	DatacenterNodeHostnames map[string]string
	// Outcomes is keyed by datacenter node ID. A covered node missing from it is a bug in the
	// caller, not an absent outcome, so it is reported rather than silently blank.
	Outcomes map[string]string
	Skipped  []string
	ResetAt  time.Time
}

// newPipelineResetResult walks the sorted node IDs rather than ranging over the hostname map:
// map iteration order varies per run, which would make the binding non-deterministic on replay.
func newPipelineResetResult(args pipelineResetResultArgs) *pipelineResetResult {
	resetHostnames := make([]string, 0, len(args.DatacenterNodeIDs))
	resetHostnamesDetails := make([]map[string]any, 0, len(args.DatacenterNodeIDs))
	for _, datacenterNodeID := range args.DatacenterNodeIDs {
		hostname := args.DatacenterNodeHostnames[datacenterNodeID]
		if hostname == "" {
			continue
		}
		resetHostnames = append(resetHostnames, hostname)
		resetHostnamesDetails = append(resetHostnamesDetails, map[string]any{
			"hostname": hostname,
			"outcome":  args.Outcomes[datacenterNodeID],
		})
	}
	slices.SortFunc(resetHostnamesDetails, func(a, b map[string]any) int {
		return strings.Compare(a["hostname"].(string), b["hostname"].(string))
	})
	slices.Sort(resetHostnames)

	skippedNodes := make([]map[string]any, 0, len(args.Skipped))
	for _, hostname := range args.Skipped {
		skippedNodes = append(skippedNodes, map[string]any{
			"hostname": hostname,
			"reason":   skipReasonNoRegistryEntry,
		})
	}
	return &pipelineResetResult{
		DomainName:            args.DomainName,
		ResetHostnames:        resetHostnames,
		ResetHostnamesDetails: resetHostnamesDetails,
		SkippedNodes:          skippedNodes,
		ResetAt:               args.ResetAt,
	}
}

func (r *pipelineResetResult) Attrs() scriptrt.StarDict {
	var result pipelineResetResult
	if r != nil {
		result = *r
	}
	return scriptrt.StarDict{
		"domain_name":             scriptrt.MakeStarValue("domain the hostname expanded to", result.DomainName),
		"reset_hostnames":         scriptrt.MakeStarValue("hostnames the reset applied to", result.ResetHostnames),
		"reset_hostnames_details": scriptrt.MakeStarValue("the same hostnames, each with what the reset did to its projection", result.ResetHostnamesDetails),
		"skipped":                 scriptrt.MakeStarValue("domain hostnames the reset did not touch, each with a reason", result.SkippedNodes),
		"reset_at":                scriptrt.MakeStarValue("timestamp shared by every row this reset wrote", result.ResetAt.Format(time.RFC3339)),
	}
}

type pipelineEligibleNodesFilterResult struct {
	*pipeline.GetPipelineEligibleNodesFilterResult
}

func (r *pipelineEligibleNodesFilterResult) Attrs() scriptrt.StarDict {
	var result pipeline.GetPipelineEligibleNodesFilterResult
	if r != nil && r.GetPipelineEligibleNodesFilterResult != nil {
		result = *r.GetPipelineEligibleNodesFilterResult
	}
	return scriptrt.StarDict{
		"node_id_filter": scriptrt.MakeStarValue("active persisted node_id_filter for this pipeline scope; empty means no persisted row", result.NodeIDFilter),
	}
}

type domainThresholdOverrideResult struct {
	override pipeline.PipelineDomainThresholdOverride
}

func (r *domainThresholdOverrideResult) Attrs() scriptrt.StarDict {
	var override pipeline.PipelineDomainThresholdOverride
	if r != nil {
		override = r.override
	}
	usedAt := ""
	if override.UsedAt != nil {
		usedAt = override.UsedAt.Format(time.RFC3339)
	}
	invalidatedAt := ""
	if override.InvalidatedAt != nil {
		invalidatedAt = override.InvalidatedAt.Format(time.RFC3339)
	}
	return scriptrt.StarDict{
		"id":                 scriptrt.MakeStarValue("override ID", override.ID),
		"domain_name":        scriptrt.MakeStarValue("domain this threshold override applies to", override.DomainName),
		"phase":              scriptrt.MakeStarValue("phase this threshold override applies to", string(override.Phase)),
		"scope_level":        scriptrt.MakeStarValue("the phase's grouping unit this threshold override was filed at", string(override.ScopeLevel)),
		"min_nodes":          scriptrt.MakeStarValue("the threshold override's minimum viable node count", override.MinNodes),
		"override_reason":    scriptrt.MakeStarValue("operator-supplied threshold-override reason", override.OverrideReason),
		"created_by":         scriptrt.MakeStarValue("actor that created this threshold override", override.CreatedBy),
		"created_at":         scriptrt.MakeStarValue("threshold-override creation timestamp", override.CreatedAt.Format(time.RFC3339)),
		"used_at":            scriptrt.MakeStarValue("timestamp when the pipeline consumed this threshold override; empty when active", usedAt),
		"invalidated_at":     scriptrt.MakeStarValue("timestamp when this threshold override was invalidated without use; empty when active", invalidatedAt),
		"invalidated_reason": scriptrt.MakeStarValue("reason this threshold override was invalidated", override.InvalidatedReason),
		"dangling":           scriptrt.MakeStarValue("true when the stored phase or scope_level no longer matches the registry -- surfaced, never matched or deleted", override.Dangling),
	}
}

type createDomainThresholdOverrideResult struct {
	*pipeline.CreatePipelineDomainThresholdOverrideResult
}

func (r *createDomainThresholdOverrideResult) Attrs() scriptrt.StarDict {
	var result pipeline.CreatePipelineDomainThresholdOverrideResult
	if r != nil && r.CreatePipelineDomainThresholdOverrideResult != nil {
		result = *r.CreatePipelineDomainThresholdOverrideResult
	}
	return scriptrt.StarDict{
		"overrides": scriptrt.MakeStarValue("created override rows", domainThresholdOverrideResults(result.Overrides)),
	}
}

type getActiveDomainThresholdOverridesResult struct {
	*pipeline.GetActivePipelineDomainThresholdOverridesResult
}

func (r *getActiveDomainThresholdOverridesResult) Attrs() scriptrt.StarDict {
	var result pipeline.GetActivePipelineDomainThresholdOverridesResult
	if r != nil && r.GetActivePipelineDomainThresholdOverridesResult != nil {
		result = *r.GetActivePipelineDomainThresholdOverridesResult
	}
	return scriptrt.StarDict{
		"overrides": scriptrt.MakeStarValue("currently active override rows", domainThresholdOverrideResults(result.Overrides)),
	}
}

type markDomainThresholdOverridesUsedResult struct {
	*pipeline.MarkPipelineDomainThresholdOverridesUsedResult
}

func (r *markDomainThresholdOverridesUsedResult) Attrs() scriptrt.StarDict {
	var result pipeline.MarkPipelineDomainThresholdOverridesUsedResult
	if r != nil && r.MarkPipelineDomainThresholdOverridesUsedResult != nil {
		result = *r.MarkPipelineDomainThresholdOverridesUsedResult
	}
	return scriptrt.StarDict{
		"overrides": scriptrt.MakeStarValue("override rows marked used", domainThresholdOverrideResults(result.Overrides)),
	}
}

func domainThresholdOverrideResults(overrides []pipeline.PipelineDomainThresholdOverride) []*domainThresholdOverrideResult {
	results := make([]*domainThresholdOverrideResult, 0, len(overrides))
	for _, override := range overrides {
		results = append(results, &domainThresholdOverrideResult{override: override})
	}
	return results
}

type registeredPipeline struct {
	registration pipeline.PipelineRegistration
}

func (r *registeredPipeline) Attrs() scriptrt.StarDict {
	var registration pipeline.PipelineRegistration
	if r != nil {
		registration = r.registration
	}
	return scriptrt.StarDict{
		"name":            scriptrt.MakeStarValue("the pipeline's registered name, the tag its runs carry", registration.Name),
		"script_name":     scriptrt.MakeStarValue("the script that runs the pipeline", registration.Scope.ScriptName),
		"entrypoint_name": scriptrt.MakeStarValue("the script entrypoint that runs the pipeline", registration.Scope.EntrypointName),
	}
}

type registeredPipelineDetail struct {
	*pipeline.GetPipelineResult
}

func (r *registeredPipelineDetail) Attrs() scriptrt.StarDict {
	var result pipeline.GetPipelineResult
	if r != nil && r.GetPipelineResult != nil {
		result = *r.GetPipelineResult
	}
	// make, not a nil slice, so a pipeline with no recorded spec reads as an
	// empty list instead of None
	phases := make([]*registeredPipelinePhase, 0, len(result.Phases))
	for _, phase := range result.Phases {
		phases = append(phases, &registeredPipelinePhase{phase: phase})
	}
	attrs := (&registeredPipeline{registration: result.Pipeline}).Attrs()
	attrs["phases"] = scriptrt.MakeStarValue("the pipeline's phases in spec order, read from the active script's spec, else the newest recorded one; empty when no spec is recorded", phases)
	return attrs
}

type registeredPipelinePhase struct {
	phase pipeline.SpecPhase
}

func (r *registeredPipelinePhase) Attrs() scriptrt.StarDict {
	var phase pipeline.SpecPhase
	if r != nil {
		phase = r.phase
	}
	return scriptrt.StarDict{
		"name":        scriptrt.MakeStarValue("the phase name", string(phase.Name)),
		"scope_level": scriptrt.MakeStarValue("the level an override on this phase is filed at: rack for a rack-grouped phase, else domain", string(phase.ScopeLevel)),
	}
}

// e2e touchless has its own phase normalizer because this Starlark wrapper exposes the
// touchless phase vocabulary; future registered pipelines may accept a different
// set of phase names before calling the generic pipeline store API
// e2eDomainThresholdOverridePhases only casts -- normalization happens once,
// downstream, at the shared validation boundary before the phases reach the store.
func e2eDomainThresholdOverridePhases(phases []string) []pipeline.PhaseType {
	result := make([]pipeline.PhaseType, 0, len(phases))
	for _, phase := range phases {
		result = append(result, pipeline.PhaseType(phase))
	}
	return result
}

const e2eEntrypointRegistryReadChangeID = "screentest_e2e_entrypoint_registry_read"

// e2eTouchlessPipelineScope resolves an e2e touchless pipeline entrypoint name
// to a scope the tenant registered; an empty name targets the production
// entrypoint without a read
func (m *Module) e2eTouchlessPipelineScope(ctx workflow.Context, entrypointName string) (pipeline.PipelineScope, error) {
	if entrypointName == "" {
		return pipeline.TouchlessPipelineScope(), nil
	}
	scope := pipeline.PipelineScope{
		ScriptName:     pipeline.TouchlessPipelineScriptName,
		EntrypointName: entrypointName,
	}
	// older histories recorded no registry read here, and their entrypoint was
	// already validated when they ran
	if workflow.GetVersion(ctx, e2eEntrypointRegistryReadChangeID, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return scope, nil
	}
	res, err := m.listPipelinesFn(ctx, pipeline.ListPipelinesArgs{}).Get(ctx)
	if err != nil {
		return pipeline.PipelineScope{}, fmt.Errorf("list registered pipelines: %w", err)
	}
	var registered []string
	for _, registration := range res.Pipelines {
		if registration.Scope.ScriptName != pipeline.TouchlessPipelineScriptName {
			continue
		}
		if registration.Scope == scope {
			return scope, nil
		}
		registered = append(registered, registration.Scope.EntrypointName)
	}
	return pipeline.PipelineScope{}, fmt.Errorf(
		"unknown pipeline entrypoint %q; registered entrypoints: %s",
		entrypointName,
		strings.Join(registered, ", "),
	)
}

// resetScopeIsRegistered reports whether a reset's pipeline is one the tenant
// registered. A registered pipeline groups by named domains and racks, so its
// reset needs the topology to name them
//
// TODO: delete this once the reset APIs take a registered pipeline's name
// instead of a script and entrypoint; a pipeline found by name is registered
func (m *Module) resetScopeIsRegistered(ctx workflow.Context, scope pipeline.PipelineScope) (bool, error) {
	res, err := m.listPipelinesFn(ctx, pipeline.ListPipelinesArgs{}).Get(ctx)
	if err != nil {
		return false, fmt.Errorf("list registered pipelines: %w", err)
	}
	return slices.ContainsFunc(res.Pipelines, func(registration pipeline.PipelineRegistration) bool {
		return registration.Scope == scope
	}), nil
}

func resolveMaestroURL(hostname string) string {
	if hostname == "" || hostname == "localhost" {
		return "http://localhost:6787"
	}
	if strings.HasPrefix(hostname, "http://") || strings.HasPrefix(hostname, "https://") {
		return strings.TrimRight(hostname, "/")
	}
	return "https://" + hostname
}

// NewModule creates a new screentest module.
//
// logger, nodeRegistry, topologyProvider, and resultsModule are required;
// construction fails without them. slurmProvider is optional: the loaders
// wire it only when the slurm module is loaded, and every call site
// nil-gates it — slurm-backed features (reservation listing, reservation/
// state node selection) degrade to their slurm-less behavior rather than
// failing construction.
//
// resultsModule is constructed by the caller — the screentest_results
// module spec under the dynamic loader, or inline under the static loader —
// and passed in. Splitting it out lets its Temporal activity register under
// a module name the dynamic dispatcher can resolve independently of
// screentest.
//
// metrics bundles every OTEL handle owned by the screentest module; the
// module's constructor builds it via InitMetrics and passes it in. A nil bundle
// (or a bundle with nil fields) disables the corresponding metric recording —
// receivers are nil-safe.
func NewModule(
	config *ModuleConfig,
	w worker.Worker,
	rt *scriptrt.Runtime,
	logger *slog.Logger,
	topologyProvider TopologyProvider,
	slurmProvider SlurmProvider,
	temporalUIBaseURL string,
	workflowLogsBaseURL string,
	pool *pgxpool.Pool,
	mainStore store.Store,
	nodeRegistry NodeRegistryProvider,
	nodePresence NodePresenceProvider,
	nicoProvider NicoProvider,
	datacenter string,
	maestroHostname string,
	objectstoreModule *objectstore.Module,
	httpModule *httpmodule.Module,
	resultsModule *results.Module,
	wfOps ScreentestWorkflowOperations,
	slackSender SlackSender,
	metrics *Metrics,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	publisherOptions ...sharedresultstore.Option,
) (*Module, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}
	if resultsModule == nil {
		return nil, fmt.Errorf("results module is required")
	}
	var stMetrics *ScreenTestMetrics
	if metrics != nil {
		stMetrics = metrics.ScreenTest
	}

	if config == nil {
		return nil, fmt.Errorf("screentest config cannot be nil")
	}
	config.ApplyDefaults()

	if nodeRegistry == nil {
		return nil, fmt.Errorf("node registry is not set")
	}
	if topologyProvider == nil {
		return nil, fmt.Errorf("topology provider is not set")
	}

	// Validate configuration
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid screentest config: %w", err)
	}

	config.applyRuntimeDefaults()

	var slackDirectSender SlackDirectSender
	if sender, ok := slackSender.(SlackDirectSender); ok {
		slackDirectSender = sender
	} else if config.NotificationSlackChannelV2 != "" {
		return nil, fmt.Errorf("notification_slack_channel_v2 is configured but Slack sender does not support direct sends")
	}

	// A typo'd module list must not silently screen unscoped: the flag
	// promises claim scoping, so missing nico is a configuration error.
	if config.ClaimScopedSelectionEnabled && nicoProvider == nil {
		return nil, fmt.Errorf("claim_scoped_selection_enabled is set but the nico module is not loaded")
	}

	thresholdGenerator := results.NewThresholdGenerator(resultsModule.Store(), config.MinSamplesForThreshold)
	options := []sharedresultstore.Option{sharedresultstore.WithObjectStore("objectstore", objectstoreModule)}
	options = append(options, publisherOptions...)
	sharedResultStore, err := sharedresultstore.New(config.SharedResultStorePublisher, httpModule, w, options...)
	if err != nil {
		return nil, err
	}

	hm := &Module{
		config:                      config,
		logger:                      logger,
		Runtime:                     rt,
		Worker:                      w,
		topologyProvider:            topologyProvider,
		slurmProvider:               slurmProvider,
		temporalUIBaseURL:           temporalUIBaseURL,
		workflowLogsBaseURL:         workflowLogsBaseURL,
		pool:                        pool,
		mainStore:                   mainStore,
		temporalStore:               temporalindexer.NewTemporalStore(mainStore, pool, ""),
		nodeRegistryProvider:        nodeRegistry,
		nicoProvider:                nicoProvider,
		nodePresenceProvider:        nodePresence,
		categoryIgnoreList:          config.CategoryIgnoreList,
		categorySelectionEnabled:    config.CategorySelectionEnabled,
		claimScopedSelectionEnabled: config.ClaimScopedSelectionEnabled,
		metrics:                     stMetrics,
		datacenter:                  datacenter,
		maestroURL:                  resolveMaestroURL(maestroHostname),
		resultsModule:               resultsModule,
		thresholdGenerator:          thresholdGenerator,
		resultsStore:                resultsModule.Store(),
		classificationStore:         NewFailureClassificationStore(pool),
		runAnalysisStore:            NewRunAnalysisStore(pool),
		agentIndexStore:             agent.NewAgentIndexStore(pool),
		syncHTTPClient:              newSyncClient(config),
		artifactViewClient:          newArtifactViewClient(config),
		objectstoreModule:           objectstoreModule,
		sharedResultStore:           sharedResultStore,
		kg:                          knowledge.New(pool),
		slackSender:                 slackSender,
		slackDirectSender:           slackDirectSender,
		wfOps:                       wfOps,
		tenantWorkflowExecutor:      tenantWorkflowExecutor,
	}
	if objectstoreModule != nil {
		hm.presignedURLProvider = objectstoreModule
	}

	// Register activities
	ha := &screentestActivities{module: hm}
	dispatchDocuments := &dispatchDocumentActivities{
		publisher: sharedResultStore,
		getRun: func(ctx context.Context, runID string) (*ScreenTestRun, error) {
			return GetScreenTestRun(ctx, pool, runID)
		},
	}
	hm.validateDispatchContractFn = temporalutil.RegisterActivity(w, "screentest", "validate_dispatch_contract",
		dispatchDocuments.validateDispatchContract, temporalutil.Timeout{StartToClose: 30 * time.Second, ScheduleToClose: time.Minute})
	hm.publishDispatchFn = temporalutil.RegisterActivity(w, "screentest", "publish_dispatch",
		dispatchDocuments.publishDispatch, temporalutil.Timeout{StartToClose: dispatchPublicationAttemptTimeout, ScheduleToClose: 30 * time.Second},
		temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 2 * time.Second, MaximumAttempts: 3,
		}))
	hm.prepareDispatchRecordFn = temporalutil.RegisterActivity(w, "screentest", "prepare_dispatch_record",
		dispatchDocuments.prepareDispatchRecord, temporalutil.Timeout{StartToClose: time.Minute, ScheduleToClose: 5 * time.Minute})
	// Both activities can sweep every configured data hall serially (a fully
	// paginated NICo read per hall plus the registry join), so they get the
	// slow budget rather than DefaultFastTimeout's one-minute StartToClose.
	hm.fetchCandidateNodesFn = temporalutil.RegisterActivity(w, "screentest", "fetch_candidate_nodes",
		ha.fetchCandidateNodes, temporalutil.DefaultSlowTimeout)
	hm.listClaimedNodesFn = temporalutil.RegisterActivity(w, "screentest", "list_claimed_nodes",
		ha.listClaimedNodes, temporalutil.DefaultSlowTimeout)
	hm.getTopologyFn = temporalutil.RegisterActivity(w, "screentest", "get_topology",
		ha.getTopology, temporalutil.DefaultFastTimeout)
	hm.getHostnamesInDomainFn = temporalutil.RegisterActivity(w, "screentest", "get_hostnames_in_domain",
		ha.getHostnamesInDomain, temporalutil.DefaultFastTimeout)
	hm.getNodeLocationsFn = temporalutil.RegisterActivity(w, "screentest", "get_node_locations",
		ha.getNodeLocations, temporalutil.DefaultFastTimeout)
	hm.getScreenTestProcessStatusFn = temporalutil.RegisterActivity(w, "screentest", "get_screen_test_process_status",
		ha.GetScreenTestProcessStatus, temporalutil.DefaultFastTimeout)
	hm.executeScreenTestWorkflowFn = temporalutil.RegisterActivity(w, "screentest", "execute_screen_test_workflow",
		ha.executeScreenTestWorkflow, temporalutil.Timeout{
			StartToClose:    30 * 24 * time.Hour,
			ScheduleToClose: 30 * 24 * time.Hour,
		})
	hm.createRunRecordFn = temporalutil.RegisterActivity(w, "screentest", "insert_run_in_db",
		ha.createRunRecord, temporalutil.DefaultFastTimeout)
	hm.checkpointScreentestRunFn = temporalutil.RegisterActivity(w, "screentest", "checkpoint_screentest_run",
		ha.checkpointScreentestRun, temporalutil.DefaultFastTimeout)
	hm.sendCompletionNotificationV2Fn = temporalutil.RegisterActivity(w, "screentest", "send_completion_notification_v2",
		ha.sendCompletionNotificationV2, temporalutil.DefaultFastTimeout)
	// any failure of a notification send activity is retried a few times with
	// backoff so a transient blip does not lose a notice; the attempts are
	// capped because unbounded retries would hold the calling tick for the
	// whole timeout during an outage
	notificationRetryPolicy := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{
		InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 4 * time.Second, MaximumAttempts: 3,
	})
	hm.sendPipelineNotificationFn = temporalutil.RegisterActivity(w, "screentest", "send_pipeline_notification",
		ha.sendPipelineNotification, temporalutil.DefaultFastTimeout, notificationRetryPolicy)
	hm.listRaisedPipelineNotificationsFn = temporalutil.RegisterActivity(w, "screentest", "list_raised_pipeline_notifications",
		ha.listRaisedPipelineNotifications, temporalutil.DefaultFastTimeout)
	hm.sendPipelineNotificationsFn = temporalutil.RegisterActivity(w, "screentest", "send_pipeline_notifications",
		ha.sendPipelineNotifications, temporalutil.Timeout{
			StartToClose:    5 * time.Minute,
			ScheduleToClose: 5 * time.Minute,
		}, notificationRetryPolicy)
	hm.dispatchRunAnalysisFn = temporalutil.RegisterActivity(w, "screentest", "dispatch_run_analysis",
		ha.dispatchRunAnalysis, temporalutil.DefaultFastTimeout)
	hm.checkpointPhaseRunInsertFn = temporalutil.RegisterActivity(w, "screentest", "checkpoint_phase_run_start",
		ha.checkpointPhaseRunStart, temporalutil.DefaultFastTimeout)
	hm.checkpointPhaseRunUpdateFn = temporalutil.RegisterActivity(w, "screentest", "checkpoint_phase_run_update",
		ha.checkpointPhaseRunUpdate, temporalutil.DefaultFastTimeout)
	hm.updateRunNodesFn = temporalutil.RegisterActivity(w, "screentest", "update_run_nodes",
		ha.updateRunNodes, temporalutil.DefaultFastTimeout)
	hm.executeScreenTestCanLaunchFn = temporalutil.RegisterActivity(w, "screentest", "execute_screen_test_can_launch_fn",
		ha.executeScreenTestCanLaunchFn, temporalutil.DefaultFastTimeout)
	hm.resolveScreenTestOptionsFn = temporalutil.RegisterActivity(w, "screentest", "resolve_screen_test_options",
		ha.resolveScreenTestOptions, temporalutil.DefaultFastTimeout)
	hm.launchScreenTestsFn = temporalutil.RegisterActivity(w, "screentest", launchScreenTestsActivityName,
		ha.launchScreenTests, launchScreenTestsTimeout(1, 0), launchScreenTestsRetryPolicy)
	hm.updateScreenTestRunScriptIDFn = temporalutil.RegisterActivity(w, "screentest", "update_screen_test_run_script_id",
		ha.UpdateScreenTestRunScriptID, temporalutil.DefaultFastTimeout)
	hm.getScreentestRunSummaryFn = temporalutil.RegisterActivity(w, "screentest", "get_screentest_run_summary",
		ha.GetScreentestRunSummary, temporalutil.DefaultFastTimeout)
	hm.getFailureMessageFn = temporalutil.RegisterActivity(w, "screentest", "get_failure_message",
		ha.GetFailureMessage, temporalutil.DefaultFastTimeout)
	// HeartbeatTimeout pairs with the per-row activity.RecordHeartbeat call; a
	// hung DB write is cancelled by Temporal after the heartbeat deadline rather
	// than waiting out the full StartToClose.
	hm.runRegexClassificationFn = temporalutil.RegisterActivity(w, "screentest", "run_regex_classification",
		ha.runRegexClassification, temporalutil.Timeout{
			StartToClose:     1 * time.Minute,
			ScheduleToClose:  30 * time.Minute,
			HeartbeatTimeout: 15 * time.Second,
		})
	hm.getFailureDetailsFn = temporalutil.RegisterActivity(w, "screentest", "get_failure_details",
		ha.getFailureDetails, temporalutil.DefaultFastTimeout)
	hm.getSimilarPastFailuresFn = temporalutil.RegisterActivity(w, "screentest", "get_similar_past_failures",
		ha.getSimilarPastFailures, temporalutil.DefaultFastTimeout)
	hm.getNodeFailureHistoryFn = temporalutil.RegisterActivity(w, "screentest", "get_node_failure_history",
		ha.getNodeFailureHistory, temporalutil.DefaultFastTimeout)
	hm.getClassifiedFailuresFn = temporalutil.RegisterActivity(w, "screentest", "get_classified_failures",
		ha.getClassifiedFailures, temporalutil.DefaultFastTimeout)
	hm.getTopologyContextFn = temporalutil.RegisterActivity(w, "screentest", "get_topology_context",
		ha.getTopologyContext, temporalutil.DefaultFastTimeout)
	hm.getNodeFailureHistoryBySummaryFn = temporalutil.RegisterActivity(w, "screentest", "get_node_failure_history_by_summary",
		ha.getNodeFailureHistoryBySummary, temporalutil.DefaultFastTimeout)
	hm.upsertRunAnalysisFn = temporalutil.RegisterActivity(w, "screentest", "upsert_run_analysis",
		ha.upsertRunAnalysis, temporalutil.DefaultFastTimeout)
	hm.writeRunRecommendationMetricsFn = temporalutil.RegisterActivity(w, "screentest", "write_run_recommendation_metrics",
		ha.writeRunRecommendationMetrics, temporalutil.DefaultFastTimeout)
	hm.acquireAgentLockFn = temporalutil.RegisterActivity(w, "screentest", "acquire_agent_lock",
		ha.acquireAgentLock, temporalutil.DefaultFastTimeout)
	hm.writeAgentClassificationFn = temporalutil.RegisterActivity(w, "screentest", "write_agent_classification",
		ha.writeAgentClassification, temporalutil.DefaultFastTimeout)
	hm.writeAgentClassificationMetricsFn = temporalutil.RegisterActivity(w, "screentest", "write_agent_classification_metrics",
		ha.writeAgentClassificationMetrics, temporalutil.DefaultFastTimeout)
	hm.writeShadowClassificationFn = temporalutil.RegisterActivity(w, "screentest", "write_shadow_classification",
		ha.writeShadowClassification, temporalutil.DefaultFastTimeout)
	hm.markUnprocessedFailureTerminalFn = temporalutil.RegisterActivity(w, "screentest", "mark_unprocessed_failure_terminal",
		ha.markUnprocessedFailureTerminal, temporalutil.DefaultFastTimeout)
	hm.sumAgentClassificationTokensFn = temporalutil.RegisterActivity(w, "screentest", "sum_agent_classification_tokens",
		ha.sumAgentClassificationTokens, temporalutil.DefaultFastTimeout)
	hm.getCanonicalCategoryFn = temporalutil.RegisterActivity(w, "screentest", "get_canonical_category",
		ha.getCanonicalCategory, temporalutil.DefaultFastTimeout)
	hm.getFailuresByStateFn = temporalutil.RegisterActivity(w, "screentest", "get_failures_by_state",
		ha.getFailuresByState, temporalutil.DefaultFastTimeout)
	hm.checkpointNodeGroupBatchInsertFn = temporalutil.RegisterActivity(w, "screentest", "checkpoint_node_group_batch_insert",
		ha.checkpointNodeGroupBatchInsert, temporalutil.DefaultFastTimeout)
	hm.checkpointNodeGroupRunUpdateFn = temporalutil.RegisterActivity(w, "screentest", "checkpoint_node_group_run_update",
		ha.checkpointNodeGroupRunUpdate, temporalutil.DefaultFastTimeout)

	historyActivities := history.NewHistoryActivities(pool, hm.resolveDatacenterNodeIDsForHistory)
	hm.recordEventFn = temporalutil.RegisterActivity(w, "screentest", "record_event",
		historyActivities.RecordEvent, temporalutil.DefaultFastTimeout)
	hm.recordEventForWorkflowFn = temporalutil.RegisterActivity(w, "screentest", "record_event_for_workflow",
		historyActivities.RecordEventForWorkflow, temporalutil.DefaultFastTimeout)
	hm.batchRecordEventFn = temporalutil.RegisterActivity(w, "screentest", "batch_record_event",
		historyActivities.BatchRecordEvent, temporalutil.DefaultFastTimeout)
	hm.batchRecordEventForWorkflowFn = temporalutil.RegisterActivity(w, "screentest", "batch_record_event_for_workflow",
		historyActivities.BatchRecordEventForWorkflow, temporalutil.DefaultFastTimeout)
	hm.getLatestEventsFn = temporalutil.RegisterActivity(w, "screentest", "get_latest_event",
		historyActivities.GetLatestEvents, temporalutil.DefaultFastTimeout)
	hm.getLatestEventForAllScreenTestRunsFn = temporalutil.RegisterActivity(w, "screentest", "get_latest_event_for_all_screen_test_runs",
		historyActivities.GetLatestEventForAllScreenTestRuns, temporalutil.DefaultFastTimeout)
	hm.getHistoryEventsByDatacenterNodeIDsFn = temporalutil.RegisterActivity(w, "screentest", "get_history_events_by_datacenter_node_ids",
		historyActivities.GetHistoryEventsByDatacenterNodeIDs, temporalutil.DefaultFastTimeout)
	hm.getScreenTestStatusesByDatacenterNodeIDsFn = temporalutil.RegisterActivity(w, "screentest", "get_screen_test_statuses_by_datacenter_node_ids",
		historyActivities.GetScreenTestStatusesByDatacenterNodeIDs, temporalutil.DefaultFastTimeout)
	hm.getRunParticipantsFn = temporalutil.RegisterActivity(w, "screentest", "get_run_participants",
		historyActivities.GetRunParticipants, temporalutil.DefaultFastTimeout)
	hm.getLatestHistoryEventsByRunFn = temporalutil.RegisterActivity(w, "screentest", "get_latest_history_events_by_run",
		historyActivities.GetLatestHistoryEventsByRun, temporalutil.DefaultFastTimeout)

	// The sniff coverage writes are best-effort observability for the sniff
	// dispatcher, which calls them several times per 15-minute tick. The
	// default fast timeout retries for up to 30 minutes, so a database outage
	// would stall the tick far past its own period; bound each call the way the
	// metrics module bounds its own best-effort writes.
	sniffActivities := sniff.NewActivities(pool)
	sniffWriteTimeout := temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	}
	hm.recordSniffCoverageFn = temporalutil.RegisterActivity(w, "screentest", "record_sniff_coverage",
		sniffActivities.RecordCoverage, sniffWriteTimeout)
	hm.recordSniffTickSummaryFn = temporalutil.RegisterActivity(w, "screentest", "record_sniff_tick_summary",
		sniffActivities.RecordTickSummary, sniffWriteTimeout)

	// The batch transition activity resolves hostnames with the same resolver history writes
	// use, so transitions and history rows attribute a hostname to the same registry node.
	pipelineActivities := pipeline.NewActivities(pool, mainStore, hm.resolveDatacenterNodeIDsForHistory)
	hm.resetPipelineDomainFn = temporalutil.RegisterActivity(w, "screentest", "reset_pipeline_domain",
		pipelineActivities.ResetPipelineDomain, temporalutil.DefaultFastTimeout)
	hm.resetPipelineTestsFn = temporalutil.RegisterActivity(w, "screentest", "reset_pipeline_domain_test",
		pipelineActivities.ResetPipelineTests, temporalutil.DefaultFastTimeout)
	hm.applyNodeTransitionFn = temporalutil.RegisterActivity(w, "screentest", "apply_node_transition",
		pipelineActivities.ApplyNodeTransition, temporalutil.DefaultFastTimeout)
	hm.batchApplyNodeTransitionFn = temporalutil.RegisterActivity(w, "screentest", "batch_apply_node_transition",
		pipelineActivities.BatchApplyNodeTransition, temporalutil.DefaultFastTimeout)
	hm.applyTransitionRecordsFn = temporalutil.RegisterActivity(w, "screentest", "apply_transition_records",
		pipelineActivities.ApplyTransitionRecords, temporalutil.DefaultFastTimeout)
	overrideActs := newOverrideActivities(pool)
	hm.overrideRunFn = temporalutil.RegisterActivity(w, "screentest", "override_run",
		overrideActs.OverrideRun, temporalutil.DefaultFastTimeout)
	hm.findCurrentDatacenterNodeIDsFn = temporalutil.RegisterActivity(w, "screentest", "find_current_datacenter_node_ids",
		func(ctx context.Context, args findCurrentDatacenterNodeIDsArgs) (*findCurrentDatacenterNodeIDsResult, error) {
			return findCurrentDatacenterNodeIDs(ctx, hm.kg, args)
		}, temporalutil.DefaultFastTimeout)

	// register node lock activities
	hm.acquireNodeLocksFn = temporalutil.RegisterActivity(w, "screentest", "acquire_node_locks",
		ha.AcquireNodeLocks, temporalutil.DefaultFastTimeout)
	hm.releaseNodeLocksFn = temporalutil.RegisterActivity(w, "screentest", "release_node_locks",
		ha.ReleaseNodeLocks, temporalutil.DefaultFastTimeout)
	hm.cleanupOldNodeLocksFn = temporalutil.RegisterActivity(w, "screentest", "cleanup_old_node_locks",
		ha.CleanupOldNodeLocks, temporalutil.DefaultFastTimeout)
	hm.markNodeProcessedFn = temporalutil.RegisterActivity(w, "screentest", "mark_node_processed",
		ha.MarkNodeProcessed, temporalutil.DefaultFastTimeout)
	hm.listLockedNodesFn = temporalutil.RegisterActivity(w, "screentest", "list_locked_nodes",
		ha.ListLockedNodes, temporalutil.DefaultFastTimeout)
	hm.insertPhaseTemporalRunFn = temporalutil.RegisterActivity(
		w, "screentest", "insert_phase_temporal_run",
		ha.insertPhaseTemporalRun,
		temporalutil.DefaultFastTimeout,
	)
	hm.insertOrchestrationTemporalRunFn = temporalutil.RegisterActivity(
		w, "screentest", "insert_orchestration_temporal_run",
		ha.insertOrchestrationTemporalRun,
		temporalutil.DefaultFastTimeout,
	)

	// register node state activities
	hm.markNodeStateFn = temporalutil.RegisterActivity(w, "screentest", "mark_node_state",
		ha.MarkNodeState, temporalutil.DefaultFastTimeout)

	// register pipeline store activities
	hm.getOrCreatePipelineRunFn = temporalutil.RegisterActivity(w, "screentest", "get_or_create_pipeline_run",
		pipelineActivities.GetOrCreatePipelineRun, temporalutil.DefaultFastTimeout)
	hm.registerPipelineFn = temporalutil.RegisterActivity(w, "screentest", "register_pipeline",
		pipelineActivities.RegisterPipeline, temporalutil.DefaultFastTimeout)
	hm.listPipelinesFn = temporalutil.RegisterActivity(w, "screentest", "list_pipelines",
		pipelineActivities.ListPipelines, temporalutil.DefaultFastTimeout)
	hm.getPipelineFn = temporalutil.RegisterActivity(w, "screentest", "get_pipeline",
		pipelineActivities.GetPipeline, temporalutil.DefaultFastTimeout)
	hm.appendPipelineEligibleNodesFilterFn = temporalutil.RegisterActivity(w, "screentest", "append_pipeline_eligible_nodes_filter",
		ha.appendPipelineEligibleNodesFilter, temporalutil.DefaultFastTimeout)
	hm.setPipelineEligibleNodesFilterFn = temporalutil.RegisterActivity(w, "screentest", "set_pipeline_eligible_nodes_filter",
		ha.setPipelineEligibleNodesFilter, temporalutil.DefaultFastTimeout)
	hm.getPipelineEligibleNodesFilterFn = temporalutil.RegisterActivity(w, "screentest", "get_pipeline_eligible_nodes_filter",
		pipelineActivities.GetPipelineEligibleNodesFilter, temporalutil.DefaultFastTimeout)
	hm.getNodeLastTransitionsFn = temporalutil.RegisterActivity(w, "screentest", "get_node_last_transitions",
		pipelineActivities.GetNodeLastTransitions, temporalutil.DefaultFastTimeout)
	hm.getPipelineRetestMarksFn = temporalutil.RegisterActivity(w, "screentest", "get_pipeline_retest_marks",
		pipelineActivities.GetPipelineRetestMarks, temporalutil.DefaultFastTimeout)
	hm.setE2EDynamicThresholdTagsFn = temporalutil.RegisterActivity(w, "screentest", "set_e2e_dynamic_threshold_tags",
		ha.setE2EDynamicThresholdTags, temporalutil.DefaultFastTimeout)
	hm.getE2EDynamicThresholdTagsFn = temporalutil.RegisterActivity(w, "screentest", "get_e2e_dynamic_threshold_tags",
		ha.getE2EDynamicThresholdTags, temporalutil.DefaultFastTimeout)
	hm.createPipelineDomainThresholdOverrideFn = temporalutil.RegisterActivity(w, "screentest", "create_pipeline_domain_threshold_override",
		ha.createPipelineDomainThresholdOverride, temporalutil.DefaultFastTimeout)
	hm.getActivePipelineDomainThresholdOverridesFn = temporalutil.RegisterActivity(w, "screentest", "get_active_pipeline_domain_threshold_overrides",
		pipelineActivities.GetActivePipelineDomainThresholdOverrides, temporalutil.DefaultFastTimeout)
	hm.markPipelineDomainThresholdOverridesUsedFn = temporalutil.RegisterActivity(w, "screentest", "mark_pipeline_domain_threshold_overrides_used",
		pipelineActivities.MarkPipelineDomainThresholdOverridesUsed, temporalutil.DefaultFastTimeout)

	// register sync node health history activities
	syncActivities := &syncNodeHealthHistoryActivities{
		store:          hm.resultsStore,
		config:         hm.config,
		syncHTTPClient: hm.syncHTTPClient,
	}
	hm.getMaxNodeHealthHistoryIDFn = temporalutil.RegisterActivity(w, "screentest", "get_max_node_health_history_id",
		syncActivities.getMaxNodeHealthHistoryID, temporalutil.DefaultFastTimeout)
	hm.fetchRemoteNodeHealthHistoryFn = temporalutil.RegisterActivity(w, "screentest", "fetch_remote_node_health_history",
		syncActivities.fetchRemoteNodeHealthHistory, temporalutil.DefaultFastTimeout)
	hm.upsertNodeHealthFn = temporalutil.RegisterActivity(w, "screentest", "upsert_node_health",
		syncActivities.upsertNodeHealth, temporalutil.DefaultFastTimeout)

	// register threshold generation activity
	hm.regenerateThresholdsFn = temporalutil.RegisterActivity(w, "screentest", "regenerate_thresholds",
		hm.regenerateThresholds, temporalutil.DefaultFastTimeout)

	// Initialize script functions
	hm.scriptFuncs = history.NewScriptFunctions(hm.recordEventFn)

	// Register workflows
	w.RegisterWorkflow(ScreenTestOrchestrationWorkflowName, hm.ScreenTestOrchestrationWorkflow)
	w.RegisterWorkflow(ScreenTestPhaseWorkflowName, hm.PhaseRunnerWorkflow)
	w.RegisterWorkflow(CleanUpNodeLocksWorkflowName, hm.CleanUpNodeLocksWorkflow)
	w.RegisterWorkflow(SyncNodeHealthHistoryWorkflowName, hm.SyncNodeHealthHistoryWorkflow)
	w.RegisterWorkflow(RegenerateThresholdsWorkflowName, hm.RegenerateThresholdsWorkflow)
	w.RegisterWorkflow(AgentClassificationWorkflowName, hm.RunAgentClassificationWorkflow)
	w.RegisterWorkflow(AgentClassificationFanOutWorkflowName, hm.AgentClassificationFanOutWorkflow)
	w.RegisterWorkflow(ScreenTestRunAnalysisWorkflowName, hm.ScreenTestRunAnalysisWorkflow)
	w.RegisterWorkflow(ClaimNodeWorkflowName, hm.ClaimNodeWorkflow)
	w.RegisterWorkflow(ClaimNodesWorkflowName, hm.ClaimNodesWorkflow)

	// Schedule lifecycle moved to the moduleloader reconciler.
	// See remediation-orchestrator/moduleloader/module_schedule_sync.go.

	return hm, nil
}

// Name returns the module name
func (m *Module) Name() string {
	return "screentest"
}

// Doc returns module documentation
func (m *Module) Doc() string {
	return "The screentest module provides multi-rack screen testing orchestration capabilities"
}

// SetResultsStore sets the results store (for testing with mocks)
func (m *Module) SetResultsStore(store ResultsStoreProvider) {
	m.resultsStore = store
}

// ToStarDict exports the module to Starlark
func (m *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	dict := scriptrt.StarDict{
		"E2E_TOUCHLESS_PIPELINE_TAG": scriptrt.MakeStarValue(
			"Tag that marks an e2e touchless pipeline run",
			E2ETouchlessPipelineTag,
		),
		"NODE_LOCK_MODE_ALL_OR_NOTHING": scriptrt.MakeStarValue(
			"node_lock_mode: acquire locks on all candidate nodes, fail if any is already locked (default)",
			string(NodeLockAllOrNothing),
		),
		"NODE_LOCK_MODE_BEST_EFFORT": scriptrt.MakeStarValue(
			"node_lock_mode: acquire locks on free nodes, drop already-locked nodes, proceed with the subset",
			string(NodeLockBestEffort),
		),
		"NODE_LOCK_MODE_NONE": scriptrt.MakeStarValue(
			"node_lock_mode: skip locking entirely; all candidate nodes proceed (relies on Slurm for exclusivity)",
			string(NodeLockNone),
		),
		"list_claimed_nodes": scriptrt.MakeStarFn(
			"List the validated claimed nodes screening may use: Ready instances with the "+
				"screening claim label, hostname and serial resolved from the node registry "+
				"by NICo machine ID, "+
				"and the overlay IP the machine is reachable on while claimed. The screening pipeline "+
				"uses this to map selected hostnames to overlay IPs (and serials) at connect time. "+
				"Example: r = screentest.list_claimed_nodes(); "+
				"ip_by_host = {n.hostname: n.overlay_ip for n in r.nodes}",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: "Limit the listing to one data hall; empty sweeps every configured hall.", Optional: true, Default: ""},
				{Name: "status", Doc: "Keep only nodes whose instance status matches (Ready also requires a dialable overlay IP); empty keeps every status so a caller can classify nodes mid-repair or still converging.", Optional: true, Default: nico.InstanceStatusReady},
			},
			[]scriptrt.Return{{Name: "result", Doc: "ListClaimedNodesResult with the validated claimed nodes."}},
			func(ctx workflow.Context, dataHall, status string) (*ListClaimedNodesResult, error) {
				result, err := m.listClaimedNodesFn(ctx, ListClaimedNodesArgs{DataHall: dataHall, Status: status}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("list_claimed_nodes activity failed: %w", err)
				}
				return result, nil
			},
		),

		"pipeline_node_transition_args": scriptrt.MakeStarFn(
			"Construct a typed transition args value for apply_node_transition",
			[]scriptrt.Param{
				{Name: "pipeline_run_id", Doc: "The pipeline run ID."},
				{Name: "hostname", Doc: "Node hostname."},
				{Name: "transition_type", Doc: "One of screentest.TRANSITION_*."},
				{Name: "phase", Doc: "One of screentest.PHASE_*."},
				{Name: "domain_name", Doc: "Optional domain name.", Optional: true, Default: ""},
				{Name: "from_reservation", Doc: "Optional source reservation.", Optional: true, Default: ""},
				{Name: "to_reservation", Doc: "Optional destination reservation.", Optional: true, Default: ""},
				{Name: "test_workflow_name", Doc: "Optional test workflow name.", Optional: true, Default: ""},
				{Name: "screentest_orchestration_id", Doc: "Optional orchestration ID.", Optional: true, Default: ""},
				{Name: "reason_code", Doc: "One of screentest.REASON_*.", Optional: true, Default: string(pipeline.ReasonCodeNone)},
				{Name: "reason", Doc: "Optional free-form reason.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "pipeline_node_transition_args", Doc: "Typed pipeline_node_transition_args value."}},
			func(ctx workflow.Context, pipelineRunID int64, hostname, transitionType, phase, domainName, fromReservation, toReservation, testWorkflowName, screentestOrchestrationID, reasonCode, reason string) (*nodeTransitionArgs, error) {
				return &nodeTransitionArgs{
					NodeTransitionArgs: pipeline.NodeTransitionArgs{
						PipelineRunID:             pipelineRunID,
						Hostname:                  strPtrOrEmpty(hostname),
						TransitionType:            pipeline.NodeTransitionType(transitionType),
						Phase:                     pipeline.NormalizePhaseToken(phase),
						DomainName:                strPtrOrEmpty(domainName),
						FromReservation:           strPtrOrEmpty(fromReservation),
						ToReservation:             strPtrOrEmpty(toReservation),
						TestWorkflowName:          strPtrOrEmpty(testWorkflowName),
						ScreentestOrchestrationID: strPtrOrEmpty(screentestOrchestrationID),
						ReasonCode:                pipeline.ReasonCodeType(reasonCode),
						Reason:                    strPtrOrEmpty(reason),
					},
				}, nil
			},
		),

		"pipeline_node_state_args": scriptrt.MakeStarFn(
			"Construct a typed node_state args value for apply_node_transition",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "Node hostname; resolved to datacenter_node_id via node registry in apply_node_transition."},
				{Name: "current_phase", Doc: "One of screentest.PHASE_*."},
				{Name: "current_phase_status", Doc: "One of screentest.STATUS_*."},
				{Name: "next_step", Doc: "One of screentest.PHASE_*."},
				{Name: "domain_name", Doc: "Optional domain name.", Optional: true, Default: ""},
				{Name: "current_test_workflow_name", Doc: "Optional current test workflow.", Optional: true, Default: ""},
				{Name: "current_screentest_orchestration_id", Doc: "Optional current orchestration.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "pipeline_node_state_args", Doc: "Typed pipeline_node_state_args value."}},
			func(ctx workflow.Context, hostname, currentPhase, currentPhaseStatus, nextStep, domainName, currentTestWorkflowName, currentScreentestOrchestrationID string) (*nodeStateArgs, error) {
				return &nodeStateArgs{
					NodeStateArgs: pipeline.NodeStateArgs{
						Hostname:                         strPtrOrEmpty(hostname),
						CurrentPhase:                     pipeline.NormalizePhaseToken(currentPhase),
						CurrentPhaseStatus:               pipeline.PhaseStatusType(currentPhaseStatus),
						NextStep:                         pipeline.NormalizePhaseToken(nextStep),
						DomainName:                       strPtrOrEmpty(domainName),
						CurrentTestWorkflowName:          strPtrOrEmpty(currentTestWorkflowName),
						CurrentScreentestOrchestrationID: strPtrOrEmpty(currentScreentestOrchestrationID),
					},
				}, nil
			},
		),

		"apply_node_transition": scriptrt.MakeStarFn(
			"Record a pipeline node transition and update its state projection in one transaction. "+
				"The datacenter_node_id is resolved from Node Registry using the hostname on the transition_args before the activity is dispatched.",
			[]scriptrt.Param{
				{Name: "transition_args", Doc: "Typed value from screentest.pipeline_node_transition_args(...)."},
				{Name: "state_args", Doc: "Typed value from screentest.pipeline_node_state_args(...)."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, transitionArgs *nodeTransitionArgs, stateArgs *nodeStateArgs) error {
				if transitionArgs == nil || stateArgs == nil {
					return fmt.Errorf("apply_node_transition: transition_args and state_args are required")
				}
				if transitionArgs.Hostname == nil || *transitionArgs.Hostname == "" {
					return fmt.Errorf("apply_node_transition: transition_args.hostname is required (used for node registry lookup)")
				}
				hostname := *transitionArgs.Hostname
				datacenterNodeID := ""

				if workflow.GetVersion(ctx, "apply_node_transition_node_registry_identity", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
					// Replay only: keep the old KG command sequence for workflow histories that
					// already executed apply_node_transition before Node Registry resolution shipped.
					kgRes, err := m.findCurrentDatacenterNodeIDsFn(ctx, findCurrentDatacenterNodeIDsArgs{
						Hostnames: []string{hostname},
					}).Get(ctx)
					if err != nil {
						workflow.GetLogger(ctx).Warn("apply_node_transition: KG lookup failed; skipping",
							"hostname", hostname,
							"transition_type", transitionArgs.TransitionType,
							"phase", transitionArgs.Phase,
							"error", err,
						)
						return nil
					}
					if kgRes != nil {
						entry := kgRes.HardwareInfo[hostname]
						if entry != nil {
							datacenterNodeID = entry.DatacenterNodeID
						}
					}
				} else {
					resolvedID, resolveErr := m.resolveDatacenterNodeIDForTransition(ctx, hostname)
					if resolveErr != nil {
						workflow.GetLogger(ctx).Warn("apply_node_transition: node registry lookup failed; skipping",
							"hostname", hostname,
							"transition_type", transitionArgs.TransitionType,
							"phase", transitionArgs.Phase,
							"error", resolveErr,
						)
						return nil
					}
					datacenterNodeID = resolvedID
				}

				if datacenterNodeID == "" {
					workflow.GetLogger(ctx).Warn("apply_node_transition: no datacenter_node_id for hostname; skipping",
						"hostname", hostname,
						"transition_type", transitionArgs.TransitionType,
						"phase", transitionArgs.Phase,
					)
					return nil
				}
				transitionCopy := transitionArgs.NodeTransitionArgs
				stateCopy := stateArgs.NodeStateArgs
				transitionCopy.DatacenterNodeID = datacenterNodeID
				stateCopy.DatacenterNodeID = datacenterNodeID
				if _, err := m.applyNodeTransitionFn(ctx, pipeline.ApplyNodeTransitionArgs{
					Transition: transitionCopy,
					State:      stateCopy,
				}).Get(ctx); err != nil {
					return fmt.Errorf("apply_node_transition activity: %w", err)
				}
				return nil
			},
		),
		"batch_apply_node_transition": scriptrt.MakeStarFn(
			"Record one pipeline node transition and state projection across a cohort of nodes in one activity, "+
				"one transaction per node. The transition and state are given once and stamped on every hostname; "+
				"hostnames are resolved to datacenter node IDs inside the activity. "+
				"Errors when the batch is malformed (missing or duplicate hostname, domain_names length mismatch); nothing is written. "+
				"Hostnames with no registry row are returned as skipped and hostnames whose write failed are returned as failed; "+
				"every other node is still written.",
			[]scriptrt.Param{
				{Name: "transition_args", Doc: "Typed value from screentest.pipeline_node_transition_args(...), applied to every node; its hostname/domain fields are ignored."},
				{Name: "state_args", Doc: "Typed value from screentest.pipeline_node_state_args(...), applied to every node; its hostname/domain fields are ignored."},
				{Name: "hostnames", Doc: "Node hostnames to record the transition for; a node may appear only once."},
				{Name: "domain_names", Doc: "Optional domain labels positionally matching hostnames; empty list stamps no domain.", Optional: true, Default: []string{}},
			},
			[]scriptrt.Return{
				{Name: "skipped_hostnames", Doc: "Hostnames with no datacenter_node_id in the registry. These were not written; every other node was."},
				{Name: "failed_hostnames", Doc: "Hostnames whose write failed. These were not written; every other node was."},
			},
			func(ctx workflow.Context, transitionArgs *nodeTransitionArgs, stateArgs *nodeStateArgs, hostnames []string, domainNames []string) ([]string, []string, error) {
				if transitionArgs == nil || stateArgs == nil {
					return nil, nil, fmt.Errorf("batch_apply_node_transition: transition_args and state_args must both be set")
				}
				if len(domainNames) != 0 && len(domainNames) != len(hostnames) {
					return nil, nil, fmt.Errorf("batch_apply_node_transition: domain_names has %d entries and hostnames has %d; they must match positionally",
						len(domainNames), len(hostnames))
				}
				if len(hostnames) == 0 {
					return nil, nil, nil
				}

				nodes := make([]pipeline.BatchNodeTransitionNode, 0, len(hostnames))
				for i, hostname := range hostnames {
					node := pipeline.BatchNodeTransitionNode{Hostname: hostname}
					if len(domainNames) != 0 && domainNames[i] != "" {
						node.DomainName = &domainNames[i]
					}
					nodes = append(nodes, node)
				}

				res, err := m.batchApplyNodeTransitionFn(ctx, pipeline.BatchApplyNodeTransitionArgs{
					Transition: transitionArgs.NodeTransitionArgs,
					State:      stateArgs.NodeStateArgs,
					Nodes:      nodes,
				}).Get(ctx)
				if err != nil {
					return nil, nil, fmt.Errorf("batch_apply_node_transition activity: %w", err)
				}
				return res.SkippedHostnames, res.FailedNodes, nil
			},
		),

		"pipeline_notification_args": scriptrt.MakeStarFn(
			"Construct pipeline notification arguments registered by Module.StarTypes for send_pipeline_notifications",
			[]scriptrt.Param{
				{Name: "phase", Doc: "Pipeline phase"},
				{Name: "test_name", Doc: "Operator-facing test identifier associated with the pipeline condition"},
				{Name: "node_hostnames", Doc: "Affected node hostnames"},
				{Name: "status", Doc: "Notification status shown in the message header", Optional: true, Default: "NEEDS_ACTION"},
				{Name: "reason", Doc: "Reason shown in the notification", Optional: true, Default: ""},
				{Name: "action", Doc: "Action shown in the notification", Optional: true, Default: ""},
				{Name: "footer_link_label", Doc: "Optional Remediation Orchestrator footer link label", Optional: true, Default: ""},
				{Name: "footer_link_path", Doc: "Optional Remediation Orchestrator footer link path", Optional: true, Default: ""},
				{Name: "notification_key", Doc: "Stable notification identity across pipeline runs. Explicit Domain or Rack scopes must use distinct keys. Empty disables database notification-state tracking", Optional: true, Default: ""},
				{Name: "domain_name", Doc: "Domain associated with the notification", Optional: true, Default: ""},
				{Name: "rack_name", Doc: "Rack associated with the notification. Requires domain_name", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "pipeline_notification_args", Doc: "Pipeline notification arguments"}},
			func(ctx workflow.Context, phase, testName string, nodeHostnames []string, status, reason, action, footerLinkLabel, footerLinkPath, notificationKey, domainName, rackName string) (*pipelineNotificationArgs, error) {
				if err := validatePipelineNotificationScope(domainName, rackName); err != nil {
					return nil, err
				}
				return &pipelineNotificationArgs{
					Status:          status,
					Phase:           phase,
					TestName:        testName,
					NodeHostnames:   slices.Clone(nodeHostnames),
					Reason:          reason,
					Action:          action,
					FooterLinkLabel: footerLinkLabel,
					FooterLinkPath:  footerLinkPath,
					NotificationKey: notificationKey,
					DomainName:      domainName,
					RackName:        rackName,
				}, nil
			},
		),

		"send_pipeline_notification": scriptrt.MakeStarFn(
			"Best-effort send of a formatted screentest pipeline notification to Slack",
			[]scriptrt.Param{
				{Name: "channel", Doc: "Slack channel alias configured in Remediation Orchestrator"},
				{Name: "script_name", Doc: "Pipeline script name"},
				{Name: "entrypoint_name", Doc: "Pipeline entrypoint name"},
				{Name: "pipeline_run_id", Doc: "Pipeline run ID"},
				{Name: "phase", Doc: "Pipeline phase"},
				{Name: "test_name", Doc: "Operator-facing test identifier associated with the pipeline condition"},
				{Name: "node_hostnames", Doc: "Affected node hostnames"},
				{Name: "status", Doc: "Notification status shown in the message header", Optional: true, Default: "NEEDS_ACTION"},
				{Name: "reason", Doc: "Reason shown in the notification", Optional: true, Default: ""},
				{Name: "action", Doc: "Action shown in the notification", Optional: true, Default: ""},
				{Name: "footer_link_label", Doc: "Optional Remediation Orchestrator footer link label", Optional: true, Default: ""},
				{Name: "footer_link_path", Doc: "Optional Remediation Orchestrator footer link path", Optional: true, Default: ""},
				{Name: "notification_key", Doc: "Stable notification identity across pipeline runs. Explicit Domain or Rack scopes must use distinct keys. Empty disables database notification-state tracking", Optional: true, Default: ""},
				{Name: "domain_name", Doc: "Domain associated with the notification", Optional: true, Default: ""},
				{Name: "rack_name", Doc: "Rack associated with the notification. Requires domain_name", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, channel, scriptName, entrypointName string, pipelineRunID int64, phase, testName string, nodeHostnames []string, status, reason, action, footerLinkLabel, footerLinkPath, notificationKey, domainName, rackName string) error {
				if err := validatePipelineNotificationScope(domainName, rackName); err != nil {
					return err
				}
				workflowID := ""
				if info := workflow.GetInfo(ctx); info != nil {
					workflowID = info.WorkflowExecution.ID
				}
				if _, err := m.sendPipelineNotificationFn(ctx, sendPipelineNotificationArgs{
					Channel:         channel,
					Status:          status,
					ScriptName:      scriptName,
					EntrypointName:  entrypointName,
					PipelineRunID:   pipelineRunID,
					Phase:           phase,
					TestName:        testName,
					NodeHostnames:   nodeHostnames,
					Reason:          reason,
					Action:          action,
					WorkflowID:      workflowID,
					FooterLinkLabel: footerLinkLabel,
					FooterLinkPath:  footerLinkPath,
					NotificationKey: notificationKey,
					DomainName:      domainName,
					RackName:        rackName,
				}).Get(ctx); err != nil {
					workflow.GetLogger(ctx).Warn("screentest pipeline notification activity failed",
						"channel", channel,
						"pipeline_run_id", pipelineRunID,
						"phase", phase,
						"test_name", testName,
						"error", err,
					)
				}
				return nil
			},
		),

		"send_pipeline_notifications": scriptrt.MakeStarFn(
			"Best-effort send of formatted screentest pipeline notifications to Slack in one activity",
			[]scriptrt.Param{
				{Name: "channel", Doc: "Slack channel alias configured in Remediation Orchestrator"},
				{Name: "script_name", Doc: "Pipeline script name"},
				{Name: "entrypoint_name", Doc: "Pipeline entrypoint name"},
				{Name: "pipeline_run_id", Doc: "Pipeline run ID"},
				{Name: "notifications", Doc: "Values from screentest.pipeline_notification_args"},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, channel, scriptName, entrypointName string, pipelineRunID int64, notifications []*pipelineNotificationArgs) error {
				if len(notifications) == 0 {
					return nil
				}
				batch := make([]pipelineNotificationArgs, len(notifications))
				for i, notification := range notifications {
					if notification == nil {
						return fmt.Errorf("send_pipeline_notifications: notification %d is nil", i)
					}
					batch[i] = *notification
					batch[i].NodeHostnames = slices.Clone(notification.NodeHostnames)
				}
				workflowID := ""
				if info := workflow.GetInfo(ctx); info != nil {
					workflowID = info.WorkflowExecution.ID
				}
				if _, err := m.sendPipelineNotificationsFn(ctx, sendPipelineNotificationsArgs{
					Channel:        channel,
					ScriptName:     scriptName,
					EntrypointName: entrypointName,
					PipelineRunID:  pipelineRunID,
					WorkflowID:     workflowID,
					Notifications:  batch,
				}).Get(ctx); err != nil {
					workflow.GetLogger(ctx).Warn("screentest pipeline notification batch activity failed",
						"channel", channel,
						"pipeline_run_id", pipelineRunID,
						"notification_count", len(batch),
						"error", err,
					)
				}
				return nil
			},
		),

		"validator": scriptrt.MakeStarFn(
			"Register a screen test validator workflow (single node, multi node, multi rack)",
			[]scriptrt.Param{
				{Name: "validation_workflow", Doc: "The workflow to validate node groups. The workflow must take a required screentest.NodeGroup argument, " +
					"an optional dict[string:any] argument for the launch_args, and return a dict with the following keys: " +
					"result, failure_reason, failed_test, repro_cmd, log_path, known_bad_nodes"},
				{Name: "on_node_pass", Doc: "Optional workflow to handle passed nodes", Optional: true, Default: (*workflows.Workflow)(nil)},
				{Name: "on_node_fail", Doc: "Optional workflow to handle failed nodes", Optional: true, Default: (*workflows.Workflow)(nil)},
				{Name: "preset_config_json", Doc: "Optional preset config JSON", Optional: true, Default: ""},
				{
					Name: "launch_args_config",
					Doc: "Optional launch args config for the validator workflow. " +
						"This should be a list of dicts, each with the following keys: name(required), type(required, string/number/boolean), default(required), description(optional), " +
						"group(optional, the UI form section), choices(optional, list of legal string values -> a select), multi(optional bool, with choices: multi-select whose value stays a comma-separated string), order(optional, integer render-order hint, lower first), " +
						"multiline(optional bool, string args without choices: always render a textarea), placeholder(optional string, HTML placeholder hint on text/number/textarea inputs; not for boolean args). " +
						"Refer to the `screentest.LaunchArgDefinition` type for more information. " +
						`Example: [{\"name\": \"test_arg\", \"type\": \"string\", \"description\": \"A test argument\", \"default\": \"default value\", \"group\": \"Tuning\"}]`,
					Optional: true,
					Default:  []map[string]interface{}{},
				},
				{Name: "can_launch", Doc: "Optional function to check if the screen test can be launched. The function will be invoked with a list of hostnames and must return a list of hostnames, which the test can be launched on. If no function is provided, it will be assumed that the screen test can be launched.", Optional: true, Default: (*starlark.Function)(nil)},
				{Name: "node_lock_mode", Doc: "How the orchestrator acquires per-node locks for runs of this validator: one of screentest.NODE_LOCK_MODE_ALL_OR_NOTHING (default), NODE_LOCK_MODE_BEST_EFFORT, NODE_LOCK_MODE_NONE", Optional: true, Default: string(NodeLockAllOrNothing)},
				{Name: "contract", Doc: "Optional validator protocol. Use \"dispatch\" for dispatch requests and result-record File references. Example: screentest.validator(validation_workflow, contract=\"dispatch\"). Empty string declares no contract.", Optional: true, Default: ""},
				{Name: "framework_name", Doc: "Optional framework name for a dispatch validator. When a 3.0 dispatch supplies framework.name, it must match this name before execution.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, validationWorkflow, onNodePass, onNodeFail *workflows.Workflow, presetConfigJson string, launchArgsConfig []map[string]interface{}, canLaunch *starlark.Function, nodeLockMode, contract, expectedFramework string) error {
				return m.screenTest(s, t, validationWorkflow, onNodePass, onNodeFail, presetConfigJson, launchArgsConfig, canLaunch, nodeLockMode, contract, expectedFramework)
			},
			scriptrt.AllowDuringValidation(),
		),
		"get_validator": scriptrt.MakeStarFn(
			"Get a validator for a given script and workflow",
			[]scriptrt.Param{
				{Name: "script_name", Doc: "The name of the script containing the workflows"},
				{Name: "workflow_name", Doc: "The name of the validation workflow"},
			},
			[]scriptrt.Return{
				{Name: "validator", Doc: "The validator instance"},
			},
			func(t *starlark.Thread, scriptName, workflowName string) (*Validator, error) {
				return m.getScreenTest(t, scriptName, workflowName)
			},
		),
		"start_screen_test": scriptrt.MakeStarFn(
			"Start a screen test workflow with the given options",
			[]scriptrt.Param{
				{Name: "script_name", Doc: "Name of the script containing the workflows"},
				{Name: "workflow_name", Doc: "Name of the validation workflow"},
				{Name: "node_selection", Doc: "Node selection configuration - one of slurm_reservation, explicit_nodes, or categories must be set"},
				{Name: "max_parallel_tests", Doc: "Maximum concurrent validations", Optional: true, Default: 0},
				{Name: "fixed_phase_configs", Doc: "Fixed phase configurations", Optional: true, Default: []interface{}{}},
				{Name: "sieve_config", Doc: "Sieve configuration", Optional: true, Default: (*SieveConfig)(nil)},
				{Name: "launch_args", Doc: "Launch arguments to pass to the entrypoint workflow", Optional: true, Default: map[string]any{}},
				{Name: "tags", Doc: "Tags to add to the screen test run", Optional: true, Default: []string{}},
				{Name: "custom_workflow_id_prefix", Doc: "Custom workflow ID prefix", Optional: true, Default: ""},
				{Name: "node_lock_mode", Doc: "How the orchestrator acquires per-node locks: one of screentest.NODE_LOCK_MODE_ALL_OR_NOTHING (default), NODE_LOCK_MODE_BEST_EFFORT, NODE_LOCK_MODE_NONE", Optional: true, Default: string(NodeLockAllOrNothing)},
				{Name: "run_async", Doc: "Whether to launch the screen test run asynchronously", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "workflow_id", Doc: "The workflow ID"},
				{Name: "run_id", Doc: "The run ID"},
			},
			func(t *starlark.Thread, scriptName, workflowName string, nodeSelection *NodeSelectionConfig,
				maxParallelTests int, fixedPhaseConfigs []interface{}, sieveConfig *SieveConfig,
				launchArgs map[string]any, tags []string, customWorkflowIDPrefix, nodeLockMode string, runAsync bool,
			) (string, string, error) {
				// Get temporal workflow context
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return "", "", fmt.Errorf("unable to get temporal workflow context")
				}

				result, err := m.fetchCandidateNodesFn(ctx, fetchCandidateNodesArgs{Options: ScreenTestOptions{NodeSelection: nodeSelection}}).Get(ctx)
				if err != nil {
					return "", "", fmt.Errorf("failed to fetch nodes: %w", err)
				}
				if len(result.Nodes) == 0 {
					return "", "", fmt.Errorf("no nodes were found for your node selection. Check your slurm_reservation, explicit_nodes, categories, node_states, or data_hall and try again")
				}

				// Validate that none of the candidate nodes are locked, unless this
				// validator opts out of locking entirely (relies on Slurm for exclusivity).
				if NodeLockMode(nodeLockMode) != NodeLockNone {
					listLockedNodesResult, err := m.listLockedNodesFn(ctx, ListLockedNodesArgs{RequestedNodes: result.Nodes}).Get(ctx)
					if err != nil {
						return "", "", fmt.Errorf("failed to check node conflicts: %w", err)
					}
					if len(listLockedNodesResult.LockedNodes) > 0 {
						lockedHostnames := make([]string, 0, len(listLockedNodesResult.LockedNodes))
						for _, e := range listLockedNodesResult.LockedNodes {
							lockedHostnames = append(lockedHostnames, e.Hostname)
						}
						return "", "", fmt.Errorf("some candidate nodes are locked - other screen tests are already running on the selected nodes. Locked nodes: %v", lockedHostnames)
					}
				}

				// Starlark forces all lists to []interface{}, so we need to convert it to []FixedPhaseConfig
				// Convert []interface{} to []FixedPhaseConfig
				typedPhaseConfigs := make([]FixedPhaseConfig, len(fixedPhaseConfigs))
				for i, config := range fixedPhaseConfigs {
					if fpc, ok := config.(*FixedPhaseConfig); ok {
						typedPhaseConfigs[i] = *fpc
					} else {
						return "", "", fmt.Errorf("invalid phase config type at index %d: expected *FixedPhaseConfig, got %T", i, config)
					}
				}

				if err := m.checkForDisabledPhaseStrategies(typedPhaseConfigs); err != nil {
					return "", "", err
				}

				return m.startScreenTest(t, scriptName, workflowName, nodeSelection, maxParallelTests, typedPhaseConfigs, sieveConfig, launchArgs, tags, customWorkflowIDPrefix, nodeLockMode, runAsync)
			},
		),
		"get_status_by_run_id": scriptrt.MakeStarFn(
			"Get the screen test status for each node in a specific screen test orchestration run",
			[]scriptrt.Param{
				{Name: "run_id", Doc: "The orchestration run ID returned by start_screen_test"},
			},
			[]scriptrt.Return{
				{Name: "statuses", Doc: "The map of status details by hostname for this run"},
			},
			func(t *starlark.Thread, runID string) (map[string]*ScreenTestStatus, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}
				if runID == "" {
					return nil, fmt.Errorf("run_id is required")
				}
				return m.getStatusesByRunID(ctx, runID)
			},
		),
		"get_failure_message": scriptrt.MakeStarFn(
			"Get the best available failure message for a screen test run",
			[]scriptrt.Param{
				{Name: "run_id", Doc: "The orchestration run ID returned by start_screen_test"},
				{Name: "datacenter_node_id", Doc: "Optional datacenter node ID filter", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Failure details keyed by datacenter node ID plus run-level summary"},
			},
			func(t *starlark.Thread, runID, datacenterNodeID string) (*GetFailureMessageResult, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}
				if runID == "" {
					return nil, fmt.Errorf("run_id is required")
				}

				res, err := m.getFailureMessageFn(ctx, GetFailureMessageArgs{RunID: runID, DatacenterNodeID: datacenterNodeID}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return res, nil
			},
		),
		"override_run": scriptrt.MakeStarFn(
			"Manually override a screen test run's result so the touchless pipeline picks "+
				"the nodes back up. Appends a marked PASSED/FAILED event per overridable node "+
				"into the run's own orchestration; only nodes whose latest result differs from "+
				"`result` are flipped. A later real run or override supersedes it.",
			[]scriptrt.Param{
				{Name: "run_id", Doc: "The run_id of the run to override (from the runs list)."},
				{Name: "reason", Doc: "Why the override is applied; recorded as the event `reason` tag for audit."},
				{Name: "nodes", Doc: "Optional SLURM node-list (e.g. \"node[001-003]\") to override a subset; empty overrides every overridable node in the run.", Optional: true, Default: ""},
				{Name: "result", Doc: "Target result, PASSED or FAILED. Defaults to PASSED.", Optional: true, Default: "PASSED"},
			},
			[]scriptrt.Return{
				{Name: "nodes_overridden", Doc: "Number of node events written."},
			},
			func(ctx workflow.Context, runID, reason, nodes, result string) (int, error) {
				if strings.TrimSpace(reason) == "" {
					return 0, fmt.Errorf("reason must not be empty")
				}
				if result != string(history.EventTypePassed) && result != string(history.EventTypeFailed) {
					return 0, fmt.Errorf("result must be PASSED or FAILED, got %q", result)
				}
				res, err := m.overrideRunFn(ctx, OverrideRunArgs{
					RunID:  runID,
					Reason: reason,
					Nodes:  nodes,
					Result: result,
				}).Get(ctx)
				if err != nil {
					return 0, err
				}
				return res.NodesOverridden, nil
			},
		),
		"record_sniff_coverage": scriptrt.MakeStarFn(
			"Record one sniff dispatcher tick's observations for one test. Upserts the per-(node, test) coverage snapshot and appends the events the tick implies (a disposition change on an existing row, and each launch outcome) in one transaction. Rows whose content is unchanged are not written, so repeating a tick is a no-op.",
			[]scriptrt.Param{
				{Name: "test_name", Doc: "The SNIFF_TESTS entry name, the label the freshness gauge uses"},
				{Name: "occurred_at", Doc: "RFC3339 time the dispatcher made these decisions (its workflow time)"},
				{Name: "rows", Doc: "One dict per node the tick saw: hostname, disposition, bucket, and optionally datacenter_node_id, eligibility_reason, latest_verdict (PASSED or FAILED) with latest_verdict_at (RFC3339)"},
				{Name: "launches", Doc: "One dict per start_screen_test call this tick: hostname plus workflow_id and run_id, or hostname plus error; optional dry_run", Optional: true, Default: []map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "events_written", Doc: "Events appended to the decision log"},
				{Name: "rows_written", Doc: "Snapshot rows inserted or changed"},
			},
			func(ctx workflow.Context, testName, occurredAt string, rows, launches []map[string]any) (int, int, error) {
				args, err := sniff.BuildRecordCoverageArgs(testName, occurredAt, rows, launches)
				if err != nil {
					return 0, 0, err
				}
				res, err := m.recordSniffCoverageFn(ctx, *args).Get(ctx)
				if err != nil {
					return 0, 0, fmt.Errorf("failed to record sniff coverage for %s: %w", testName, err)
				}
				return res.EventsWritten, res.RowsWritten, nil
			},
		),
		"record_sniff_tick_summary": scriptrt.MakeStarFn(
			"Record the one tick-scoped TICK_SUMMARY event for a sniff dispatcher tick. Fleet-wide counts (nodes per disposition, in flight, cap, due, launched, held back) belong here rather than on per-node events.",
			[]scriptrt.Param{
				{Name: "occurred_at", Doc: "RFC3339 time of the tick (the dispatcher's workflow time)"},
				{Name: "details", Doc: "Tick counts and flags, stored as the event details"},
			},
			[]scriptrt.Return{
				{Name: "event_id", Doc: "Id of the TICK_SUMMARY event"},
			},
			func(ctx workflow.Context, occurredAt string, details map[string]any) (int64, error) {
				at, err := sniff.ParseOccurredAt(occurredAt)
				if err != nil {
					return 0, err
				}
				res, err := m.recordSniffTickSummaryFn(ctx, sniff.RecordTickSummaryArgs{OccurredAt: at, Details: details}).Get(ctx)
				if err != nil {
					return 0, fmt.Errorf("failed to record sniff tick summary: %w", err)
				}
				return res.EventID, nil
			},
		),
		"get_status": scriptrt.MakeStarFn(
			"Get the screen test status for the specified nodes",
			[]scriptrt.Param{
				{Name: "script_name", Doc: "The name of the script containing the workflows"},
				{Name: "workflow_name", Doc: "The name of the validation workflow"},
				{Name: "nodes", Doc: "The hostnames of the nodes to get the status for"},
				{Name: "tags", Doc: "An optional list of tags that must have been set on the underlying screen test run. If provided, only those screen test runs that have at least one tag will be returned.", Optional: true, Default: []string{}},
				{Name: "lookback", Doc: "Optional time-based filter as a Go duration string (e.g. \"72h\", \"30m\"): ignore screentest events older than now minus this duration. Empty string disables the filter and considers all matching events.", Optional: true, Default: m.config.defaultLookback()},
				{Name: "apply_resets", Doc: "If true, per-node reset timestamps recorded via pipeline_reset_domain are applied: events before the most recent reset for a node are excluded. Requires pipeline_script_name and pipeline_entrypoint_name.", Optional: true, Default: false},
				{Name: "pipeline_script_name", Doc: "The name of the script containing the pipeline workflow that resets are scoped to. Required when apply_resets=True.", Optional: true, Default: ""},
				{Name: "pipeline_entrypoint_name", Doc: "The entrypoint name of the pipeline workflow that resets are scoped to. Required when apply_resets=True.", Optional: true, Default: ""},
				{Name: "verdict_event_types", Doc: "Optional list of event types (PASSED, FAILED, RUNNING, UNKNOWN, SKIPPED, CANCELED) considered a verdict. When set, populates verdict_event_type/verdict_occurred_at on the returned status with the latest event of one of these types, computed alongside the raw event_type/occurred_at fields in the same read. Ignored on the legacy replay branches.", Optional: true, Default: []string{}},
				{Name: "phase_name", Doc: "Optional exact recorded phase name. Touchless pipeline dispatch runs record the pipeline phase's name. Empty string leaves phase selection unrestricted.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "statuses", Doc: "The latest screen test status for each node"},
			},
			func(ctx workflow.Context, scriptName, workflowName string, nodes, tags []string, lookback string, applyResets bool, pipelineScriptName, pipelineEntrypointName string, verdictEventTypes []string, phaseName string) (map[string]*ScreenTestStatus, error) {
				var lookbackDuration time.Duration
				if lookback != "" {
					dur, err := time.ParseDuration(lookback)
					if err != nil {
						return nil, fmt.Errorf("invalid lookback %q: %w", lookback, err)
					}
					if dur < 0 {
						return nil, fmt.Errorf("lookback must be non-negative, got %v", dur)
					}
					lookbackDuration = dur
				}

				if applyResets && (pipelineScriptName == "" || pipelineEntrypointName == "") {
					return nil, fmt.Errorf("apply_resets=True requires pipeline_script_name and pipeline_entrypoint_name")
				}

				if err := m.validateStatusEntrypointExists(ctx, createEntrypointName(workflowName), scriptName); err != nil {
					return nil, fmt.Errorf("the specified script and workflow does not exist: %w", err)
				}

				// An unrecognised event type would filter to zero rows, which is
				// indistinguishable from a node that genuinely has no matching event.
				// A caller asking for the latest verdict would silently receive none
				// and read every node as never attempted, so reject the typo here
				// rather than let it read as data.
				for _, et := range verdictEventTypes {
					if !history.IsValidEventType(et) {
						return nil, fmt.Errorf("invalid event_type %q: want one of PASSED, FAILED, RUNNING, UNKNOWN, SKIPPED, CANCELED", et)
					}
				}

				// verdict_event_types reaches the compact branch alone. The two older branches
				// replay histories written before the filter existed, and changing what
				// they return would change downstream Starlark decisions on replay.
				switch workflow.GetVersion(ctx, "screentest_get_status_by_datacenter_node_id", workflow.DefaultVersion, 2) {
				case workflow.DefaultVersion:
					// lookbackDuration is intentionally not forwarded: this branch runs only
					// during replay of legacy workflow histories, whose original code
					// had no lookback filter. Applying lookback here would change the
					// returned status set, which could alter downstream Starlark decisions
					// and break replay determinism.
					return m.getStatusByHostname(ctx, scriptName, workflowName, nodes, tags)
				case 1:
					return m.getStatusByHostnameV2(ctx, scriptName, workflowName, nodes, tags, lookbackDuration, applyResets, pipelineScriptName, pipelineEntrypointName)
				default:
					return m.getStatusByHostnameV2Compact(ctx, scriptName, workflowName, nodes, tags, lookbackDuration, applyResets, pipelineScriptName, pipelineEntrypointName, verdictEventTypes, phaseName)
				}
			},
		),
		"pipeline_reset_domain": scriptrt.MakeStarFn(
			"Records a reset timestamp for every node in the topology domain containing the given hostname, scoped to the (pipeline_script_name, pipeline_entrypoint_name) pipeline. Subsequent calls to get_status for the same pipeline with apply_resets=True will only consider screentest events that occurred after the most recent reset per node. The reset also closes the domain's threshold override and the overrides of the racks its nodes sit in.",
			[]scriptrt.Param{
				{Name: "pipeline_script_name", Doc: "The name of the script containing the pipeline workflow that is recording the reset."},
				{Name: "pipeline_entrypoint_name", Doc: "The entrypoint name of the pipeline workflow that is recording the reset. Stored as-is; no screen-test prefix is applied."},
				{Name: "hostname", Doc: "Any hostname in the target domain. The topology provider expands this to the domain's membership, or the rack's when rack_name is set."},
				{Name: "rack_name", Doc: "Optional rack within the domain. When set, the reset narrows to that rack's nodes alone and the markers name the rack; the overrides closed are still the domain's and those of the racks the reset nodes sit in. A rack with no nodes in the domain is refused.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Reset result with domain_name, reset_hostnames, skipped, and reset_at."},
			},
			func(ctx workflow.Context, pipelineScriptName, pipelineEntrypointName, hostname, rackName string) (*pipelineResetResult, error) {
				if m.nodeRegistryProvider == nil {
					return nil, fmt.Errorf("a node registry provider is required")
				}
				if pipelineScriptName == "" || pipelineEntrypointName == "" {
					return nil, fmt.Errorf("pipeline_script_name and pipeline_entrypoint_name are required")
				}
				if hostname == "" {
					return nil, fmt.Errorf("hostname is required")
				}
				createdBy := resolveResetCreatedBy(ctx)

				scope := pipeline.PipelineScope{ScriptName: pipelineScriptName, EntrypointName: pipelineEntrypointName}
				registered, err := m.resetScopeIsRegistered(ctx, scope)
				if err != nil {
					return nil, err
				}
				domainRes, err := m.getHostnamesInDomainFn(ctx, getHostnamesInDomainArgs{
					Hostname:          hostname,
					RequireDomainName: registered,
					ResolveRacks:      registered,
					RackName:          rackName,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to resolve domain for hostname %q: %w", hostname, err)
				}
				if domainRes == nil || len(domainRes.Hostnames) == 0 {
					return nil, fmt.Errorf("topology returned no hostnames for domain of %q", hostname)
				}

				datacenterNodeIDs, datacenterNodeHostnames, missing, err := m.resolveResetTargets(ctx, domainRes.Hostnames)
				if err != nil {
					return nil, fmt.Errorf("failed to resolve domain hostnames via node registry: %w", err)
				}
				if len(missing) > 0 {
					workflow.GetLogger(ctx).Warn("Skipping domain hostnames with no node registry entry during pipeline reset",
						"hostnames", missing,
						"pipeline_script_name", pipelineScriptName,
						"pipeline_entrypoint_name", pipelineEntrypointName,
					)
				}
				if len(datacenterNodeIDs) == 0 {
					return nil, fmt.Errorf("domain hostnames have no node registry entry: %v", missing)
				}
				// Sort for replay determinism: the activity input payload must be
				// stable across replays, and the node registry does not guarantee
				// ordering.
				slices.Sort(datacenterNodeIDs)
				resetAt := workflow.Now(ctx)
				if _, err := m.resetPipelineDomainFn(ctx, pipeline.ResetPipelineDomainArgs{
					Scope:                   scope,
					DomainName:              domainRes.DomainName,
					RackName:                rackName,
					OverrideRacks:           domainRes.RackNames,
					DatacenterNodeIDs:       datacenterNodeIDs,
					DatacenterNodeHostnames: datacenterNodeHostnames,
					ResetAt:                 resetAt,
					CreatedBy:               createdBy,
				}).Get(ctx); err != nil {
					return nil, fmt.Errorf("failed to reset pipeline domain for domain of %q: %w", hostname, err)
				}
				// The domain reset deletes every projection it covers, so there is no
				// flipped/already-running split to report as there is for a test reset.
				outcomes := make(map[string]string, len(datacenterNodeIDs))
				for _, datacenterNodeID := range datacenterNodeIDs {
					outcomes[datacenterNodeID] = outcomeCleared
				}
				return newPipelineResetResult(pipelineResetResultArgs{
					DomainName:              domainRes.DomainName,
					DatacenterNodeIDs:       datacenterNodeIDs,
					DatacenterNodeHostnames: datacenterNodeHostnames,
					Outcomes:                outcomes,
					Skipped:                 missing,
					ResetAt:                 resetAt,
				}), nil
			},
		),
		"pipeline_reset_domain_test": scriptrt.MakeStarFn(
			"Resets a single screen test workflow for the domain containing hostname (optionally restricted to node_subset), scoped to the (pipeline_script_name, pipeline_entrypoint_name) pipeline. The reset is status-agnostic: any recorded test is resettable regardless of where the target nodes' projections sit, and the one refusal is a target with no recorded history for the test. Subsequent get_status calls for the same pipeline+test with apply_resets=True only consider events after this reset per node. When node_subset is omitted the reset auto-expands to the whole domain.",
			[]scriptrt.Param{
				{Name: "pipeline_script_name", Doc: "The name of the script containing the pipeline workflow recording the reset."},
				{Name: "pipeline_entrypoint_name", Doc: "The entrypoint name of the pipeline workflow recording the reset. Stored as-is."},
				{Name: "test_script_name", Doc: "The script name of the screen test to reset (e.g. the value passed to get_status)."},
				{Name: "test_workflow_name", Doc: "The workflow name of the screen test to reset (e.g. the value passed to get_status). Accepted with or without the screen_test_ prefix."},
				{Name: "phase", Doc: "The pipeline phase the test belongs to (e.g. MRST). Recorded on the reset marker and used to flip FAILED/CANCELED projections at this phase back to IN_PROGRESS."},
				{Name: "hostname", Doc: "Any hostname in the target domain. The topology provider expands this to the domain's membership, or the rack's when rack_name is set."},
				{Name: "node_subset", Doc: "Optional list of hostnames to restrict the reset to, within the domain, or the rack when rack_name is set. When set, every listed hostname must resolve in the node registry or the reset fails.", Optional: true, Default: []string{}},
				{Name: "rack_name", Doc: "Optional rack within the domain. When set, the reset covers that rack's nodes alone (node_subset then narrows within the rack) and the markers name the rack; a rack with no nodes in the domain is refused.", Optional: true, Default: ""},
				{Name: "suite_name", Doc: "Optional recorded phase name to scope the reset to, matched exactly after trimming against the phase name the test's history recorded. Touchless pipeline dispatch runs record the pipeline phase's name (e.g. SNST), so pass the phase name to reset those runs; other runs record the name of the screen test phase that ran them. When set, the reset applies only to history recorded under that phase name, get_status with apply_resets=True sees the cutoff only when called with phase_name set to the same value, and a target with no history under that phase name is refused. When empty, the reset applies to the test whatever phase name its history recorded.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Reset result with domain_name, reset_hostnames, skipped, and reset_at."},
			},
			func(ctx workflow.Context, pipelineScriptName, pipelineEntrypointName, testScriptName, testWorkflowName, phase, hostname string, nodeSubset []string, rackName, suiteName string) (*pipelineResetResult, error) {
				if m.nodeRegistryProvider == nil {
					return nil, fmt.Errorf("a node registry provider is required")
				}
				if pipelineScriptName == "" || pipelineEntrypointName == "" {
					return nil, fmt.Errorf("pipeline_script_name and pipeline_entrypoint_name are required")
				}
				if testScriptName == "" || testWorkflowName == "" {
					return nil, fmt.Errorf("test_script_name and test_workflow_name are required")
				}
				if phase == "" {
					return nil, fmt.Errorf("phase is required")
				}
				if !pipeline.PhaseType(phase).Valid() || pipeline.PhaseType(phase) == pipeline.PhaseNone {
					return nil, fmt.Errorf("phase %q is not a valid pipeline phase", phase)
				}
				if hostname == "" {
					return nil, fmt.Errorf("hostname is required")
				}
				createdBy := resolveResetCreatedBy(ctx)

				scope := pipeline.PipelineScope{ScriptName: pipelineScriptName, EntrypointName: pipelineEntrypointName}
				registered, err := m.resetScopeIsRegistered(ctx, scope)
				if err != nil {
					return nil, err
				}
				domainRes, err := m.getHostnamesInDomainFn(ctx, getHostnamesInDomainArgs{
					Hostname:          hostname,
					RequireDomainName: registered,
					RackName:          rackName,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to resolve domain for hostname %q: %w", hostname, err)
				}
				if domainRes == nil || len(domainRes.Hostnames) == 0 {
					return nil, fmt.Errorf("topology returned no hostnames for domain of %q", hostname)
				}

				// Determine the target hostname set: the whole domain, or the intersection with an
				// explicit node_subset. Explicit subset members must belong to the domain.
				targetHostnames := domainRes.Hostnames
				explicitSubset := len(nodeSubset) > 0
				if explicitSubset {
					domainSet := make(map[string]struct{}, len(domainRes.Hostnames))
					for _, h := range domainRes.Hostnames {
						domainSet[h] = struct{}{}
					}
					var notInDomain []string
					targetHostnames = make([]string, 0, len(nodeSubset))
					for _, h := range nodeSubset {
						if _, ok := domainSet[h]; !ok {
							notInDomain = append(notInDomain, h)
							continue
						}
						targetHostnames = append(targetHostnames, h)
					}
					if len(notInDomain) > 0 {
						slices.Sort(notInDomain)
						if rackName != "" {
							return nil, fmt.Errorf("node_subset hostnames not in rack %q of the domain of %q: %v", rackName, hostname, notInDomain)
						}
						return nil, fmt.Errorf("node_subset hostnames not in domain of %q: %v", hostname, notInDomain)
					}
				}

				datacenterNodeIDs, datacenterNodeHostnames, missing, err := m.resolveResetTargets(ctx, targetHostnames)
				if err != nil {
					return nil, fmt.Errorf("failed to resolve target hostnames via node registry: %w", err)
				}
				if len(missing) > 0 {
					// Explicit subset: a requested node that cannot be resolved is a hard failure.
					// Auto-expanded domain: skip and warn, matching pipeline_reset_domain.
					if explicitSubset {
						return nil, fmt.Errorf("node_subset hostnames have no node registry entry: %v", missing)
					}
					workflow.GetLogger(ctx).Warn("Skipping domain hostnames with no node registry entry during pipeline test reset",
						"hostnames", missing,
						"pipeline_script_name", pipelineScriptName,
						"pipeline_entrypoint_name", pipelineEntrypointName,
					)
				}
				if len(datacenterNodeIDs) == 0 {
					return nil, fmt.Errorf("target hostnames have no node registry entry: %v", missing)
				}
				slices.Sort(datacenterNodeIDs)

				resetAt := workflow.Now(ctx)
				resetRes, err := m.resetPipelineTestsFn(ctx, pipeline.ResetPipelineTestsArgs{
					Scope:                   scope,
					Phase:                   pipeline.PhaseType(phase),
					Tests:                   []pipeline.Validator{{ScriptName: testScriptName, WorkflowName: testWorkflowName, PhaseName: suiteName}},
					DomainName:              domainRes.DomainName,
					RackName:                rackName,
					DatacenterNodeIDs:       datacenterNodeIDs,
					DatacenterNodeHostnames: datacenterNodeHostnames,
					ResetAt:                 resetAt,
					CreatedBy:               createdBy,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to reset pipeline test for domain of %q: %w", hostname, err)
				}
				// every covered node was reset; only the projection change differs
				outcomes := make(map[string]string, len(datacenterNodeIDs))
				for _, datacenterNodeID := range datacenterNodeIDs {
					outcomes[datacenterNodeID] = outcomeAlreadyInProgress
				}
				if resetRes != nil {
					for _, datacenterNodeID := range resetRes.FlippedDatacenterNodeIDs {
						outcomes[datacenterNodeID] = outcomeFlipped
					}
				}
				return newPipelineResetResult(pipelineResetResultArgs{
					DomainName:              domainRes.DomainName,
					DatacenterNodeIDs:       datacenterNodeIDs,
					DatacenterNodeHostnames: datacenterNodeHostnames,
					Outcomes:                outcomes,
					Skipped:                 missing,
					ResetAt:                 resetAt,
				}), nil
			},
		),
		"get_or_create_pipeline_run": scriptrt.MakeStarFn(
			"Get or create a pipeline run entry in the database",
			[]scriptrt.Param{
				{Name: "pipeline_script_name", Doc: "The name of the script containing the pipeline workflow."},
				{Name: "pipeline_entrypoint_name", Doc: "The entrypoint name of the pipeline workflow."},
			},
			[]scriptrt.Return{
				{Name: "pipeline_run_id", Doc: "The pipeline run ID."},
			},
			func(ctx workflow.Context, pipelineScriptName, pipelineEntrypointName string) (int64, error) {
				return m.GetOrCreatePipelineRun(ctx, pipeline.PipelineScope{
					ScriptName:     pipelineScriptName,
					EntrypointName: pipelineEntrypointName,
				})
			},
		),
		"append_e2e_eligible_nodes_filter": scriptrt.MakeStarFn(
			"Append to the E2E touchless pipeline eligible-node filter.",
			[]scriptrt.Param{
				{Name: "node_id_filter", Doc: "Non-empty Slurm node-list filter to append, e.g. node[001-018]."},
				{Name: "reason", Doc: "Optional reason for the append.", Optional: true, Default: ""},
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod E2E.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Append result with previous/current filters, warnings, created_by, created_at, and reason."},
			},
			func(ctx workflow.Context, nodeIDFilter string, reason string, pipelineEntrypointName string) (*appendPipelineEligibleNodesFilterResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				res, err := m.appendPipelineEligibleNodesFilterFn(ctx, pipeline.AppendPipelineEligibleNodesFilterArgs{
					Scope:        scope,
					NodeIDFilter: nodeIDFilter,
					Reason:       reason,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to append e2e eligible nodes filter: %w", err)
				}
				return &appendPipelineEligibleNodesFilterResult{AppendPipelineEligibleNodesFilterResult: res}, nil
			},
		),
		"set_e2e_eligible_nodes_filter": scriptrt.MakeStarFn(
			"Set the E2E touchless pipeline eligible-node filter.",
			[]scriptrt.Param{
				{Name: "node_id_filter", Doc: `Slurm node-list filter to store exactly. Empty clears to no eligible nodes; "*" screens all observed nodes.`},
				{Name: "reason", Doc: "Optional reason for the set.", Optional: true, Default: ""},
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod E2E.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Set result with previous/current filters, warnings, created_by, created_at, and reason."},
			},
			func(ctx workflow.Context, nodeIDFilter string, reason string, pipelineEntrypointName string) (*setPipelineEligibleNodesFilterResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				res, err := m.setPipelineEligibleNodesFilterFn(ctx, pipeline.SetPipelineEligibleNodesFilterArgs{
					Scope:        scope,
					NodeIDFilter: nodeIDFilter,
					Reason:       reason,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to set e2e eligible nodes filter: %w", err)
				}
				return &setPipelineEligibleNodesFilterResult{SetPipelineEligibleNodesFilterResult: res}, nil
			},
		),
		"get_e2e_eligible_nodes_filter": scriptrt.MakeStarFn(
			"Read the active eligible-node filter for the E2E touchless pipeline.",
			[]scriptrt.Param{
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod E2E.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Persisted eligible-node filter with node_id_filter. Empty node_id_filter means no persisted row."},
			},
			func(ctx workflow.Context, pipelineEntrypointName string) (*pipelineEligibleNodesFilterResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				res, err := m.getPipelineEligibleNodesFilterFn(ctx, pipeline.GetPipelineEligibleNodesFilterArgs{
					Scope: scope,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get e2e eligible nodes filter: %w", err)
				}
				return &pipelineEligibleNodesFilterResult{GetPipelineEligibleNodesFilterResult: res}, nil
			},
		),
		"set_e2e_dynamic_threshold_tags": scriptrt.MakeStarFn(
			"Set the E2E touchless per-config dynamic-threshold hw/sw tags for this cluster (tenant-scoped, live; no redeploy). An empty value injects no tag for that dimension.",
			[]scriptrt.Param{
				{Name: "hw", Doc: `Bare hardware config value, e.g. "gb200"; "" injects no hw tag.`},
				{Name: "sw", Doc: `Bare software config value, e.g. "fw-580.126.20"; "" injects no sw tag.`},
				{Name: "reason", Doc: "Optional reason for the set.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Stored hw, sw, reason."},
			},
			func(ctx workflow.Context, hw string, sw string, reason string) (*e2eDynamicThresholdTagsResult, error) {
				res, err := m.setE2EDynamicThresholdTagsFn(ctx, setE2EDynamicThresholdTagsArgs{Hw: hw, Sw: sw, Reason: reason}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to set e2e dynamic threshold tags: %w", err)
				}
				return &e2eDynamicThresholdTagsResult{e2eDynamicThresholdTags: res}, nil
			},
		),
		"get_e2e_dynamic_threshold_tags": scriptrt.MakeStarFn(
			"Read the E2E touchless per-config dynamic-threshold hw/sw tags for this cluster (tenant-scoped). Empty hw/sw means unset.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "result", Doc: "Stored hw, sw, reason; empty hw/sw when unset."},
			},
			func(ctx workflow.Context) (*e2eDynamicThresholdTagsResult, error) {
				res, err := m.getE2EDynamicThresholdTagsFn(ctx, getE2EDynamicThresholdTagsArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get e2e dynamic threshold tags: %w", err)
				}
				return &e2eDynamicThresholdTagsResult{e2eDynamicThresholdTags: res}, nil
			},
		),
		"create_e2e_domain_threshold_override": scriptrt.MakeStarFn(
			"Create E2E touchless domain-threshold overrides.",
			[]scriptrt.Param{
				{Name: "domain_name", Doc: "Topology group name to override, e.g. gpu-rack-b086 -- the phase's grouping unit (domain for every phase registered today)."},
				{Name: "phases", Doc: "List of phases this threshold override applies to, e.g. [\"MNST\", \"MRST\"]."},
				{Name: "min_nodes", Doc: "Approved minimum viable node count for the listed phases."},
				{Name: "override_reason", Doc: "Optional audit note explaining why the reduced threshold is approved.", Optional: true, Default: ""},
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod e2e.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Created override rows."},
			},
			func(ctx workflow.Context, domainName string, phases []string, minNodes int, overrideReason string, pipelineEntrypointName string) (*createDomainThresholdOverrideResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				res, err := m.createPipelineDomainThresholdOverrideFn(ctx, pipeline.CreatePipelineDomainThresholdOverrideArgs{
					Scope:          scope,
					DomainName:     domainName,
					Phases:         e2eDomainThresholdOverridePhases(phases),
					MinNodes:       minNodes,
					OverrideReason: overrideReason,
					CreatedAt:      workflow.Now(ctx),
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to create e2e domain threshold override: %w", err)
				}
				return &createDomainThresholdOverrideResult{CreatePipelineDomainThresholdOverrideResult: res}, nil
			},
		),
		"get_active_e2e_domain_threshold_overrides": scriptrt.MakeStarFn(
			"Read active E2E touchless domain-threshold overrides.",
			[]scriptrt.Param{
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod E2E.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Currently active override rows."},
			},
			func(ctx workflow.Context, pipelineEntrypointName string) (*getActiveDomainThresholdOverridesResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				res, err := m.getActivePipelineDomainThresholdOverridesFn(ctx, pipeline.GetActivePipelineDomainThresholdOverridesArgs{
					Scope: scope,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get active e2e domain threshold overrides: %w", err)
				}
				return &getActiveDomainThresholdOverridesResult{GetActivePipelineDomainThresholdOverridesResult: res}, nil
			},
		),
		"mark_e2e_domain_threshold_overrides_used": scriptrt.MakeStarFn(
			"Mark E2E touchless domain-threshold overrides as used.",
			[]scriptrt.Param{
				{Name: "override_ids", Doc: "Override IDs whose domains fully passed the overridden phase."},
				{Name: "pipeline_entrypoint_name", Doc: `Pipeline entrypoint to target. Omit for prod E2E.`, Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Override rows marked used."},
			},
			func(ctx workflow.Context, overrideIDs []int, pipelineEntrypointName string) (*markDomainThresholdOverridesUsedResult, error) {
				scope, err := m.e2eTouchlessPipelineScope(ctx, pipelineEntrypointName)
				if err != nil {
					return nil, err
				}
				pipelineOverrideIDs := make([]int64, 0, len(overrideIDs))
				for _, overrideID := range overrideIDs {
					pipelineOverrideIDs = append(pipelineOverrideIDs, int64(overrideID))
				}
				res, err := m.markPipelineDomainThresholdOverridesUsedFn(ctx, pipeline.MarkPipelineDomainThresholdOverridesUsedArgs{
					Scope:       scope,
					OverrideIDs: pipelineOverrideIDs,
					UsedAt:      workflow.Now(ctx),
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to mark e2e domain threshold overrides used: %w", err)
				}
				return &markDomainThresholdOverridesUsedResult{MarkPipelineDomainThresholdOverridesUsedResult: res}, nil
			},
		),
		"list_pipelines": scriptrt.MakeStarFn(
			"List the tenant's registered pipelines by name, so a pipeline can be found without searching script files. "+
				"Example: [p.name for p in screentest.list_pipelines()]",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "pipelines", Doc: "Registered pipelines ordered by name, each with name, script_name and entrypoint_name."},
			},
			func(ctx workflow.Context) ([]*registeredPipeline, error) {
				res, err := m.listPipelinesFn(ctx, pipeline.ListPipelinesArgs{}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to list pipelines: %w", err)
				}
				pipelines := make([]*registeredPipeline, 0, len(res.Pipelines))
				for _, registration := range res.Pipelines {
					pipelines = append(pipelines, &registeredPipeline{registration: registration})
				}
				return pipelines, nil
			},
		),
		"get_pipeline": scriptrt.MakeStarFn(
			"Read one registered pipeline and its phases, so a pipeline's phases can be looked up without searching script files. "+
				"Example: [(p.name, p.scope_level) for p in screentest.get_pipeline(\"burn_in\").phases]",
			[]scriptrt.Param{
				{Name: "name", Doc: "Registered pipeline name, as screentest.list_pipelines() returns it. An unknown name is an error naming the registered pipelines."},
			},
			[]scriptrt.Return{
				{Name: "pipeline", Doc: "The pipeline's name, script_name and entrypoint_name, plus phases: each phase's name and scope_level in spec order."},
			},
			func(ctx workflow.Context, name string) (*registeredPipelineDetail, error) {
				res, err := m.getPipelineFn(ctx, pipeline.GetPipelineArgs{Name: name}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get pipeline: %w", err)
				}
				return &registeredPipelineDetail{GetPipelineResult: res}, nil
			},
		),
		// node screen test health data replication methods
		"mark_node_state": scriptrt.MakeStarFn(
			"Records a node health state change in screentest_node_health_history.",
			[]scriptrt.Param{
				{Name: "hostnames", Doc: "List of hostnames of nodes to mark."},
				{Name: "state", Doc: "The health state: 'passed', 'failed', or 'reset'. Use screentest.NODE_HEALTH_PASSED etc."},
				{Name: "reason", Doc: "Optional reason for the state change", Optional: true, Default: ""},
				{Name: "wait_for_noderegistry_update", Doc: "If true, wait for the node registry to be updated before looking up nodes.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "List of dicts, each with datacenter_node_id and history_id"},
			},
			func(t *starlark.Thread, hostnames []string, healthStr, reason string, waitForNodeRegistryUpdate bool) ([]map[string]any, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("mark_node_state must be called from within a Temporal workflow")
				}
				if len(hostnames) == 0 {
					return []map[string]any{}, nil
				}

				health := results.NodeHealth(healthStr)
				if !health.IsValid() {
					return nil, fmt.Errorf("invalid node health %q: must be %q, %q, or %q",
						health, results.NodeHealthPassed, results.NodeHealthFailed, results.NodeHealthReset)
				}

				if waitForNodeRegistryUpdate {
					if waitErr := m.nodeRegistryProvider.WaitForNodeRegistryUpdate(ctx); waitErr != nil {
						return nil, fmt.Errorf("wait for node registry update: %w", waitErr)
					}
				}

				args := MarkNodeStateArgs{
					Hostnames: hostnames,
					Health:    health,
				}
				if reason != "" {
					args.Reason = &reason
				}

				res, err := m.markNodeStateFn(ctx, args).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("mark_node_state failed: %w", err)
				}
				out := make([]map[string]any, len(res.Results))
				for i, e := range res.Results {
					out[i] = map[string]any{
						"datacenter_node_id": e.DatacenterNodeID,
						"history_id":         e.HistoryID,
					}
				}
				return out, nil
			},
		),
		"get_screen_test_process_status": scriptrt.MakeStarFn(
			"Get the screen test process status for the given hostnames",
			[]scriptrt.Param{
				{Name: "hostnames", Doc: "The hostnames to get the process status for"},
				{Name: "wait_for_noderegistry_update", Doc: "If true, wait for the node registry to be updated before looking up nodes.", Optional: true, Default: true},
			},
			[]scriptrt.Return{
				{Name: "statuses", Doc: "A list of screentest.GetScreenTestProcessStatusEntry objects"},
			},
			func(t *starlark.Thread, hostnames []string, waitForNodeRegistryUpdate bool) ([]*GetScreenTestProcessStatusEntry, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}
				if waitForNodeRegistryUpdate {
					if waitErr := m.nodeRegistryProvider.WaitForNodeRegistryUpdate(ctx); waitErr != nil {
						return nil, fmt.Errorf("wait for node registry update: %w", waitErr)
					}
				}

				result, err := m.getScreenTestProcessStatusFn(ctx, GetScreenTestProcessStatusArgs{
					Hostnames: hostnames,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get screen test process status: %w", err)
				}

				return result.Results, nil
			},
		),
		"get_failure_details": scriptrt.MakeStarFn(
			"Get diagnostic details for a single screentest failure by id. Consumed by the per-failure classification flow for per-row context.",
			[]scriptrt.Param{
				{Name: "failure_id", Doc: "The screentest_test_failures.id to look up."},
			},
			[]scriptrt.Return{
				{Name: "details", Doc: "Dict with error_message, test_name, test_step, hostname, summary_id, created_at. is_err()/unwrap() pattern."},
			},
			func(ctx workflow.Context, failureID int64) (map[string]any, error) {
				res, err := m.getFailureDetailsFn(ctx, getFailureDetailsArgs{FailureID: failureID}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"failure_id":    res.FailureID,
					"error_message": res.ErrorMessage,
					"test_name":     res.TestName,
					"test_step":     ptrToString(res.TestStep),
					"hostname":      res.Hostname,
					"summary_id":    res.SummaryID,
					"created_at":    res.CreatedAt,
				}, nil
			},
		),
		"get_similar_past_failures": scriptrt.MakeStarFn(
			"Get operator-corrected classifications for the same test_name in the last 90 days, ordered by corrected_at DESC. Consumed by the per-failure classification flow for few-shot examples.",
			[]scriptrt.Param{
				{Name: "test_name", Doc: "The test_name to search for prior corrections."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict with 'failures' list. Each item: failure_id, error_message_excerpt, operator_category, corrected_at."},
			},
			func(ctx workflow.Context, testName string) (map[string]any, error) {
				res, err := m.getSimilarPastFailuresFn(ctx, getSimilarPastFailuresArgs{TestName: testName}).Get(ctx)
				if err != nil {
					return nil, err
				}
				items := make([]map[string]any, 0, len(res.Failures))
				for _, f := range res.Failures {
					items = append(items, map[string]any{
						"failure_id":            f.FailureID,
						"error_message_excerpt": f.ErrorMessageExcerpt,
						"operator_category":     f.OperatorCategory,
						"corrected_at":          f.CorrectedAt,
					})
				}
				return map[string]any{"failures": items}, nil
			},
		),
		"get_node_failure_history": scriptrt.MakeStarFn(
			"Get the node's breakfix counts + recent screentest failures within a caller-supplied lookback window. Consumed by the per-failure classification flow for node-level priors.",
			[]scriptrt.Param{
				{Name: "hostname", Doc: "The node hostname to look up. Caveat: hostnames can be reused across hardware."},
				{Name: "lookback_days", Doc: "Window size in days. Must be > 0. Activity rejects non-positive values."},
			},
			[]scriptrt.Return{
				{Name: "history", Doc: "Dict with breakfix_count, last_breakfix_at (empty string when no breakfix events), recent_failures (list)."},
			},
			func(ctx workflow.Context, hostname string, lookbackDays int64) (map[string]any, error) {
				res, err := m.getNodeFailureHistoryFn(ctx, getNodeFailureHistoryArgs{Hostname: hostname, LookbackDays: int(lookbackDays)}).Get(ctx)
				if err != nil {
					return nil, err
				}
				items := make([]map[string]any, 0, len(res.RecentFailures))
				for _, f := range res.RecentFailures {
					items = append(items, map[string]any{
						"failure_id":            f.FailureID,
						"test_name":             f.TestName,
						"error_message_excerpt": f.ErrorMessageExcerpt,
						"created_at":            f.CreatedAt,
						"classification_state":  f.ClassificationState,
					})
				}
				return map[string]any{
					"breakfix_count":   res.BreakfixCount,
					"last_breakfix_at": ptrToTime(res.LastBreakfixAt),
					"recent_failures":  items,
				}, nil
			},
		),
		"get_classified_failures": scriptrt.MakeStarFn(
			"Get every classified failure on the summary — regex_matched / agent_classified / agent_errored / agent_capped / unclassifiable. Excludes regex_unmatched (pending-with-row), agent_running (in-flight), and budget_exhausted (skipped, no category). Consumed by the run-level analysis flow for run-wide context.",
			[]scriptrt.Param{
				{Name: "summary_id", Doc: "The screentest_run_summaries.id to read."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict with 'failures' list. Each item: failure_id, hostname, test_name, error_message_excerpt, category (the label the run-level rules act on: the operator's when someone has corrected this failure, the classifier's otherwise, upper-cased so the two compare), classification_category (the classifier's own category in canonical upper-case, or empty), operator_category (the operator's own category when someone has already corrected this failure, else empty, upper-case), evidence_basis (how that category was reached: 'error_pattern', 'test_name_only', 'agent', or 'operator'), classifier_source (string or empty), confidence (float or empty string when NULL), classification_state."},
			},
			func(ctx workflow.Context, summaryID int64) (map[string]any, error) {
				res, err := m.getClassifiedFailuresFn(ctx, getClassifiedFailuresArgs{SummaryID: summaryID}).Get(ctx)
				if err != nil {
					return nil, err
				}
				items := make([]map[string]any, 0, len(res.Failures))
				for _, f := range res.Failures {
					items = append(items, f.toStarItem())
				}
				return map[string]any{"failures": items}, nil
			},
		),
		"get_topology_context": scriptrt.MakeStarFn(
			"Get the domain-level grouping of failed hostnames for the summary's run. Topology is a soft hint — when the tenant has no rack_naming_pattern configured, returns empty domains rather than erroring. Consumed by the run-level analysis flow for cluster-failure-pattern PROMPT enrichment.",
			[]scriptrt.Param{
				{Name: "summary_id", Doc: "The screentest_run_summaries.id to read."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict with 'domains' list (each item: domain_id, failed_hostnames list ASC, total_hostnames count) sorted DESC by len(failed_hostnames), ties ASC by domain_id; plus 'multi_domain' bool (true when more than one domain has failures)."},
			},
			func(ctx workflow.Context, summaryID int64) (map[string]any, error) {
				res, err := m.getTopologyContextFn(ctx, getTopologyContextArgs{SummaryID: summaryID}).Get(ctx)
				if err != nil {
					return nil, err
				}
				domains := make([]map[string]any, 0, len(res.Domains))
				for _, r := range res.Domains {
					domains = append(domains, map[string]any{
						"domain_id":        r.DomainID,
						"failed_hostnames": r.FailedHostnames,
						"total_hostnames":  r.TotalHostnames,
					})
				}
				return map[string]any{
					"domains":      domains,
					"multi_domain": res.MultiDomain,
				}, nil
			},
		),
		"get_node_failure_history_by_summary": scriptrt.MakeStarFn(
			"Get the per-host breakfix + recent-failure history bundle fanned across every hostname participating in the summary's run. Summary-scoped, with a 30-day lookback; callers needing another window use the per-hostname get_node_failure_history, which also returns every failure in the window rather than the newest few per host. Caveat: hostnames can be reused across hardware, so a bundle can mix two machines that held the same name.",
			[]scriptrt.Param{
				{Name: "summary_id", Doc: "The screentest_run_summaries.id to read."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Dict with 'nodes' list. Each item: hostname, breakfix_count, last_breakfix_at (empty string when no events), recent_failures (the newest few for that host, as {failure_id, test_name, error_message_excerpt, created_at, classification_state}), recent_failure_count (how many the window holds, which is larger than recent_failures where the host was clipped)."},
			},
			func(ctx workflow.Context, summaryID int64) (map[string]any, error) {
				res, err := m.getNodeFailureHistoryBySummaryFn(ctx, getNodeFailureHistoryBySummaryArgs{SummaryID: summaryID}).Get(ctx)
				if err != nil {
					return nil, err
				}
				nodes := make([]map[string]any, 0, len(res.Nodes))
				for _, n := range res.Nodes {
					recent := make([]map[string]any, 0, len(n.RecentFailures))
					for _, f := range n.RecentFailures {
						recent = append(recent, map[string]any{
							"failure_id":            f.FailureID,
							"test_name":             f.TestName,
							"error_message_excerpt": f.ErrorMessageExcerpt,
							"created_at":            f.CreatedAt,
							"classification_state":  f.ClassificationState,
						})
					}
					nodes = append(nodes, map[string]any{
						"hostname":             n.Hostname,
						"breakfix_count":       n.BreakfixCount,
						"last_breakfix_at":     ptrToTime(n.LastBreakfixAt),
						"recent_failures":      recent,
						"recent_failure_count": n.RecentFailureCount,
					})
				}
				return map[string]any{"nodes": nodes}, nil
			},
		),
		"mark_node_processed": scriptrt.MakeStarFn(
			"Mark the given nodes as processed. If a node is already processed, no action will be taken. If there was a conflict detected on a node, no action will be taken.",
			[]scriptrt.Param{
				{Name: "statuses", Doc: "List of status entries"},
				{Name: "wait_for_noderegistry_update", Doc: "If true, wait for the node registry to be updated before marking nodes processed.", Optional: true, Default: true},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, statuses []*GetScreenTestProcessStatusEntry, waitForNodeRegistryUpdate bool) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("mark_node_processed must be called from within a temporal workflow")
				}

				entries := make([]MarkNodeProcessedEntry, 0, len(statuses))
				for _, e := range statuses {
					if e == nil || e.DatacenterNodeID == "" {
						continue
					}
					if e.OccurredAt == nil {
						return fmt.Errorf("occurred_at is required for validation for datacenter_node_id %q", e.DatacenterNodeID)
					}
					entries = append(entries, MarkNodeProcessedEntry{
						DatacenterNodeID: e.DatacenterNodeID,
						Hostname:         e.Hostname,
						OccurredAt:       *e.OccurredAt,
					})
				}

				if len(entries) == 0 {
					return nil
				}

				// Filter out entries we should not act on: hostname no longer maps to the same datacenter_node_id.
				// Already-processed nodes are skipped by the activity (UPDATE only where processed_at IS NULL).
				entriesToProcess := entries
				seen := make(map[string]struct{})
				hostnames := make([]string, 0)
				for _, e := range entries {
					if e.Hostname != "" {
						if _, ok := seen[e.Hostname]; !ok {
							seen[e.Hostname] = struct{}{}
							hostnames = append(hostnames, e.Hostname)
						}
					}
				}
				if len(hostnames) > 0 {
					if waitForNodeRegistryUpdate {
						if waitErr := m.nodeRegistryProvider.WaitForNodeRegistryUpdate(ctx); waitErr != nil {
							return fmt.Errorf("wait for node registry update: %w", waitErr)
						}
					}
					listResult, listErr := m.nodeRegistryProvider.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
						ExactHostnamesFilter: hostnames,
						Page:                 1,
						PageSize:             len(hostnames),
						SyncStatus:           noderegistry.SyncStatusCurrent,
					})
					if listErr != nil {
						return fmt.Errorf("failed to resolve hostnames for validation: %w", listErr)
					}
					hostnameToID := make(map[string]string, len(listResult.Nodes))
					for _, node := range listResult.Nodes {
						if node != nil && node.Hostname != "" && node.DatacenterNodeID != "" {
							hostnameToID[node.Hostname] = node.DatacenterNodeID
						}
					}
					// Keep only entries we should act on: no hostname, or hostname still maps to the same datacenter_node_id.
					filtered := make([]MarkNodeProcessedEntry, 0, len(entries))
					for _, e := range entries {
						if e.Hostname == "" {
							filtered = append(filtered, e)
							continue
						}
						currentID, ok := hostnameToID[e.Hostname]
						if !ok || currentID != e.DatacenterNodeID {
							// Skip: not found or datacenter_node_id changed (e.g. node replaced).
							continue
						}
						filtered = append(filtered, e)
					}
					entriesToProcess = filtered
				}

				if len(entriesToProcess) == 0 {
					return nil
				}

				_, err := m.markNodeProcessedFn(ctx, MarkNodeProcessedArgs{
					Entries: entriesToProcess,
				}).Get(ctx)
				if err != nil {
					return fmt.Errorf("mark_node_processed failed: %w", err)
				}
				return nil
			},
		),
		// Constructor functions for the struct types
		"node_selection_config": scriptrt.MakeStarFn(
			"Create a NodeSelectionConfig for selecting nodes to test",
			[]scriptrt.Param{
				{Name: "slurm_reservation", Doc: "SLURM reservation filter", Optional: true, Default: ""},
				{Name: "node_states", Doc: "Filter by node states (e.g., idle, allocated)", Optional: true, Default: []string{}},
				{Name: "explicit_nodes", Doc: "Explicit list of node names", Optional: true, Default: []string{}},
				{Name: "hostname_regex", Doc: "Regex to match hostnames", Optional: true, Default: ""},
				{Name: "regex_group_index", Doc: "Which capture group contains the grouping key (1-based)", Optional: true, Default: 0},
				{Name: "target_groups", Doc: "Which groups to include (e.g., rack IDs)", Optional: true, Default: []string{}},
				{Name: "categories", Doc: "NodeRegistry categories to select nodes from (OR logic). Requires category_selection_enabled in the screentest module config.", Optional: true, Default: []string{}},
				{Name: "data_hall", Doc: "Select every node currently claimed into this data hall's break-fix VPC. Only Ready instances with the screening claim label and a current node registry row are selected (hostnames come from the registry); others are skipped with a logged reason. Requires the nico module.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "config", Doc: "The NodeSelectionConfig instance"},
			},
			// A workflow.Context first parameter would make the binder reject
			// calls outside a live workflow (REPL, top-level script load);
			// this constructor does no I/O, so it keeps the thread form.
			func(_ *starlark.Thread, slurmReservation string, nodeStates []string, explicitNodes []string, hostnameRegex string, regexGroupIndex int, targetGroups []string, categories []string, dataHall string) (*NodeSelectionConfig, error) {
				cfg := &NodeSelectionConfig{
					SlurmReservation: slurmReservation,
					NodeStates:       nodeStates,
					ExplicitNodes:    explicitNodes,
					HostnameRegex:    hostnameRegex,
					RegexGroupIndex:  regexGroupIndex,
					TargetGroups:     targetGroups,
					Categories:       categories,
					DataHall:         dataHall,
				}
				// Only the self-contained rules run here: this executes inside
				// workflow code, and the deployment-dependent checks read nico
				// module config, which can change between a run and its replay.
				// The fetch-candidate-nodes activity enforces the full set.
				if err := cfg.Validate(); err != nil {
					return nil, err
				}
				return cfg, nil
			},
		),
		"sieve_config": scriptrt.MakeStarFn(
			"Create a SieveConfig for sieve-based node filtering",
			[]scriptrt.Param{
				{Name: "sieve_enabled", Doc: "Whether sieve filtering is enabled", Optional: true, Default: false},
				{Name: "minimum_group_size", Doc: "Minimum nodes per test group", Optional: true, Default: 1},
				{Name: "max_node_attempts", Doc: "Maximum times a node can fail before being permanently excluded", Optional: true, Default: 8},
			},
			[]scriptrt.Return{
				{Name: "config", Doc: "The SieveConfig instance"},
			},
			func(t *starlark.Thread, sieveEnabled bool, minimumGroupSize int, maxNodeAttempts int) (*SieveConfig, error) {
				return &SieveConfig{
					SieveEnabled:     sieveEnabled,
					MinimumGroupSize: minimumGroupSize,
					MaxNodeAttempts:  maxNodeAttempts,
				}, nil
			},
		),
		"fixed_phase_config": scriptrt.MakeStarFn(
			"Create a FixedPhaseConfig for a fixed phase in screen testing",
			[]scriptrt.Param{
				{Name: "name", Doc: "The name of the phase", Optional: true, Default: "Default Name"},
				{Name: "phase_type", Doc: "The type of the phase", Optional: true, Default: "single"},
				{Name: "phase_settings", Doc: "The settings of the phase", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{
				{Name: "config", Doc: "The FixedPhaseConfig instance"},
			},
			func(t *starlark.Thread, name string, phaseType string, phaseSettings map[string]any) (*FixedPhaseConfig, error) {
				return &FixedPhaseConfig{
					PhaseName:     name,
					PhaseType:     phaseType,
					PhaseSettings: phaseSettings,
				}, nil
			},
		),
		// Functions for updating existing orchestrations/phases
		"create_orchestration_event": scriptrt.MakeStarFn(
			"Creates a new screentest orchestration and returns its ID",
			[]scriptrt.Param{
				{Name: "test_kind", Doc: "The test kind (e.g., 'single_node', 'multi_node', 'multi_domain')"},
				{Name: "tags", Doc: "Additional tags to record with the event", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "orchestration_id", Doc: "The generated orchestration ID"},
			},
			func(ctx workflow.Context, testKind string, tags map[string]string) (int64, error) {
				return m.scriptFuncs.CreateOrchestrationEvent(ctx, testKind, tags)
			},
		),
		"create_phase_event": scriptrt.MakeStarFn(
			"Creates a new phase within an orchestration and returns its phase number",
			[]scriptrt.Param{
				{Name: "orchestration_id", Doc: "The orchestration ID"},
				{Name: "phase_number", Doc: "The phase number (must be positive)"}, // Changed from phase_index
				{Name: "test_kind", Doc: "The test kind (e.g., 'single_node', 'multi_node', 'multi_domain')"},
				{Name: "tags", Doc: "Additional tags to record with the event", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{
				{Name: "phase_number", Doc: "The phase number that was recorded"},
			},
			func(ctx workflow.Context, orchestrationID int64, phaseNumber int, testKind string, tags map[string]string) (int, error) {
				return m.scriptFuncs.CreatePhaseEvent(ctx, orchestrationID, phaseNumber, testKind, tags)
			},
		),
		"record_orchestration_event": scriptrt.MakeStarFn(
			"Records a screentest orchestration-level event",
			[]scriptrt.Param{
				{Name: "orchestration_id", Doc: "The orchestration ID"},
				{Name: "test_kind", Doc: "The test kind (e.g., 'single_node', 'multi_node', 'multi_domain')"},
				{Name: "event_type", Doc: "The event type (RUNNING, PASSED, FAILED, UNKNOWN, SKIPPED)"},
				{Name: "tags", Doc: "Additional tags to record with the event", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, orchestrationID int64, testKind string, eventType string, tags map[string]string) error {
				return m.scriptFuncs.RecordOrchestrationEvent(ctx, orchestrationID, testKind, eventType, tags)
			},
		),
		"record_phase_event": scriptrt.MakeStarFn(
			"Records a screentest phase-level event",
			[]scriptrt.Param{
				{Name: "orchestration_id", Doc: "The orchestration ID"},
				{Name: "phase_number", Doc: "The phase number"},
				{Name: "phase_name", Doc: "The phase name"},
				{Name: "test_kind", Doc: "The test kind (e.g., 'single_node', 'multi_node', 'multi_domain')"},
				{Name: "event_type", Doc: "The event type (RUNNING, PASSED, FAILED, UNKNOWN, SKIPPED)"},
				{Name: "tags", Doc: "Additional tags to record with the event", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, orchestrationID int64, phaseNumber int, phaseName string, testKind string, eventType string, tags map[string]string) error {
				return m.scriptFuncs.RecordPhaseEvent(ctx, orchestrationID, phaseNumber, phaseName, testKind, eventType, tags)
			},
		),
		"record_group_event": scriptrt.MakeStarFn(
			"Records a screentest group-level event",
			[]scriptrt.Param{
				{Name: "orchestration_id", Doc: "The orchestration ID"},
				{Name: "phase_number", Doc: "The phase number"},
				{Name: "phase_name", Doc: "The phase name"},
				{Name: "group_id", Doc: "The group ID"},
				{Name: "test_kind", Doc: "The test kind (e.g., 'single_node', 'multi_node', 'multi_domain')"},
				{Name: "event_type", Doc: "The event type (RUNNING, PASSED, FAILED, UNKNOWN, SKIPPED)"},
				{Name: "hostname", Doc: "The hostname (optional for group-level events)", Optional: true, Default: ""},
				{Name: "tags", Doc: "Additional tags to record with the event", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, orchestrationID int64, phaseNumber int, phaseName string, groupID string, testKind string, eventType string, hostname string, tags map[string]string) error {
				return m.scriptFuncs.RecordGroupEvent(ctx, orchestrationID, phaseNumber, phaseName, groupID, testKind, eventType, hostname, tags)
			},
		),
		// screen test results parsing and storage methods
		"parse_results": scriptrt.MakeStarFn(
			"Parse and store screentest results from a screen test results json file. "+
				"Test type is automatically inferred from the data. "+
				"The run_id is automatically extracted from the workflow context. "+
				"Failures (parse errors, override conflicts, invalid input) will fail the workflow with a non-retryable error. "+
				"Transient failures (database errors, file I/O) will be automatically retried by Temporal.",
			[]scriptrt.Param{
				{Name: "result_file", Doc: "The file reference from validation.aggregate_results_to_file().results_file"},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Parse result with summary_id, is_overall_passed, failed_hostnames, failed_tests, and test counts"},
			},
			func(t *starlark.Thread, resultFile *scriptrt.File) (*results.ParseAndStoreResultsResult, error) {
				// Extract workflow context from thread
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}

				// Extract run_id from workflow info
				workflowInfo := workflow.GetInfo(ctx)
				runID := workflowInfo.WorkflowExecution.RunID

				return m.resultsModule.ParseAndStoreResults(ctx, results.ParseAndStoreResultsArgs{
					ResultFile: resultFile,
					RunID:      runID,
				})
			},
		),
		"reparse_results": scriptrt.MakeStarFn(
			"Reparses the screentest results file if screentest.parse_result() was called in the original run. "+
				"This function will update the database with the reparsed results on success. "+
				"If any parsing errors occur during reparsing, existing results will not be modified.",
			[]scriptrt.Param{
				{Name: "run_id", Doc: "The run ID of the screen test that was originally parsed."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "Parse result with summary_id, is_overall_passed, failed_hostnames, failed_tests, and test counts"},
			},
			func(t *starlark.Thread, runID string) (*results.ParseAndStoreResultsResult, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}
				logger := workflow.GetLogger(ctx)

				if m.objectstoreModule == nil {
					return nil, fmt.Errorf("objectstore module is not loaded, cannot get results file for run ID %q", runID)
				}

				if runID == "" {
					return nil, fmt.Errorf("run_id is required")
				}

				// Get the result path from screentest_run_summaries table
				result, err := m.getScreentestRunSummaryFn(ctx, GetScreentestRunSummaryArgs{
					RunID: runID,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to get parsed summary by run ID: %w", err)
				}
				if result.Summary == nil || result.Summary.ResultPath == "" {
					return nil, fmt.Errorf("result path is empty for run ID %q", runID)
				}

				resultPath := result.Summary.ResultPath
				if !strings.HasPrefix(resultPath, "s3://") {
					logger.Warn("result path is not a full S3 path, using maestro bucket", "run_id", runID, "result_path", resultPath)
					resultPath = "s3://maestro/" + resultPath
				}

				// Get the result file from the object store
				resultFile, err := m.objectstoreModule.GetFile(ctx, resultPath)
				if err != nil {
					return nil, fmt.Errorf("failed to get result file: %w", err)
				}
				if resultFile == nil || resultFile.File == nil {
					return nil, fmt.Errorf("result file is nil for run ID %q", runID)
				}

				// Parse and store the results
				return m.resultsModule.ParseAndStoreResults(ctx, results.ParseAndStoreResultsArgs{
					ResultFile: resultFile.File,
					RunID:      runID,
				})
			},
		),
		// Functions for querying/managing node locks
		"get_node_lock_status": scriptrt.MakeStarFn(
			"Gets the lock status for a list of nodes",
			[]scriptrt.Param{
				{Name: "nodes", Doc: "The hostnames of the nodes to fetch lock status for"},
			},
			[]scriptrt.Return{
				{Name: "node_lock_statuses", Doc: "A map of node hostnames to screentest.ScreenTestNodeLockStatus objects"},
			},
			func(t *starlark.Thread, nodes []string) (map[string]*ScreenTestNodeLockStatus, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("unable to get temporal workflow context")
				}

				return m.getNodeLockStatus(ctx, nodes)
			},
		),
		// Add event type constants for convenience
		"EVENT_RUNNING":  scriptrt.MakeStarValue("Running event type", string(history.EventTypeRunning)),
		"EVENT_PASSED":   scriptrt.MakeStarValue("Passed event type", string(history.EventTypePassed)),
		"EVENT_FAILED":   scriptrt.MakeStarValue("Failed event type", string(history.EventTypeFailed)),
		"EVENT_UNKNOWN":  scriptrt.MakeStarValue("Unknown event type", string(history.EventTypeUnknown)),
		"EVENT_SKIPPED":  scriptrt.MakeStarValue("Skipped event type", string(history.EventTypeSkipped)),
		"EVENT_CANCELED": scriptrt.MakeStarValue("Canceled event type", string(history.EventTypeCanceled)),
		// Node health constants for mark_node_state
		"NODE_HEALTH_PASSED": scriptrt.MakeStarValue("Node passed health status", string(results.NodeHealthPassed)),
		"NODE_HEALTH_FAILED": scriptrt.MakeStarValue("Node failed health status", string(results.NodeHealthFailed)),
		"NODE_HEALTH_RESET":  scriptrt.MakeStarValue("Node reset health status", string(results.NodeHealthReset)),
	}

	m.addClaimBindings(dict)
	return dict
}

func (m *Module) StarTypes() []scriptrt.StarType {
	types := []scriptrt.StarType{
		scriptrt.MakeStarType("A node group to be validated", &NodeGroup{}),
		scriptrt.MakeStarType("A claimed node screening may use", &ClaimedNode{}),
		scriptrt.MakeStarType("Result of screentest.list_claimed_nodes()", &ListClaimedNodesResult{}),
		scriptrt.MakeStarType("One machine's outcome in screentest.claim_nodes()", &ClaimNodeOutcome{}),
		scriptrt.MakeStarType("Result of screentest.claim_nodes()", &ClaimNodesResult{}),
		scriptrt.MakeStarType("A keyword argument definition", &LaunchArgDefinition{}),
		scriptrt.MakeStarType("Configuration for selecting nodes to test", &NodeSelectionConfig{}),
		scriptrt.MakeStarType("Configuration for a fixed phase in screen testing", &FixedPhaseConfig{}),
		scriptrt.MakeStarType("Configuration for sieve-based node filtering", &SieveConfig{}),
		scriptrt.MakeStarType("The latest screen test status for a node", &ScreenTestStatus{}),
		scriptrt.MakeStarType("Screen test failure messages for a run", &GetFailureMessageResult{}),
		scriptrt.MakeStarType("A screen test failure message", &ScreenTestFailureMessage{}),
		scriptrt.MakeStarType("A screen test validator", &Validator{}),
		scriptrt.MakeStarType("Result of parsing and storing screentest results", &results.ParseAndStoreResultsResult{}),
		scriptrt.MakeStarType("Screen test process status for a node", &GetScreenTestProcessStatusEntry{}),
		scriptrt.MakeStarType("The lock status of a node for screen testing purposes", &ScreenTestNodeLockStatus{}),
		scriptrt.MakeStarType("Typed transition args for apply_node_transition", &nodeTransitionArgs{}),
		scriptrt.MakeStarType("Typed node_state args for apply_node_transition", &nodeStateArgs{}),
		scriptrt.MakeStarType("Typed pipeline notification args for send_pipeline_notifications", &pipelineNotificationArgs{}),
		scriptrt.MakeStarType("Pipeline eligible-node filter append result", &appendPipelineEligibleNodesFilterResult{}),
		scriptrt.MakeStarType("Pipeline eligible-node filter set result", &setPipelineEligibleNodesFilterResult{}),
		scriptrt.MakeStarType("Pipeline eligible-node filter read result", &pipelineEligibleNodesFilterResult{}),
		scriptrt.MakeStarType("E2E dynamic-threshold hw/sw config tags", &e2eDynamicThresholdTagsResult{}),
		scriptrt.MakeStarType("Pipeline domain-threshold override row", &domainThresholdOverrideResult{}),
		scriptrt.MakeStarType("Pipeline domain-threshold override create result", &createDomainThresholdOverrideResult{}),
		scriptrt.MakeStarType("Pipeline domain-threshold override active-read result", &getActiveDomainThresholdOverridesResult{}),
		scriptrt.MakeStarType("Pipeline domain-threshold override mark-used result", &markDomainThresholdOverridesUsedResult{}),
		scriptrt.MakeStarType("Pipeline reset result", &pipelineResetResult{}),
		scriptrt.MakeStarType("A registered pipeline", &registeredPipeline{}),
		scriptrt.MakeStarType("A registered pipeline with its phases", &registeredPipelineDetail{}),
		scriptrt.MakeStarType("A registered pipeline's phase", &registeredPipelinePhase{}),
	}
	return types
}

// screenTest registers a screen test workflow
func (m *Module) screenTest(s *scriptrt.Session, t *starlark.Thread, validationWorkflow, onNodePass, onNodeFail *workflows.Workflow, presetConfigJson string, launchArgsConfig []map[string]interface{}, canLaunchFn *starlark.Function, nodeLockMode, contract, expectedFramework string) error {
	if _, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
		return fmt.Errorf("cannot register ScreenTest workflow from within a temporal workflow")
	}

	if validationWorkflow == nil {
		return fmt.Errorf("validation_workflow is required")
	}

	// Create a unique name for this ScreenTest configuration
	entrypointName := createEntrypointName(validationWorkflow.Name)

	opts := make(map[string]any)
	if presetConfigJson != "" {
		presetConfig, err := parsePresetConfig(presetConfigJson)
		if err != nil {
			return fmt.Errorf("error parsing preset JSON: %w", err)
		}
		opts[ScreenTestPresetOptionsKey] = presetConfig
	}
	if len(launchArgsConfig) > 0 {
		launchArgsConfig, err := parseLaunchArgsConfig(launchArgsConfig)
		if err != nil {
			return fmt.Errorf("error parsing launch args JSON: %w", err)
		}
		opts[ScreenTestLaunchArgsOptionsKey] = launchArgsConfig
	}

	if canLaunchFn != nil {
		opts[ScreenTestCanLaunchOptionsKey] = canLaunchFn
	}

	if err := NodeLockMode(nodeLockMode).validate(); err != nil {
		return err
	}
	if nodeLockMode != "" {
		opts[ScreenTestNodeLockModeOptionsKey] = NodeLockMode(nodeLockMode)
	}
	if err := ValidatorContract(contract).validate(NodeLockMode(nodeLockMode)); err != nil {
		return err
	}
	if contract != "" {
		opts[ScreenTestContractOptionsKey] = ValidatorContract(contract)
	}
	if expectedFramework != "" {
		if ValidatorContract(contract) != ContractDispatch {
			return fmt.Errorf("framework_name requires the dispatch contract")
		}
		if strings.TrimSpace(expectedFramework) != expectedFramework {
			return fmt.Errorf("framework_name must have no surrounding whitespace")
		}
		opts[screenTestFrameworkNameOptionsKey] = expectedFramework
	}

	// Register the entrypoint with the workflow specs stored in options
	// We use the validation workflow's spec as the "main" workflow for the entrypoint
	return core.RegisterEntrypoint(
		s,
		validationWorkflow.Spec,
		entrypointName,
		ScreenTestEntrypoint,
		nil, // No default args
		opts,
	)
}

// getScreenTest fetches the validator for the given script and workflow
func (m *Module) getScreenTest(t *starlark.Thread, scriptName, workflowName string) (*Validator, error) {
	ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
	if !ok {
		return nil, fmt.Errorf("unable to get temporal workflow context")
	}
	return m.ResolveScreenTest(ctx, scriptName, workflowName)
}

// ResolveScreenTest is getScreenTest's workflow-context core. A caller
// launching one test many times resolves it once and reuses the validator
func (m *Module) ResolveScreenTest(ctx workflow.Context, scriptName, workflowName string) (*Validator, error) {
	entrypointName := createEntrypointName(workflowName)
	// older executions replay the entrypoint lookup their histories recorded,
	// which carries the whole script and its load() closure
	if workflow.GetVersion(ctx, resolveScreenTestOptionsChangeID, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		entrypoint, err := m.getValidationEntrypoint(ctx, entrypointName, scriptName, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch the specified script %s and workflow %s: %w", scriptName, workflowName, err)
		}
		options, err := screenTestOptionsOf(entrypoint)
		if err != nil {
			return nil, err
		}
		return newValidator(scriptName, workflowName, *options, m.executeScreenTestCanLaunchFn), nil
	}
	options, err := m.resolveScreenTestOptionsFn(ctx, resolveScreenTestOptionsArgs{ScriptName: scriptName, EntrypointName: entrypointName}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve the specified script %s and workflow %s: %w", scriptName, workflowName, err)
	}
	return newValidator(scriptName, workflowName, *options, m.executeScreenTestCanLaunchFn), nil
}

const resolveScreenTestOptionsChangeID = "screentest_resolve_options_activity"

type screenTestOptions struct {
	ScriptID     uuid.UUID
	LaunchArgs   map[string]any
	PhaseConfigs []*FixedPhaseConfig
	NodeLockMode NodeLockMode
	Contract     ValidatorContract `json:",omitempty"`
}

func screenTestOptionsOf(entrypoint *scriptrt.Entrypoint) (*screenTestOptions, error) {
	launchArgsConfig, err := scriptrt.GetOptionalEntrypointOpt[LaunchArgsConfig](entrypoint, ScreenTestLaunchArgsOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get launch args config: %w", err)
	}

	launchArgs := make(map[string]any)
	if launchArgsConfig != nil {
		for _, arg := range *launchArgsConfig {
			launchArgs[arg.Name] = arg.Default
		}
	}

	presetConfig, err := scriptrt.GetOptionalEntrypointOpt[*PresetConfig](entrypoint, ScreenTestPresetOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get phase configs: %w", err)
	}

	phaseConfigs := make([]*FixedPhaseConfig, 0)
	if presetConfig != nil && *presetConfig != nil {
		for _, phase := range (*presetConfig).Phases {
			var phaseSettings map[string]any
			phaseSettings, err = phase.PhaseSettings.ToStringMap()
			if err != nil {
				return nil, fmt.Errorf("failed to convert phase settings to string map: %w", err)
			}

			phaseConfigs = append(phaseConfigs, &FixedPhaseConfig{
				PhaseName:     phase.Name,
				PhaseType:     phase.PhaseType,
				PhaseSettings: phaseSettings,
			})
		}
	}

	nodeLockMode, err := scriptrt.GetOptionalEntrypointOpt[NodeLockMode](entrypoint, ScreenTestNodeLockModeOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get node lock mode: %w", err)
	}
	var resolvedNodeLockMode NodeLockMode
	if nodeLockMode != nil {
		resolvedNodeLockMode = *nodeLockMode
	}
	contract, err := scriptrt.GetOptionalEntrypointOpt[ValidatorContract](entrypoint, ScreenTestContractOptionsKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get validator contract: %w", err)
	}
	var resolvedContract ValidatorContract
	if contract != nil {
		resolvedContract = *contract
	}
	if err := resolvedContract.validate(resolvedNodeLockMode); err != nil {
		return nil, err
	}

	return &screenTestOptions{
		ScriptID:     entrypoint.ScriptID(),
		LaunchArgs:   launchArgs,
		PhaseConfigs: phaseConfigs,
		NodeLockMode: resolvedNodeLockMode.orDefault(),
		Contract:     resolvedContract,
	}, nil
}

// workflowIDWithSlurmNodes generates a screen test workflow ID with the Slurm
// nodes appended using only unreserved URL characters.
func workflowIDWithSlurmNodes(workflowID string, nodes []string) string {
	// convert nodes to slurm notation
	nodesInSlurmNotation := slurmutil.ConvertToNodeListSyntax(nodes)

	// order of replacements is important
	// replace '[' with "_" : "rack-a-node[01-03]" -> "rack-a-node_01-03"
	// replace '],' with "__" : "rack-a-node[01-03],rack-b-node[04-06]" -> "rack-a-node_01-03__rack-b-node_04-06"
	// replace ']' with "" : "rack-a-node[01-03]" -> "rack-a-node_01-03" (last ']' in node list has no trailing comma so separate with ], above)
	// replace ',' with ".": "rack-a-node[01,03]" -> "rack-a-node_01.03"
	nodesInSlurmNotation = strings.NewReplacer("[", "_", "],", "__", "]", "", ",", ".").Replace(nodesInSlurmNotation)

	return fmt.Sprintf("%s-%s", workflowID, nodesInSlurmNotation)
}

// generateWorkflowIDWithSlurmNodes preserves the historical truncation used by
// existing workflow histories and single-tenant execution.
func generateWorkflowIDWithSlurmNodes(workflowID string, nodes []string) string {
	return clampWorkflowIDLegacy(workflowIDWithSlurmNodes(workflowID, nodes))
}

const hashClampedScreenTestWorkflowIDChangeID = "hash_clamped_screentest_workflow_id"

const postgresWorkflowIDLengthChangeID = "clamp_screentest_workflow_id_to_255"

// postgresWorkflowIDBoundInWorkflow says whether this execution bounds IDs by
// the Postgres column; histories recorded before it replay with the legacy bound
func postgresWorkflowIDBoundInWorkflow(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, postgresWorkflowIDLengthChangeID, workflow.DefaultVersion, 1) != workflow.DefaultVersion
}

func workflowIDLengthLimit(postgresBound bool) int {
	if postgresBound {
		return MaxWorkflowIDLength
	}
	return legacyMaxWorkflowIDLength
}

func screenTestWorkflowIDWithNodes(ctx workflow.Context, tenantScoped bool, workflowID string, nodes []string, postgresBound bool) string {
	workflowIDWithNodes := workflowIDWithSlurmNodes(workflowID, nodes)
	// Single-tenant IDs are hashed too under the Postgres bound: truncating at
	// 255 would merge node sets that differ only past the cut
	if postgresBound {
		return ClampWorkflowID(workflowIDWithNodes, MaxWorkflowIDLength)
	}
	if tenantScoped &&
		workflow.GetVersion(ctx, hashClampedScreenTestWorkflowIDChangeID, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		return ClampWorkflowID(workflowIDWithNodes, legacyMaxWorkflowIDLength)
	}
	return clampWorkflowIDLegacy(workflowIDWithNodes)
}

// ClampWorkflowID shortens a workflow ID longer than maxLen and retains a
// SHA-256 suffix so IDs that differ beyond the retained prefix remain distinct
func ClampWorkflowID(workflowID string, maxLen int) string {
	if len(workflowID) <= maxLen {
		return workflowID
	}
	hashSuffix := fmt.Sprintf("-%x", sha256.Sum256([]byte(workflowID)))
	return runeBoundaryPrefix(workflowID, maxLen-len(hashSuffix)) + hashSuffix
}

// runeBoundaryPrefix cuts s to at most n bytes without splitting a rune: a
// split rune is invalid UTF-8, which Temporal cannot serialize in a start command
func runeBoundaryPrefix(s string, n int) string {
	if n >= len(s) {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// clampWorkflowIDLegacy is the plain truncation that histories recorded before
// the hash clamp and the Postgres bound replay with
func clampWorkflowIDLegacy(workflowID string) string {
	if len(workflowID) <= legacyMaxWorkflowIDLength {
		return workflowID
	}
	return workflowID[:legacyMaxWorkflowIDLength]
}

// scopeStartedScreenTestWorkflowID retains the existing version marker while
// delegating physical ID ownership to the tenant execution boundary.
func scopeStartedScreenTestWorkflowID(ctx workflow.Context, executor *workflowexec.TenantExecutor, workflowID string) (string, bool, error) {
	if workflow.GetVersion(ctx, "tenant_scope_screentest_workflow_id", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return workflowID, false, nil
	}
	resolvedWorkflowID, err := executor.ResolveIDInWorkflow(ctx, workflowexec.LogicalID(workflowID))
	if err != nil {
		return "", false, err
	}
	return resolvedWorkflowID, resolvedWorkflowID != workflowID, nil
}

// startScreenTest starts a screen test workflow from Starlark with exactly
// the configuration the caller states; LaunchScreenTest is the gated path
// that resolves a registered test's own configuration
func (m *Module) startScreenTest(t *starlark.Thread, scriptName, workflowName string, nodeSelection *NodeSelectionConfig,
	maxParallelTests int, fixedPhaseConfigs []FixedPhaseConfig, sieveConfig *SieveConfig, launchArgs map[string]any,
	tags []string, customWorkflowIDPrefix, nodeLockMode string, runAsync bool,
) (string, string, error) {
	ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
	if !ok {
		return "", "", fmt.Errorf("unable to get temporal workflow context")
	}
	return m.startScreenTestInWorkflow(ctx, scriptName, workflowName, nodeSelection, maxParallelTests,
		fixedPhaseConfigs, sieveConfig, launchArgs, tags, screenTestWorkflowNaming{Prefix: customWorkflowIDPrefix}, nodeLockMode, runAsync)
}

type screenTestWorkflowNaming struct {
	Prefix       string
	PipelineName string
	PhaseName    string
}

// startScreenTestInWorkflow is startScreenTest's workflow-context core, shared
// by the Starlark binding and Go callers
func (m *Module) startScreenTestInWorkflow(ctx workflow.Context, scriptName, workflowName string, nodeSelection *NodeSelectionConfig,
	maxParallelTests int, fixedPhaseConfigs []FixedPhaseConfig, sieveConfig *SieveConfig, launchArgs map[string]any,
	tags []string, naming screenTestWorkflowNaming, nodeLockMode string, runAsync bool,
) (string, string, error) {
	logger := workflow.GetLogger(ctx)
	workflowVersion := workflow.GetVersion(ctx, "start_screentest_version", workflow.DefaultVersion, 2)

	// Validate required fields
	if scriptName == "" || workflowName == "" {
		return "", "", fmt.Errorf("script_name and workflow_name are required")
	}

	// Validate that tags are specified
	if len(tags) == 0 {
		return "", "", fmt.Errorf("at least one tag must be specified before launching a screen test")
	}

	// ensure entrypoint exists
	entrypointName := createEntrypointName(workflowName)
	if err := m.validateStartScreenTestEntrypoint(ctx, workflowVersion, entrypointName, scriptName); err != nil {
		return "", "", fmt.Errorf("failed to validate entrypoint: %w", err)
	}

	// Create options from parameters
	options := ScreenTestOptions{
		ScriptName:        scriptName,
		EntrypointName:    entrypointName,
		NodeSelection:     nodeSelection,
		MaxParallelTests:  maxParallelTests,
		FixedPhaseConfigs: fixedPhaseConfigs,
		SieveConfig:       sieveConfig,
		LaunchArgs:        launchArgs,
		Tags:              tags,
		NodeLockMode:      NodeLockMode(nodeLockMode),
	}

	if err := completeScreenTestOptions(&options, func() int { return m.config.MaxParallelTests }); err != nil {
		return "", "", err
	}

	// Log the options for debugging
	logger.Info("Starting Screen Test workflow from Starlark",
		"script", options.ScriptName,
		"entrypoint", options.EntrypointName,
		"max_parallel", options.MaxParallelTests,
		"phase_count", len(options.FixedPhaseConfigs),
		"sieve_enabled", options.SieveConfig != nil && options.SieveConfig.SieveEnabled)

	workflowID := generateScreenTestWorkflowIDWithTimestamp(naming, options.ScriptName, options.EntrypointName, func() int64 { return workflow.Now(ctx).Unix() })

	// Preserve the existing version marker and resolve the physical ID before
	// appending nodes so the final Temporal ID is clamped after tenant scoping.
	workflowID, tenantScoped, err := scopeStartedScreenTestWorkflowID(ctx, m.tenantWorkflowExecutor, workflowID)
	if err != nil {
		return "", "", fmt.Errorf("failed to resolve screen test workflow ID: %w", err)
	}
	postgresBound := postgresWorkflowIDBoundInWorkflow(ctx)
	if naming.PipelineName != "" {
		// Dispatch skips node suffixes, but its phase name and tenant prefix
		// still need the final ID bound that the node-suffix path provides.
		workflowID = ClampWorkflowID(workflowID, workflowIDLengthLimit(postgresBound))
	}

	// guarded so in-flight parents started before this code was deployed keep
	// producing the pre-change WorkflowID on replay
	appendNodesVersion := workflow.GetVersion(ctx, "append_slurm_nodes_to_workflow_id", workflow.DefaultVersion, 1)
	if naming.PipelineName == "" && appendNodesVersion != workflow.DefaultVersion &&
		slices.Contains(options.Tags, E2ETouchlessPipelineTag) &&
		options.NodeSelection != nil {
		nodes := options.NodeSelection.ExplicitNodes
		if len(nodes) > 0 {
			workflowID = screenTestWorkflowIDWithNodes(ctx, tenantScoped, workflowID, nodes, postgresBound)
		}
	}

	// Start the workflow
	workflowOptions := client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: m.Worker.TaskQueue(),
		Memo: map[string]interface{}{
			MemoKeyScriptName:     options.ScriptName,
			MemoKeyEntrypointName: options.EntrypointName,
		},
	}

	var childWorkflowID string
	var childRunID string

	if workflowVersion == workflow.DefaultVersion {
		// The original behavior was to spawn an activity that launches an independent workflow
		result, err := m.executeScreenTestWorkflowFn(ctx, executeScreenTestWorkflowArgs{
			WorkflowOptions: workflowOptions,
			WorkflowName:    ScreenTestOrchestrationWorkflowName,
			Options:         options,
			RunAsync:        runAsync,
		}).Get(ctx)
		if err != nil {
			return "", "", fmt.Errorf("failed to start workflow: %w", err)
		}
		childWorkflowID = result.WorkflowID
		childRunID = result.RunID
	} else {
		// New behavior (version >= 1) spawns a child workflow directly
		childParentCtx := ctx
		if runAsync && workflow.GetVersion(ctx, "detach_async_screentest_child_context", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			// async screentest runs should keep going after the launching script
			// finishes, the script runner cancels its internal execution context
			// during normal cleanup, and children started on that context can get
			// cancellation requests before PARENT_CLOSE_POLICY_ABANDON matters
			childParentCtx, _ = workflow.NewDisconnectedContext(ctx)
		}
		childResultFut, err := m.tenantWorkflowExecutor.ExecuteChild(childParentCtx, workflowexec.TenantChildRequest{
			ID: workflowexec.LogicalID(workflowOptions.ID),
			Options: workflow.ChildWorkflowOptions{
				TaskQueue:         workflowOptions.TaskQueue,
				Memo:              workflowOptions.Memo,
				ParentClosePolicy: temporal_enums.PARENT_CLOSE_POLICY_ABANDON,
			},
		}, ScreenTestOrchestrationWorkflowName, options)
		if err != nil {
			return "", "", fmt.Errorf("failed to prepare screen test child workflow: %w", err)
		}
		var childWE workflow.Execution
		err = childResultFut.GetChildWorkflowExecution().Get(childParentCtx, &childWE)
		if err != nil {
			return "", "", err
		}
		childWorkflowID = childWE.ID
		childRunID = childWE.RunID
		if !runAsync {
			// wait for the child WF to complete
			childExecErr := childResultFut.Get(ctx, nil)
			if childExecErr != nil {
				return childWorkflowID, childRunID, childExecErr
			}
		}
	}

	return childWorkflowID, childRunID, nil
}

// completeScreenTestOptions applies the start defaults and checks every
// start path shares, so a batch launch cannot drift from a single one
func completeScreenTestOptions(options *ScreenTestOptions, defaultMaxParallelTests func() int) error {
	if err := options.NodeLockMode.validate(); err != nil {
		return err
	}

	// Apply defaults if not specified
	if options.MaxParallelTests <= 0 {
		options.MaxParallelTests = defaultMaxParallelTests()
	}

	// Ensure we have at least one phase configuration
	if len(options.FixedPhaseConfigs) == 0 {
		// Default to a single group phase
		options.FixedPhaseConfigs = []FixedPhaseConfig{
			{
				PhaseName: "Default Phase",
				PhaseType: "single",
			},
		}
	}

	return validateDispatchSingleGroupOptions(*options)
}

func (m *Module) validateStartScreenTestEntrypoint(ctx workflow.Context, version workflow.Version, entrypointName, scriptName string) error {
	// Older executions must replay the entrypoint lookup activity recorded in their histories.
	if version < 2 {
		_, err := m.getValidationEntrypoint(ctx, entrypointName, scriptName, nil)
		return err
	}
	exists, err := m.wfOps.HasEntrypoint(ctx, ScreenTestEntrypoint, scriptName, entrypointName)
	if err != nil {
		return fmt.Errorf("failed to check entrypoint: %w", err)
	}
	if !exists {
		return fmt.Errorf("validation workflow not found: %s", entrypointName)
	}
	return nil
}

// GetScreenTestStatusesByReservations queries the screentest history for the given reservations, scoped to the tenant in ctx.
func (m *Module) GetScreenTestStatusesByReservations(ctx context.Context, reservationNames []string) (map[string][]history.ScreenTestStatusByReservation, error) {
	if m.pool == nil {
		return nil, fmt.Errorf("database connection not available")
	}

	return history.GetScreenTestStatusesByReservations(ctx, m.pool, reservationNames)
}

func createEntrypointName(workflowName string) string {
	return testnames.NormalizeTestWorkflowName(workflowName)
}

func parseLaunchArgsConfig(launchArgsConfigDicts []map[string]interface{}) (LaunchArgsConfig, error) {
	if len(launchArgsConfigDicts) == 0 {
		return nil, fmt.Errorf("launch args config JSON is empty")
	}

	var launchArgsConfig LaunchArgsConfig
	nameSet := make(map[string]bool)
	for _, item := range launchArgsConfigDicts {
		// Handle name field
		var name string
		if nameVal, ok := item["name"].(string); ok {
			name = nameVal
		} else if item["name"] != nil {
			return nil, fmt.Errorf("name must be a string, got %T", item["name"])
		} else {
			return nil, fmt.Errorf("name is required")
		}

		if _, ok := nameSet[name]; ok {
			return nil, fmt.Errorf("name %s is duplicated", name)
		}
		nameSet[name] = true

		// Handle type field
		var kwargType string
		if typeVal, ok := item["type"].(string); ok {
			kwargType = typeVal
		} else if item["type"] != nil {
			return nil, fmt.Errorf("type must be a string, got %T", item["type"])
		} else {
			return nil, fmt.Errorf("type is required")
		}

		// Handle optional description field
		var kwargDescription string
		if desc, ok := item["description"].(string); ok {
			kwargDescription = desc
		} else if item["description"] != nil {
			return nil, fmt.Errorf("description must be a string, got %T", item["description"])
		}

		// Handle default field
		var kwargDefault any
		if defaultVal, ok := item["default"]; ok {
			kwargDefault = defaultVal
		} else {
			return nil, fmt.Errorf("default is required")
		}

		// Validate that default value type matches the specified type
		if kwargDefault != nil {
			switch kwargType {
			case "string":
				if _, ok := kwargDefault.(string); !ok {
					return nil, fmt.Errorf("default value for %q must be a string, got %T", name, kwargDefault)
				}
			case "number":
				// Accept both int and float types for numbers
				switch kwargDefault.(type) {
				case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
					// Valid number type
				default:
					return nil, fmt.Errorf("default value for %q must be a number, got %T", name, kwargDefault)
				}
			case "boolean":
				if _, ok := kwargDefault.(bool); !ok {
					return nil, fmt.Errorf("default value for %q must be a boolean, got %T", name, kwargDefault)
				}
			default:
				return nil, fmt.Errorf("unsupported type %q for argument %q (must be string, number, or boolean)", kwargType, name)
			}
		}

		var kwargGroup string
		if groupVal, ok := item["group"].(string); ok {
			kwargGroup = groupVal
		} else if item["group"] != nil {
			return nil, fmt.Errorf("group for %q must be a string, got %T", name, item["group"])
		}

		var kwargChoices []string
		if choicesVal, ok := item["choices"].([]interface{}); ok {
			seenChoices := make(map[string]bool, len(choicesVal))
			for _, c := range choicesVal {
				cs, ok := c.(string)
				if !ok {
					return nil, fmt.Errorf("choices for %q must be strings, got %T", name, c)
				}
				// The UI trims each token and joins multi-select values with ",",
				// so normalize the same way: trim, and reject embedded commas that
				// would split one value into two on the round-trip.
				cs = strings.TrimSpace(cs)
				if strings.Contains(cs, ",") {
					return nil, fmt.Errorf("choices for %q must not contain a comma, got %q", name, cs)
				}
				// Duplicate choices collide on the UI's per-value keys, so reject
				// them here as we already do for duplicate arg names.
				if seenChoices[cs] {
					return nil, fmt.Errorf("choices for %q contains duplicate value %q", name, cs)
				}
				seenChoices[cs] = true
				kwargChoices = append(kwargChoices, cs)
			}
		} else if item["choices"] != nil {
			return nil, fmt.Errorf("choices for %q must be a list of strings, got %T", name, item["choices"])
		}
		if len(kwargChoices) > 0 && kwargType != "string" {
			return nil, fmt.Errorf("choices for %q requires type string, got %q", name, kwargType)
		}

		var kwargMulti bool
		if multiVal, ok := item["multi"].(bool); ok {
			kwargMulti = multiVal
		} else if item["multi"] != nil {
			return nil, fmt.Errorf("multi for %q must be a boolean, got %T", name, item["multi"])
		}
		if kwargMulti && len(kwargChoices) == 0 {
			return nil, fmt.Errorf("multi for %q requires choices", name)
		}

		var kwargMultiline bool
		if multilineVal, ok := item["multiline"].(bool); ok {
			kwargMultiline = multilineVal
		} else if item["multiline"] != nil {
			return nil, fmt.Errorf("multiline for %q must be a boolean, got %T", name, item["multiline"])
		}
		if kwargMultiline && kwargType != "string" {
			return nil, fmt.Errorf("multiline for %q requires type string, got %q", name, kwargType)
		}
		// choices render as a select (or checkboxes for multi), which has no
		// free-text surface for a textarea to expand
		if kwargMultiline && len(kwargChoices) > 0 {
			return nil, fmt.Errorf("multiline for %q is incompatible with choices", name)
		}

		var kwargPlaceholder string
		if placeholderVal, ok := item["placeholder"].(string); ok {
			kwargPlaceholder = placeholderVal
		} else if item["placeholder"] != nil {
			return nil, fmt.Errorf("placeholder for %q must be a string, got %T", name, item["placeholder"])
		}
		// a checkbox has no placeholder surface
		if kwargPlaceholder != "" && kwargType == "boolean" {
			return nil, fmt.Errorf("placeholder for %q is not supported for boolean args", name)
		}

		var kwargOrder *int
		if item["order"] != nil {
			switch v := item["order"].(type) {
			case int:
				kwargOrder = &v
			case int64:
				o := int(v)
				kwargOrder = &o
			case float64:
				if v != float64(int(v)) {
					return nil, fmt.Errorf("order for %q must be an integer, got %v", name, v)
				}
				o := int(v)
				kwargOrder = &o
			default:
				return nil, fmt.Errorf("order for %q must be an integer, got %T", name, item["order"])
			}
			if *kwargOrder < 0 {
				return nil, fmt.Errorf("order for %q must be >= 0, got %d", name, *kwargOrder)
			}
		}

		// A choices-constrained default must be legal: the whole value for a single
		// select, every comma-separated token for a multi select (empty = none selected).
		if len(kwargChoices) > 0 && kwargDefault != nil {
			defaultStr, _ := kwargDefault.(string)
			choiceSet := make(map[string]bool, len(kwargChoices))
			for _, c := range kwargChoices {
				choiceSet[c] = true
			}
			if kwargMulti {
				for _, tok := range strings.Split(defaultStr, ",") {
					tok = strings.TrimSpace(tok)
					if tok != "" && !choiceSet[tok] {
						return nil, fmt.Errorf("default token %q for %q is not in choices", tok, name)
					}
				}
			} else if defaultStr != "" && !choiceSet[defaultStr] {
				return nil, fmt.Errorf("default %q for %q is not in choices", defaultStr, name)
			}
		}

		launchArgsConfig = append(launchArgsConfig, &LaunchArgDefinition{
			Name:        name,
			Type:        kwargType,
			Default:     kwargDefault,
			Description: kwargDescription,
			Group:       kwargGroup,
			Choices:     kwargChoices,
			Multi:       kwargMulti,
			Order:       kwargOrder,
			Multiline:   kwargMultiline,
			Placeholder: kwargPlaceholder,
		})
	}

	return launchArgsConfig, nil
}

// resolveDatacenterNodeIDsForHistory resolves hostname → datacenter_node_id for write-time
// screentest_history population. It requests all sync states and keeps a hostname's current
// row, or its most recently synced stale row when there is no current one: the registry sync
// transiently marks every node stale, and a terminal event written then must still record a
// datacenter_node_id (a NULL is invisible to get_status, which matches history strictly by
// datacenter_node_id).
func (m *Module) resolveDatacenterNodeIDsForHistory(ctx context.Context, hostnames []string) (map[string]string, error) {
	ids := make(map[string]string, len(hostnames))
	if m.nodeRegistryProvider == nil || len(hostnames) == 0 {
		return ids, nil
	}

	// A hostname can have several rows (a current row plus stale rows left by prior hardware),
	// so fetch them all and let a current row win over any stale row.
	//
	// The page size is unbounded deliberately. Every page of this query rebuilds the
	// latest-version projection over the whole registry before the hostname filter and
	// LIMIT apply, so its cost does not shrink with the page size — chunking the fetch
	// multiplies that fixed cost by the page count instead of dividing it.
	res, err := m.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: hostnames,
		Page:                 1,
		PageSize:             math.MaxInt32,
	})
	if err != nil {
		return nil, fmt.Errorf("node registry lookup failed: %w", err)
	}
	if res == nil {
		return ids, nil
	}

	selected := make(map[string]*noderegistry.DatacenterNode, len(hostnames))
	for _, node := range res.Nodes {
		if node == nil || node.Hostname == "" || node.DatacenterNodeID == "" {
			continue
		}
		if existing := selected[node.Hostname]; existing != nil && !preferNodeForHistory(node, existing) {
			continue
		}
		selected[node.Hostname] = node
		ids[node.Hostname] = node.DatacenterNodeID
	}
	return ids, nil
}

// resolveResetCreatedBy attributes a reset to whoever triggered it, reading the actor from the
// workflow rather than from a script argument so a caller cannot name a different one.
func resolveResetCreatedBy(ctx workflow.Context) string {
	return resetCreatedBy(identity.FromWorkflowContext(ctx))
}

// resetCreatedBy names the actor behind a reset. Callers without a propagated identity record
// store.DefaultUser rather than an invented label, matching what an unauthenticated REPL session
// already writes. The column is NOT NULL with a non-empty CHECK, so it must not be blank.
func resetCreatedBy(id identity.Identity) string {
	if id.Valid() {
		return id.ActorID
	}
	return store.DefaultUser
}

// resolveResetTargets maps reset target hostnames to their datacenter node IDs, returning the
// hostnames the registry does not know at all. It deliberately does not filter on
// SyncStatusCurrent. The registry sync marks every node stale up front and re-marks them one
// batch at a time, so a reset issued during a sync would resolve nothing, or -- worse -- only the
// batches synced so far, and silently reset part of a domain. Resetting a node whose entry is
// permanently stale is harmless by comparison: its cutoff and marker disown evidence that no
// live pipeline reads for it again
//
// A hostname can carry several rows once its hardware has been replaced, so the current row wins
// and the most recently synced row breaks the tie, as it does for history writes.
func (m *Module) resolveResetTargets(ctx workflow.Context, hostnames []string) ([]string, map[string]string, []string, error) {
	selected := make(map[string]*noderegistry.DatacenterNode, len(hostnames))
	// The page size is unbounded deliberately, as it is in resolveDatacenterNodeIDsForHistory.
	// Every page of this query rebuilds the latest-version projection over the whole registry
	// before the hostname filter and LIMIT apply, so its cost does not shrink with the page
	// size -- chunking the fetch multiplies that fixed cost by the page count instead of
	// dividing it. The result set is bounded by the hostname filter, not by the page size.
	res, err := m.nodeRegistryProvider.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: hostnames,
		Page:                 1,
		PageSize:             math.MaxInt32,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	if res != nil {
		for _, node := range res.Nodes {
			if node == nil || node.Hostname == "" || node.DatacenterNodeID == "" {
				continue
			}
			if existing := selected[node.Hostname]; existing != nil && !preferNodeForHistory(node, existing) {
				continue
			}
			selected[node.Hostname] = node
		}
	}

	datacenterNodeIDs := make([]string, 0, len(hostnames))
	datacenterNodeHostnames := make(map[string]string, len(hostnames))
	var missing []string
	for _, h := range hostnames {
		node := selected[h]
		if node == nil {
			missing = append(missing, h)
			continue
		}
		datacenterNodeIDs = append(datacenterNodeIDs, node.DatacenterNodeID)
		datacenterNodeHostnames[node.DatacenterNodeID] = node.Hostname
	}
	slices.Sort(missing)
	return datacenterNodeIDs, datacenterNodeHostnames, missing, nil
}

func preferNodeForHistory(candidate, existing *noderegistry.DatacenterNode) bool {
	candidateCurrent := candidate.Sync.Status == noderegistry.SyncStatusCurrent
	existingCurrent := existing.Sync.Status == noderegistry.SyncStatusCurrent
	if candidateCurrent != existingCurrent {
		return candidateCurrent
	}

	return nodeHistoryRecency(candidate).After(nodeHistoryRecency(existing))
}

func nodeHistoryRecency(node *noderegistry.DatacenterNode) time.Time {
	if node.Sync.LastSyncedAt != nil {
		return *node.Sync.LastSyncedAt
	}
	return node.UpdatedAt
}

// validateStatusEntrypointExists retains get_status's missing-workflow behavior without
// returning script contents through workflow history.
func (m *Module) validateStatusEntrypointExists(ctx workflow.Context, entrypointName, scriptName string) error {
	if workflow.GetVersion(ctx, "screentest_get_status_entrypoint_lookup", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		_, err := m.getValidationEntrypoint(ctx, entrypointName, scriptName, nil)
		return err
	}
	exists, err := m.wfOps.HasEntrypoint(ctx, ScreenTestEntrypoint, scriptName, entrypointName)
	if err != nil {
		return fmt.Errorf("failed to check entrypoint: %w", err)
	}
	if !exists {
		return fmt.Errorf("validation workflow not found: %s", entrypointName)
	}
	return nil
}

// getStatusByHostname matches events by the hostname column. Kept as the replay
// fallback for histories recorded before hardware-identity status lookups.
// It retains the original knowledge-graph filtering and activity sequence so
// existing workflows replay deterministically.
func (m *Module) getStatusByHostname(ctx workflow.Context, scriptName, workflowName string, nodes, tags []string) (map[string]*ScreenTestStatus, error) {
	var kgResult *findCurrentDatacenterNodeIDsResult
	if v := workflow.GetVersion(ctx, "screentest_get_status_kg_filter", workflow.DefaultVersion, 1); v != workflow.DefaultVersion {
		kgRes, err := m.findCurrentDatacenterNodeIDsFn(ctx, findCurrentDatacenterNodeIDsArgs{Hostnames: nodes}).Get(ctx)
		if err != nil {
			workflow.GetLogger(ctx).Warn("KG: failed to resolve hardware identity, proceeding without filtering",
				"error", err,
			)
		} else if kgRes != nil && len(kgRes.HardwareInfo) > 0 {
			kgResult = kgRes
		}
	}

	res, err := m.getLatestEventForAllScreenTestRunsFn(ctx, history.GetLatestEventForAllScreenTestRunsArgs{
		ScriptName:   scriptName,
		WorkflowName: createEntrypointName(workflowName),
		Nodes:        nodes,
		Tags:         tags,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get latest screen test status: %w", err)
	}

	nodeStatus := make(map[string]*ScreenTestStatus)
	for _, hostname := range nodes {
		histories := res.Statuses[hostname]
		if len(histories) == 0 {
			continue
		}

		var hwInfo *datacenterNodeIDKGEntry
		if kgResult != nil {
			hwInfo = kgResult.HardwareInfo[hostname]
		}

		var latest *history.ScreenTestHistory
		totalRuns := 0
		for _, hist := range histories {
			// Filter out screentest results from before the current hardware started using this hostname.
			if hwInfo != nil && hist.OccurredAt.Before(hwInfo.ValidFrom) {
				workflow.GetLogger(ctx).Debug("KG: ignoring screentest result from previous hardware",
					"hostname", hostname,
					"datacenter_node_id", hwInfo.DatacenterNodeID,
					"hardware_valid_from", hwInfo.ValidFrom,
					"screentest_occurred_at", hist.OccurredAt,
				)
				continue
			}
			totalRuns++
			if latest == nil || hist.OccurredAt.After(latest.OccurredAt) {
				latest = hist
			}
		}

		if latest == nil {
			if hwInfo != nil {
				workflow.GetLogger(ctx).Debug("KG: no screentest results for current hardware",
					"hostname", hostname,
					"datacenter_node_id", hwInfo.DatacenterNodeID,
					"hardware_valid_from", hwInfo.ValidFrom,
				)
			}
			continue
		}

		nodeStatus[hostname] = &ScreenTestStatus{
			Hostname:         hostname,
			DatacenterNodeID: ptrToString(latest.DatacenterNodeID),
			ScriptName:       scriptName,
			WorkflowName:     workflowName,
			EventType:        string(latest.EventType),
			OccurredAt:       latest.OccurredAt,
			NumberOfRuns:     totalRuns,
		}
	}
	return nodeStatus, nil
}

func (m *Module) resolveCurrentDatacenterNodeIDsForStatus(ctx workflow.Context, nodes []string) (map[string]string, []string, error) {
	hostnameToDatacenterNodeID := make(map[string]string, len(nodes))

	if m.nodeRegistryProvider != nil && len(nodes) > 0 {
		registryRes, err := m.nodeRegistryProvider.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
			ExactHostnamesFilter: nodes,
			SyncStatus:           noderegistry.SyncStatusCurrent,
			Page:                 1,
			PageSize:             len(nodes),
		})
		if err != nil {
			return nil, nil, fmt.Errorf("failed to resolve hostnames via node registry: %w", err)
		}
		if registryRes != nil {
			for _, node := range registryRes.Nodes {
				if node == nil || node.Hostname == "" || node.DatacenterNodeID == "" {
					continue
				}
				hostnameToDatacenterNodeID[node.Hostname] = node.DatacenterNodeID
			}
		}
	}

	var datacenterNodeIDs []string
	seen := make(map[string]struct{}, len(hostnameToDatacenterNodeID))
	// Iterate nodes (slice) rather than the map so the activity input order is
	// deterministic on Temporal replay.
	for _, hostname := range nodes {
		id, ok := hostnameToDatacenterNodeID[hostname]
		if !ok {
			continue
		}
		if _, done := seen[id]; done {
			continue
		}
		seen[id] = struct{}{}
		datacenterNodeIDs = append(datacenterNodeIDs, id)
	}

	return hostnameToDatacenterNodeID, datacenterNodeIDs, nil
}

func (m *Module) resolveDatacenterNodeIDForTransition(ctx workflow.Context, hostname string) (string, error) {
	if m.nodeRegistryProvider == nil || hostname == "" {
		return "", nil
	}

	// Unbounded page size for the same reason as resolveResetTargets: the per-page cost of
	// this query is fixed, and the hostname filter already bounds the result set.
	var selected *noderegistry.DatacenterNode
	registryRes, err := m.nodeRegistryProvider.ListNodesWithFilters(ctx, noderegistry.ListNodesWithFiltersArgs{
		ExactHostnamesFilter: []string{hostname},
		Page:                 1,
		PageSize:             math.MaxInt32,
	})
	if err != nil {
		return "", fmt.Errorf("failed to resolve hostname via node registry: %w", err)
	}
	if registryRes != nil {
		for _, node := range registryRes.Nodes {
			if node == nil || node.Hostname != hostname || node.DatacenterNodeID == "" {
				continue
			}
			if selected != nil && !preferNodeForHistory(node, selected) {
				continue
			}
			selected = node
		}
	}
	if selected == nil {
		return "", nil
	}
	return selected.DatacenterNodeID, nil
}

// getStatusByHostnameV2Compact resolves each queried hostname to its current
// datacenter_node_id and asks the activity to return only compact per-node
// status summaries. This avoids returning every matching history row through
// Temporal workflow history for large E2E cohorts.
func (m *Module) getStatusByHostnameV2Compact(ctx workflow.Context, scriptName, workflowName string, nodes, tags []string, lookback time.Duration, applyResets bool, pipelineScriptName, pipelineEntrypointName string, verdictEventTypes []string, phaseName string) (map[string]*ScreenTestStatus, error) {
	hostnameToDatacenterNodeID, datacenterNodeIDs, err := m.resolveCurrentDatacenterNodeIDsForStatus(ctx, nodes)
	if err != nil {
		return nil, err
	}
	byID, err := m.getStatusByDatacenterNodeIDsCompact(ctx, scriptName, workflowName, datacenterNodeIDs, tags, lookback, applyResets, pipelineScriptName, pipelineEntrypointName, verdictEventTypes, phaseName)
	if err != nil {
		return nil, err
	}
	nodeStatus := make(map[string]*ScreenTestStatus, len(byID))
	for _, hostname := range nodes {
		id, ok := hostnameToDatacenterNodeID[hostname]
		if !ok {
			continue
		}
		status, found := byID[id]
		if !found {
			continue
		}
		stamped := *status
		stamped.Hostname = hostname
		nodeStatus[hostname] = &stamped
	}
	return nodeStatus, nil
}

// getStatusByDatacenterNodeIDsCompact is the id-keyed half of the compact
// status read: the activity call alone, with no hidden hostname resolve.
// Results are keyed by datacenter_node_id; Hostname is left unset
func (m *Module) getStatusByDatacenterNodeIDsCompact(ctx workflow.Context, scriptName, workflowName string, datacenterNodeIDs, tags []string, lookback time.Duration, applyResets bool, pipelineScriptName, pipelineEntrypointName string, verdictEventTypes []string, phaseName string) (map[string]*ScreenTestStatus, error) {
	res, err := m.getScreenTestStatusesByDatacenterNodeIDsFn(ctx, history.GetScreenTestStatusesByDatacenterNodeIDsArgs{
		ScriptName:             scriptName,
		WorkflowName:           createEntrypointName(workflowName),
		DatacenterNodeIDs:      datacenterNodeIDs,
		Tags:                   tags,
		PhaseName:              phaseName,
		Lookback:               lookback,
		ApplyResets:            applyResets,
		PipelineScriptName:     pipelineScriptName,
		PipelineEntrypointName: pipelineEntrypointName,
		VerdictEventTypes:      verdictEventTypes,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get compact screen test statuses by datacenter_node_id: %w", err)
	}
	byID := make(map[string]*ScreenTestStatus, len(datacenterNodeIDs))
	for _, id := range datacenterNodeIDs {
		status := res.Statuses[id]
		if status == nil {
			continue
		}
		byID[id] = &ScreenTestStatus{
			DatacenterNodeID:        id,
			ScriptName:              scriptName,
			WorkflowName:            workflowName,
			EventType:               string(status.EventType),
			OccurredAt:              status.OccurredAt,
			NumberOfRuns:            status.NumberOfRuns,
			NumberOfRunsByEventType: status.NumberOfRunsByEventType,
			VerdictEventType:        string(status.VerdictEventType),
			VerdictOccurredAt:       status.VerdictOccurredAt,
		}
	}
	return byID, nil
}

// getStatusByHostnameV2 resolves each queried hostname to its current
// datacenter_node_id via the node registry and fetches events by that id, so hostname
// churn on the same node does not hide prior results. Hostnames missing from the
// registry (e.g. not-yet-synced new nodes) yield no events without erroring; only a
// registry RPC failure propagates, since that indicates broken infrastructure.
func (m *Module) getStatusByHostnameV2(ctx workflow.Context, scriptName, workflowName string, nodes, tags []string, lookback time.Duration, applyResets bool, pipelineScriptName, pipelineEntrypointName string) (map[string]*ScreenTestStatus, error) {
	hostnameToDatacenterNodeID, datacenterNodeIDs, err := m.resolveCurrentDatacenterNodeIDsForStatus(ctx, nodes)
	if err != nil {
		return nil, err
	}

	res, err := m.getHistoryEventsByDatacenterNodeIDsFn(ctx, history.GetHistoryEventsByDatacenterNodeIDsArgs{
		ScriptName:             scriptName,
		WorkflowName:           createEntrypointName(workflowName),
		DatacenterNodeIDs:      datacenterNodeIDs,
		Tags:                   tags,
		Lookback:               lookback,
		ApplyResets:            applyResets,
		PipelineScriptName:     pipelineScriptName,
		PipelineEntrypointName: pipelineEntrypointName,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get screen test events by datacenter_node_id: %w", err)
	}

	terminalEventTypes := []history.EventType{history.EventTypePassed, history.EventTypeFailed, history.EventTypeCanceled}

	nodeStatus := make(map[string]*ScreenTestStatus)
	for _, hostname := range nodes {
		id, ok := hostnameToDatacenterNodeID[hostname]
		if !ok {
			continue
		}
		histories := res.Statuses[id]
		if len(histories) == 0 {
			continue
		}

		numberOfRunsByEventType := make(map[string]int)
		for _, hist := range histories {
			// only include terminal event types in the count
			if slices.Contains(terminalEventTypes, hist.EventType) {
				numberOfRunsByEventType[string(hist.EventType)]++
			}
		}

		// Events from the activity are already deduped per orchestration_id and sorted
		// newest-first, so the first element is the latest and len() is the run count.
		latest := histories[0]
		nodeStatus[hostname] = &ScreenTestStatus{
			Hostname:                hostname,
			DatacenterNodeID:        id,
			ScriptName:              scriptName,
			WorkflowName:            workflowName,
			EventType:               string(latest.EventType),
			OccurredAt:              latest.OccurredAt,
			NumberOfRuns:            len(histories),
			NumberOfRunsByEventType: numberOfRunsByEventType,
		}
	}
	return nodeStatus, nil
}

func (m *Module) getStatusesByRunID(ctx workflow.Context, runID string) (map[string]*ScreenTestStatus, error) {
	res, err := m.getLatestHistoryEventsByRunFn(ctx, history.GetLatestHistoryEventsByRunArgs{
		RunID: runID,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get screen test events by run: %w", err)
	}

	statuses := make(map[string]*ScreenTestStatus, len(res.Statuses))
	for _, hostname := range workflow.DeterministicKeys(res.Statuses) {
		event := res.Statuses[hostname]
		phaseName := ""
		if event.PhaseName != nil {
			phaseName = *event.PhaseName
		}
		phaseNumber := 0
		if event.PhaseNumber != nil {
			phaseNumber = *event.PhaseNumber
		}
		statuses[hostname] = &ScreenTestStatus{
			Hostname:         hostname,
			DatacenterNodeID: ptrToString(event.DatacenterNodeID),
			WorkflowID:       event.WorkflowID,
			RunID:            event.RunID,
			PhaseName:        phaseName,
			PhaseNumber:      phaseNumber,
			WorkflowName:     strings.TrimPrefix(event.TestKind, ScreenTestEntrypointPrefix),
			EventType:        string(event.EventType),
			OccurredAt:       event.OccurredAt,
			NumberOfRuns:     1,
			NumberOfRunsByEventType: map[string]int{
				string(event.EventType): 1,
			},
		}
	}
	return statuses, nil
}

func (m *Module) getNodeLockStatus(ctx workflow.Context, nodes []string) (map[string]*ScreenTestNodeLockStatus, error) {
	logger := workflow.GetLogger(ctx)
	logger = slog.With(logger, "nodes", nodes)

	// if nothing is requested, return an empty map
	if len(nodes) == 0 {
		logger.Info("no nodes requested, returning empty map")
		return make(map[string]*ScreenTestNodeLockStatus), nil
	}

	// validate the nodes
	for _, node := range nodes {
		if node == "" {
			logger.Error("node hostname is required", "node", node)
			return nil, fmt.Errorf("node hostname is required")
		}
	}

	logger.Info("fetching locked nodes")
	lockedNodesResult, err := m.listLockedNodesFn(ctx, ListLockedNodesArgs{RequestedNodes: nodes}).Get(ctx)
	if err != nil {
		logger.Error("failed to fetch locked nodes", "error", err)
		return nil, fmt.Errorf("failed to list locked nodes: %w", err)
	}

	res := make(map[string]*ScreenTestNodeLockStatus)

	// for all locked nodes, set lock status to true
	for _, e := range lockedNodesResult.LockedNodes {
		res[e.Hostname] = &ScreenTestNodeLockStatus{
			Hostname:   e.Hostname,
			IsLocked:   true,
			WorkflowID: e.WorkflowID,
			RunID:      e.RunID,
			CreatedAt:  e.CreatedAt,
		}
	}

	// for all other nodes, set lock status to false
	for _, node := range nodes {
		if _, exists := res[node]; !exists {
			res[node] = &ScreenTestNodeLockStatus{
				Hostname: node,
				IsLocked: false,
			}
		}
	}

	return res, nil
}

func newSyncClient(config *ModuleConfig) *http.Client {
	c := &http.Client{Timeout: 30 * time.Second}
	if config.SyncNodeHealthHistoryTokenAuthEnabled {
		c.Transport = &authRoundTripper{
			rt:           http.DefaultTransport,
			tenantID:     config.SyncNodeHealthHistoryEntraTenantID,
			clientID:     config.SyncNodeHealthHistoryEntraClientID,
			clientSecret: config.SyncNodeHealthHistoryEntraClientSecret,
			apiScope:     config.SyncNodeHealthHistoryAppScope,
		}
	}
	return c
}

func newArtifactViewClient(_ *ModuleConfig) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 8,
			MaxConnsPerHost:     16,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
		},
	}
}

const (
	SyncNodeHealthHistoryScheduleID   = "schedule_screentest_sync_node_health_history"
	SyncNodeHealthHistoryWorkflowName = "screentest_sync_node_health_history"

	CleanUpNodeLocksScheduleID   = "schedule_screentest_clean_up_node_locks"
	CleanUpNodeLocksWorkflowName = "screentest_clean_up_node_locks"
)

func (m *Module) CleanUpNodeLocksWorkflow(ctx workflow.Context) error {
	_, err := m.cleanupOldNodeLocksFn(ctx, CleanupOldNodeLocksArgs{}).Get(ctx)
	return err
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	specs := []client.ScheduleOptions{{
		ID: CleanUpNodeLocksScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: m.config.NodeLockCleanupInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:       CleanUpNodeLocksScheduleID,
			Workflow: CleanUpNodeLocksWorkflowName,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts:    3,
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2,
			},
			TaskQueue: taskQueue,
		},
	}}
	if m.config.SyncNodeHealthHistoryEnabled {
		specs = append(specs, client.ScheduleOptions{
			ID: SyncNodeHealthHistoryScheduleID,
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{{Every: m.config.SyncNodeHealthHistoryInterval}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        SyncNodeHealthHistoryScheduleID,
				Workflow:  SyncNodeHealthHistoryWorkflowName,
				TaskQueue: taskQueue,
			},
		})
	}
	if m.config.ThresholdGenerationCron != "" {
		specs = append(specs, client.ScheduleOptions{
			ID: RegenerateThresholdsScheduleID,
			Spec: client.ScheduleSpec{
				CronExpressions: []string{m.config.ThresholdGenerationCron},
			},
			Action: &client.ScheduleWorkflowAction{
				ID:        RegenerateThresholdsScheduleID,
				Workflow:  RegenerateThresholdsWorkflowName,
				TaskQueue: taskQueue,
			},
		})
	}
	return specs
}

type DisabledGroupingStrategyError struct {
	keys []string
}

func (e *DisabledGroupingStrategyError) Error() string {
	return fmt.Sprintf("These grouping strategies were specified, but are disabled in this environment: [%s]", strings.Join(e.keys, ", "))
}

// checkForDisabledPhaseStrategies checks a list of FixedPhaseConfigs and rejects any phase types that are disabled in the module config
func (m *Module) checkForDisabledPhaseStrategies(phaseConfigs []FixedPhaseConfig) *DisabledGroupingStrategyError {
	disabledSet := make(map[string]struct{}, len(m.config.GroupingStrategiesDisabled))
	for _, key := range m.config.GroupingStrategiesDisabled {
		disabledSet[key] = struct{}{}
	}
	disabledButSupplied := []string{}
	for _, phase := range phaseConfigs {
		if _, disabled := disabledSet[phase.PhaseType]; disabled {
			disabledButSupplied = append(disabledButSupplied, phase.PhaseType)
		}
	}
	if len(disabledButSupplied) > 0 {
		return &DisabledGroupingStrategyError{
			keys: disabledButSupplied,
		}
	}
	return nil
}

type Validator struct {
	scriptName   string
	workflowName string
	scriptID     uuid.UUID
	launchArgs   map[string]any
	phaseConfigs []*FixedPhaseConfig
	nodeLockMode NodeLockMode
	contract     ValidatorContract

	executeCanLaunchFn temporalutil.ExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult]
}

func (v *Validator) ScriptName() string { return v.scriptName }

func (v *Validator) WorkflowName() string { return v.workflowName }

// Contract exposes the declaration resolved with this validator's script version.
func (v *Validator) Contract() ValidatorContract { return v.contract }

// DeclaredLaunchArgNames returns a stable snapshot of the arguments the
// validator accepts, so callers can reject incompatible launch plans before
// invoking its gate.
func (v *Validator) DeclaredLaunchArgNames() []string {
	return slices.Sorted(maps.Keys(v.launchArgs))
}

func newValidator(scriptName, workflowName string, options screenTestOptions, executeCanLaunchFn temporalutil.ExecuteActivityFunc[executeScreenTestCanLaunchFnArgs, executeScreenTestCanLaunchFnResult]) *Validator {
	return &Validator{
		scriptName:         scriptName,
		workflowName:       workflowName,
		scriptID:           options.ScriptID,
		launchArgs:         options.LaunchArgs,
		phaseConfigs:       options.PhaseConfigs,
		nodeLockMode:       options.NodeLockMode,
		contract:           options.Contract,
		executeCanLaunchFn: executeCanLaunchFn,
	}
}

func (v *Validator) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"script_name":    scriptrt.MakeStarValue("the script name", v.scriptName),
		"workflow_name":  scriptrt.MakeStarValue("the workflow name", v.workflowName),
		"script_id":      scriptrt.MakeStarValue("the script id", v.scriptID.String()),
		"launch_args":    scriptrt.MakeStarValue("the launch args", v.launchArgs),
		"phase_configs":  scriptrt.MakeStarValue("the phase configs", v.phaseConfigs),
		"node_lock_mode": scriptrt.MakeStarValue("the node lock mode for this validator", string(v.nodeLockMode)),
		"contract":       scriptrt.MakeStarValue("the validator's declared protocol", string(v.contract)),
		"can_launch": scriptrt.MakeStarFn(
			"Checks if the validator can be launched for a given node group",
			[]scriptrt.Param{
				{Name: "hostnames", Doc: "The list of hostnames to check if the screen test can be launched for"},
			},
			[]scriptrt.Return{
				{Name: "hostnames", Doc: "The list of hostnames that the screen test can be launched on"},
			},
			func(t *starlark.Thread, hostnames []string) ([]string, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("cannot call close from outside temporal workflow")
				}

				result, err := v.executeCanLaunchFn(ctx, executeScreenTestCanLaunchFnArgs{
					ScriptName:   v.scriptName,
					WorkflowName: v.workflowName,
					Hostnames:    hostnames,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to execute can launch fn: %w", err)
				}

				return result.Hostnames, nil
			},
		),
	}
}

type ScreenTestStatus struct {
	Hostname                string
	DatacenterNodeID        string
	ScriptName              string
	WorkflowName            string
	WorkflowID              string
	RunID                   string
	PhaseName               string
	PhaseNumber             int
	EventType               string
	OccurredAt              time.Time
	NumberOfRuns            int
	NumberOfRunsByEventType map[string]int
	// VerdictEventType/VerdictOccurredAt are the latest event of one of the
	// requested verdict_event_types, computed alongside EventType/OccurredAt
	// in the same read. Empty/zero when verdict_event_types was not set, or no
	// matching event was found.
	VerdictEventType  string
	VerdictOccurredAt time.Time
}

func (s *ScreenTestStatus) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"hostname":                     scriptrt.MakeStarValue("the hostname of the node", s.Hostname),
		"datacenter_node_id":           scriptrt.MakeStarValue("the datacenter node ID", s.DatacenterNodeID),
		"script_name":                  scriptrt.MakeStarValue("the script name", s.ScriptName),
		"workflow_name":                scriptrt.MakeStarValue("the workflow name", s.WorkflowName),
		"workflow_id":                  scriptrt.MakeStarValue("the workflow ID that produced this status", s.WorkflowID),
		"run_id":                       scriptrt.MakeStarValue("the child run ID that produced this status", s.RunID),
		"phase_name":                   scriptrt.MakeStarValue("the phase name", s.PhaseName),
		"phase_number":                 scriptrt.MakeStarValue("the 1-based phase number", s.PhaseNumber),
		"event_type":                   scriptrt.MakeStarValue("the event type", s.EventType),
		"occurred_at":                  scriptrt.MakeStarValue("the time the event occurred", s.OccurredAt),
		"number_of_runs":               scriptrt.MakeStarValue("the number of runs", s.NumberOfRuns),
		"number_of_runs_by_event_type": scriptrt.MakeStarValue("the number of runs by event type", s.NumberOfRunsByEventType),
		"verdict_event_type":           scriptrt.MakeStarValue("the latest event type among verdict_event_types, or empty if none", s.VerdictEventType),
		"verdict_occurred_at":          scriptrt.MakeStarValue("the time the verdict event occurred", s.VerdictOccurredAt),
	}
}

type ScreenTestFailureMessage struct {
	DatacenterNodeID     string
	Message              string
	EventType            string
	PhaseName            string
	PhaseNumber          int
	GroupID              string
	ChildWorkflowID      string
	ChildRunID           string
	MessageSource        string
	MessageTruncated     bool
	OriginalMessageBytes int
	OutputTruncated      bool
	OmittedMessageCount  int
}

func (r *GetFailureMessageResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"messages": scriptrt.MakeStarValue("failure details keyed by datacenter node ID", r.Messages),
		"summary":  scriptrt.MakeStarValue("run-level aggregate failure summary", r.Summary),
	}
}

func (m *ScreenTestFailureMessage) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"datacenter_node_id":     scriptrt.MakeStarValue("the datacenter node ID", m.DatacenterNodeID),
		"message":                scriptrt.MakeStarValue("the failure message", m.Message),
		"event_type":             scriptrt.MakeStarValue("the screen test event type", m.EventType),
		"phase_name":             scriptrt.MakeStarValue("the phase name", m.PhaseName),
		"phase_number":           scriptrt.MakeStarValue("the 1-based phase number", m.PhaseNumber),
		"group_id":               scriptrt.MakeStarValue("the screen test group ID", m.GroupID),
		"child_workflow_id":      scriptrt.MakeStarValue("the child workflow ID that produced this failure detail", m.ChildWorkflowID),
		"child_run_id":           scriptrt.MakeStarValue("the child run ID that produced this failure detail", m.ChildRunID),
		"message_source":         scriptrt.MakeStarValue("the source used for the failure message", m.MessageSource),
		"message_truncated":      scriptrt.MakeStarValue("whether the failure message was truncated", m.MessageTruncated),
		"original_message_bytes": scriptrt.MakeStarValue("the original message size in bytes before truncation", m.OriginalMessageBytes),
		"output_truncated":       scriptrt.MakeStarValue("whether the returned failure message map was truncated", m.OutputTruncated),
		"omitted_message_count":  scriptrt.MakeStarValue("the number of node messages omitted by the output size guard", m.OmittedMessageCount),
	}
}

type ScreenTestNodeLockStatus struct {
	Hostname   string
	IsLocked   bool
	WorkflowID string
	RunID      string
	CreatedAt  time.Time
}

func (n *ScreenTestNodeLockStatus) Attrs() scriptrt.StarDict {
	createdAt := ""
	if !n.CreatedAt.IsZero() {
		createdAt = n.CreatedAt.Format(time.RFC3339)
	}
	return scriptrt.StarDict{
		"hostname":    scriptrt.MakeStarValue("the hostname", n.Hostname),
		"is_locked":   scriptrt.MakeStarValue("whether the node is locked", n.IsLocked),
		"workflow_id": scriptrt.MakeStarValue("workflow holding the lock, empty if not locked", n.WorkflowID),
		"run_id":      scriptrt.MakeStarValue("run ID holding the lock, empty if not locked", n.RunID),
		"created_at":  scriptrt.MakeStarValue("lock row time (RFC3339), empty if not locked", createdAt),
	}
}

// filterAvailableCategories partitions categories into available and ignored based on the configured ignore-list patterns.
func (m *Module) filterAvailableCategories(categories []string) (availableCats, ignoredCats []string, err error) {
	if len(m.categoryIgnoreList) == 0 {
		return categories, nil, nil
	}
	for _, cat := range categories {
		isIgnored := false
		for _, pattern := range m.categoryIgnoreList {
			matched, matchErr := path.Match(pattern, cat)
			if matchErr != nil {
				return nil, nil, fmt.Errorf("invalid category ignore pattern %q: %w", pattern, matchErr)
			}
			if matched {
				isIgnored = true
				break
			}
		}
		if isIgnored {
			ignoredCats = append(ignoredCats, cat)
		} else {
			availableCats = append(availableCats, cat)
		}
	}
	return availableCats, ignoredCats, nil
}

// listAvailableCategories returns all noderegistry category names visible to this tenant,
// minus any categories matched by the configured ignore list. Returns (nil, nil) when
// category selection is disabled so callers can treat it as a no-op.
func (m *Module) listAvailableCategories(ctx context.Context) ([]string, error) {
	if !m.categorySelectionEnabled {
		return nil, nil
	}
	if m.nodeRegistryProvider == nil {
		return nil, fmt.Errorf("noderegistry provider is not available")
	}
	allCategories, err := m.nodeRegistryProvider.ListCategoryNamesCtx(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list category names: %w", err)
	}
	availableCats, _, err := m.filterAvailableCategories(allCategories)
	if err != nil {
		return nil, err
	}
	return availableCats, nil
}

// ptrToString collapses *string to "" for Starlark bindings — Starlark dict
// values cannot carry Go nil pointers without panicking at the scriptrt
// conversion boundary (reflect.Ptr → val.Elem() on nil).
func ptrToString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// ptrToTime collapses *time.Time to an empty string for Starlark bindings.
// Same conversion-panic guard as ptrToString — Starlark dicts cannot carry
// nil pointers, and scriptrt's toStarValue panics on reflect.Ptr.Elem() of
// a nil pointer. Returning "" (instead of a zero time.Time) keeps the
// Starlark contract: "null" semantics are conveyed by an empty value the
// PROMPT can branch on, not a sentinel timestamp the agent might misread.
func ptrToTime(t *time.Time) any {
	if t == nil {
		return ""
	}
	return *t
}

// ptrToFloat64 collapses *float64 to an empty string for Starlark bindings.
// Mirrors ptrToString / ptrToTime: nil-pointer placement in a Starlark
// dict panics in scriptrt's toStarValue (reflect.Ptr.Elem on nil). Empty
// string is the convention for "no value" so the PROMPT layer can branch
// on it without misreading a sentinel like 0.0 as "very low confidence."
func ptrToFloat64(f *float64) any {
	if f == nil {
		return ""
	}
	return *f
}

// ApplyTransitionRecords applies several batch records in list order through one activity call
func (m *Module) ApplyTransitionRecords(ctx workflow.Context, args pipeline.ApplyTransitionRecordsArgs) (*pipeline.ApplyTransitionRecordsResult, error) {
	res, err := m.applyTransitionRecordsFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("batch apply node transitions activity: %w", err)
	}
	return res, nil
}

// SendPipelineNotification raises or clears one keyed pipeline condition:
// empty hostnames clear the key without posting since the per-key dedup
// no-ops a resend; action is the operator ask the message renders, and
// domainName is set only when the group really is a domain
func (m *Module) SendPipelineNotification(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64,
	phase, condition string, hostnames []string, status, reason, action, notificationKey, group, domainName string,
) error {
	if _, err := m.sendPipelineNotificationFn(ctx, sendPipelineNotificationArgs{
		Channel:         channel,
		Status:          status,
		ScriptName:      scope.ScriptName,
		EntrypointName:  scope.EntrypointName,
		PipelineRunID:   pipelineRunID,
		Phase:           phase,
		Condition:       condition,
		Group:           group,
		NodeHostnames:   hostnames,
		Reason:          reason,
		Action:          action,
		WorkflowID:      workflow.GetInfo(ctx).WorkflowExecution.ID,
		NotificationKey: notificationKey,
		DomainName:      domainName,
	}).Get(ctx); err != nil {
		return fmt.Errorf("send pipeline notification %s: %w", notificationKey, err)
	}
	return nil
}

// SendPipelineNotifications raises or clears keyed conditions in one
// activity, so a mass failure's notices cost the tick's history one activity
// instead of one each; a failed condition is logged rather than failing the
// batch, so one bad notice never drops the rest
func (m *Module) SendPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope, pipelineRunID int64, notifications []pipeline.PipelineNotification) error {
	batch := make([]pipelineNotificationArgs, len(notifications))
	for i, notification := range notifications {
		batch[i] = pipelineNotificationArgs{
			Status:          notification.Status,
			Phase:           notification.Phase,
			NodeHostnames:   notification.Hostnames,
			Reason:          notification.Reason,
			Action:          notification.Action,
			NotificationKey: notification.NotificationKey,
			DomainName:      notification.DomainName,
			Condition:       notification.Condition,
			Group:           notification.Group,
		}
	}
	if _, err := m.sendPipelineNotificationsFn(ctx, sendPipelineNotificationsArgs{
		Channel:        channel,
		ScriptName:     scope.ScriptName,
		EntrypointName: scope.EntrypointName,
		PipelineRunID:  pipelineRunID,
		WorkflowID:     workflow.GetInfo(ctx).WorkflowExecution.ID,
		Notifications:  batch,
	}).Get(ctx); err != nil {
		return fmt.Errorf("send %d pipeline notifications: %w", len(batch), err)
	}
	return nil
}

// ListRaisedPipelineNotifications reads the channel's currently raised (not yet
// cleared) keyed pipeline conditions for the scope, in key order
func (m *Module) ListRaisedPipelineNotifications(ctx workflow.Context, channel string, scope pipeline.PipelineScope) ([]pipeline.RaisedPipelineNotification, error) {
	result, err := m.listRaisedPipelineNotificationsFn(ctx, listRaisedPipelineNotificationsArgs{
		Channel:        channel,
		ScriptName:     scope.ScriptName,
		EntrypointName: scope.EntrypointName,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("list raised pipeline notifications: %w", err)
	}
	return result.Conditions, nil
}

// GetPipelineEligibleNodesFilter reads the scope's operator-set eligible-node
// filter
func (m *Module) GetPipelineEligibleNodesFilter(ctx workflow.Context, args pipeline.GetPipelineEligibleNodesFilterArgs) (*pipeline.GetPipelineEligibleNodesFilterResult, error) {
	result, err := m.getPipelineEligibleNodesFilterFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pipeline eligible-nodes filter: %w", err)
	}
	return result, nil
}

// GetPipelineTestStatuses reads one test's latest per-node statuses for a
// registered pipeline scope, through the compact read: per-node summaries
// computed in the activity, so the payload stays bounded whatever the age
// bound. Read policy (lookback, resets) is the caller's — pipeline consumers
// pin theirs at their own seam
func (m *Module) GetPipelineTestStatuses(ctx workflow.Context, args pipeline.GetPipelineTestStatusesArgs) (*pipeline.GetPipelineTestStatusesResult, error) {
	// an empty scope would key reset epochs to nothing and silently read
	// disowned history back in
	if err := args.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("pipeline test status read: %w", err)
	}
	for _, id := range args.DatacenterNodeIDs {
		if id == "" {
			return nil, fmt.Errorf("pipeline test status read: a queried node carries no datacenter node id; refusing a producer bug")
		}
	}
	byID, err := m.getStatusByDatacenterNodeIDsCompact(ctx, args.ScriptName, args.WorkflowName, args.DatacenterNodeIDs, args.Tags, args.Lookback, args.ApplyResets, args.Scope.ScriptName, args.Scope.EntrypointName, nil, args.PhaseName)
	if err != nil {
		return nil, fmt.Errorf("read pipeline test statuses for %s/%s: %w", args.ScriptName, args.WorkflowName, err)
	}
	result := &pipeline.GetPipelineTestStatusesResult{Statuses: make([]pipeline.PipelineTestStatus, 0, len(byID))}
	for _, id := range args.DatacenterNodeIDs {
		status, ok := byID[id]
		if !ok {
			continue
		}
		result.Statuses = append(result.Statuses, pipeline.PipelineTestStatus{
			DatacenterNodeID:        id,
			EventType:               status.EventType,
			OccurredAt:              status.OccurredAt,
			NumberOfRuns:            status.NumberOfRuns,
			NumberOfRunsByEventType: status.NumberOfRunsByEventType,
		})
	}
	return result, nil
}

// GetTestRunParticipants reads every hostname one test's runs have touched
// for a scope, with reset epochs applied — the fleet-shaped evidence read: it
// can name nodes no placement still holds
func (m *Module) GetTestRunParticipants(ctx workflow.Context, args pipeline.GetPipelineRunParticipantsArgs) ([]history.RunParticipant, error) {
	// an empty scope would key reset epochs to nothing and silently read
	// disowned runs back in
	if err := args.Scope.Validate(); err != nil {
		return nil, fmt.Errorf("run participant read: %w", err)
	}
	// runs record under the normalized screen_test_ entrypoint, exactly like
	// the status reads query it; a raw workflow name here reads no runs at all
	result, err := m.getRunParticipantsFn(ctx, history.GetRunParticipantsArgs{
		ScriptName:             args.ScriptName,
		WorkflowName:           createEntrypointName(args.WorkflowName),
		Tags:                   args.Tags,
		PhaseName:              args.PhaseName,
		PipelineScriptName:     args.Scope.ScriptName,
		PipelineEntrypointName: args.Scope.EntrypointName,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get run participants for %s/%s: %w", args.ScriptName, args.WorkflowName, err)
	}
	return result.Participants, nil
}

// GetActivePipelineDomainThresholdOverrides reads one scope's active
// threshold overrides in a single snapshot, so a tick makes deterministic
// decisions from one read
func (m *Module) GetActivePipelineDomainThresholdOverrides(ctx workflow.Context, args pipeline.GetActivePipelineDomainThresholdOverridesArgs) (*pipeline.GetActivePipelineDomainThresholdOverridesResult, error) {
	result, err := m.getActivePipelineDomainThresholdOverridesFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get active pipeline threshold overrides: %w", err)
	}
	return result, nil
}

// GetNodeLastTransitions reads each node's current projection and the
// transition it points at
func (m *Module) GetNodeLastTransitions(ctx workflow.Context, args pipeline.GetNodeLastTransitionsArgs) (*pipeline.GetNodeLastTransitionsResult, error) {
	result, err := m.getNodeLastTransitionsFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get node last transitions: %w", err)
	}
	return result, nil
}

// GetLockedNodes reports which of the hostnames hold a screen-test node lock
// and the run holding each, in request order
func (m *Module) GetLockedNodes(ctx workflow.Context, hostnames []string) ([]pipeline.PipelineNodeLock, error) {
	statuses, err := m.getNodeLockStatus(ctx, hostnames)
	if err != nil {
		return nil, fmt.Errorf("get node lock statuses: %w", err)
	}
	locks := make([]pipeline.PipelineNodeLock, 0, len(hostnames))
	for _, hostname := range hostnames {
		status, ok := statuses[hostname]
		if !ok || !status.IsLocked {
			continue
		}
		locks = append(locks, pipeline.PipelineNodeLock{
			Hostname:   hostname,
			WorkflowID: status.WorkflowID,
			RunID:      status.RunID,
		})
	}
	return locks, nil
}

// MarkPipelineDomainThresholdOverridesUsed consumes threshold overrides by
// id; the consumption time is stamped here so callers cannot disagree about it
func (m *Module) MarkPipelineDomainThresholdOverridesUsed(ctx workflow.Context, scope pipeline.PipelineScope, overrideIDs []int64) error {
	if _, err := m.markPipelineDomainThresholdOverridesUsedFn(ctx, pipeline.MarkPipelineDomainThresholdOverridesUsedArgs{
		Scope:       scope,
		OverrideIDs: overrideIDs,
		UsedAt:      workflow.Now(ctx),
	}).Get(ctx); err != nil {
		return fmt.Errorf("mark pipeline threshold overrides used: %w", err)
	}
	return nil
}

// GetE2EDynamicThresholdLaunchTags returns the fully-formed hw_config:/
// sw_config: run tags the operator has set for this cluster; empty when unset
func (m *Module) GetE2EDynamicThresholdLaunchTags(ctx workflow.Context) ([]string, error) {
	result, err := m.getE2EDynamicThresholdTagsFn(ctx, getE2EDynamicThresholdTagsArgs{}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get e2e dynamic threshold tags: %w", err)
	}
	if result == nil {
		return nil, nil
	}
	return result.tags(), nil
}

// GetOrCreatePipelineRun gets or creates the pipeline run row for a scope's
// script/entrypoint identity; the star binding above and Go callers share
// one activity
func (m *Module) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.PipelineScope) (int64, error) {
	res, err := m.getOrCreatePipelineRunFn(ctx, pipeline.GetOrCreatePipelineRunActivityArgs{
		Scope: scope,
	}).Get(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get or create pipeline run: %w", err)
	}
	return res.PipelineRun.ID, nil
}

// RegisterPipeline records a tick's pipeline and spec in the pipeline registry
func (m *Module) RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error {
	// the store already prefixes its errors
	_, err := m.registerPipelineFn(ctx, args).Get(ctx)
	return err
}

// ResetPipelineTests resets the given screen tests for the given nodes in one transaction
func (m *Module) ResetPipelineTests(ctx workflow.Context, args pipeline.ResetPipelineTestsArgs) error {
	// the store already prefixes its errors
	_, err := m.resetPipelineTestsFn(ctx, args).Get(ctx)
	return err
}

// GetPipelineRetestMarks reads each node's newest reset at one phase and its newest routing out of it
func (m *Module) GetPipelineRetestMarks(ctx workflow.Context, args pipeline.GetPipelineRetestMarksArgs) (*pipeline.GetPipelineRetestMarksResult, error) {
	// the store already prefixes its errors
	return m.getPipelineRetestMarksFn(ctx, args).Get(ctx)
}

// LaunchScreenTestArgs carries the validator, cohort, and policy for one gated launch.
type LaunchScreenTestArgs struct {
	pipeline.ScreenTestLaunchOptions
	Validator              *Validator
	SieveConfig            *SieveConfig
	CustomWorkflowIDPrefix string
	RunAsync               bool
}

// LaunchScreenTest gates a test through its registered can_launch and starts
// it with its validator's registered configuration. A gate refusal is a
// verdict, not an error. MinLaunchable is the caller's policy: what a floor
// means (a whole cohort, a quorum, any one node) is not the module's to say.
// Launch arguments depend on the accepted subset, while registered arguments
// remain the authority for allowed keys and their defaults.
func (m *Module) LaunchScreenTest(ctx workflow.Context, args LaunchScreenTestArgs) (launched bool, workflowID string, launchable []string, err error) {
	validator := args.Validator
	if validator == nil {
		return false, "", nil, fmt.Errorf("launch carries no resolved validator; refusing a producer bug")
	}
	scriptName, workflowName := validator.ScriptName(), validator.WorkflowName()
	// the composed tag set is only whole here (callers each contribute a
	// part), and the store enforces these rules at run insertion — checking
	// them before the gate turns a late constraint error into a refusal that
	// names the problem while nothing has started
	if shapeErr := validateLaunchShape(args.Tags, len(args.Hostnames), args.MinLaunchable); shapeErr != nil {
		return false, "", nil, shapeErr
	}
	gate, err := m.executeScreenTestCanLaunchFn(ctx, executeScreenTestCanLaunchFnArgs{
		ScriptName:   scriptName,
		WorkflowName: workflowName,
		Hostnames:    args.Hostnames,
	}).Get(ctx)
	if err != nil {
		return false, "", nil, fmt.Errorf("execute can-launch gate for %s/%s: %w", scriptName, workflowName, err)
	}
	launchable = gate.Hostnames
	logger := workflow.GetLogger(ctx)
	if len(launchable) < args.MinLaunchable {
		logger.Info("screen test launch refused by the can_launch gate",
			"test", scriptName+"/"+workflowName,
			"min_launchable", args.MinLaunchable,
			"requested", len(args.Hostnames),
			"launchable", launchable)
		return false, "", launchable, nil
	}
	if len(launchable) < len(args.Hostnames) {
		logger.Info("screen test launching on the gate's subset",
			"test", scriptName+"/"+workflowName,
			"requested", len(args.Hostnames),
			"launchable", launchable)
	}
	var overrides map[string]any
	if args.LaunchArgsFor != nil {
		overrides, err = args.LaunchArgsFor(launchable)
		if err != nil {
			return false, "", nil, fmt.Errorf("build launch arguments for %s/%s: %w", scriptName, workflowName, err)
		}
	}
	mergedLaunchArgs, err := mergeLaunchArgs(validator.launchArgs, overrides)
	if err != nil {
		return false, "", nil, fmt.Errorf("launch %s/%s: %w", scriptName, workflowName, err)
	}
	phaseConfigs := make([]FixedPhaseConfig, 0, len(validator.phaseConfigs))
	for _, phaseConfig := range validator.phaseConfigs {
		phaseConfigs = append(phaseConfigs, *phaseConfig)
	}
	workflowID, _, err = m.startScreenTestInWorkflow(ctx, scriptName, workflowName,
		&NodeSelectionConfig{ExplicitNodes: launchable}, args.MaxParallelTests, phaseConfigs,
		args.SieveConfig, mergedLaunchArgs, args.Tags,
		screenTestWorkflowNaming{Prefix: args.CustomWorkflowIDPrefix, PipelineName: args.WorkflowIDPipelineName, PhaseName: args.PhaseName}, string(validator.nodeLockMode), args.RunAsync)
	if err != nil {
		return false, "", nil, fmt.Errorf("start %s/%s on %d launchable nodes: %w", scriptName, workflowName, len(launchable), err)
	}
	return true, workflowID, launchable, nil
}

func validateLaunchShape(tags []string, requested, minLaunchable int) error {
	if len(tags) > MaxTagsPerRun {
		return fmt.Errorf("launch composes %d run tags (%s); at most %d fit a run", len(tags), strings.Join(tags, ","), MaxTagsPerRun)
	}
	for _, tag := range tags {
		if !isTagValid(tag) {
			return fmt.Errorf("launch run tag %q must be a word or key:value using only letters, numbers, '_' '.' '-' (max %d chars)", tag, tagMaxLength)
		}
	}
	if minLaunchable < 1 || minLaunchable > requested {
		return fmt.Errorf("launch floor %d is outside 1..%d; a floor of zero would launch on nothing and one above the request can never be met", minLaunchable, requested)
	}
	return nil
}

func mergeLaunchArgs(defaults, overrides map[string]any) (map[string]any, error) {
	if len(overrides) == 0 {
		return defaults, nil
	}
	merged := maps.Clone(defaults)
	if merged == nil {
		merged = make(map[string]any, len(overrides))
	}
	for _, name := range slices.Sorted(maps.Keys(overrides)) {
		if _, declared := defaults[name]; !declared {
			return nil, fmt.Errorf("launch argument %q is not declared by the validator", name)
		}
		merged[name] = overrides[name]
	}
	return merged, nil
}

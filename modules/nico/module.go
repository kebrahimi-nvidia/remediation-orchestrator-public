// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	nicogrpc "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc"
	nicorest "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dpurecovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

type Module struct {
	tenantWorkflowExecutor *workflowexec.TenantExecutor

	readDpuRecoveryActFn  temporalutil.ExecuteActivityFunc[DpuRecoveryArgs, DpuRecoverySample]
	dpuPreservingRepairFn temporalutil.ExecuteActivityFunc[dpuPreservingRepairArgs, DpuReprovisionResult]
	config                *ModuleConfig
	activities            *activities
	// screeningReconcile is the reconciler's schedule arguments, resolved from
	// config in NewModule; nil when no screening image is configured.
	screeningReconcile *screeningOSReconcileArgs
	grpc               *nicogrpc.Module
	rest               *nicorest.Module

	// nico rest functions
	listMachinesActFn              temporalutil.ExecuteActivityFunc[ListMachinesArgs, ListMachinesResult]
	getMachineActFn                temporalutil.ExecuteActivityFunc[GetMachineArgs, GetMachineResult]
	findMachineActFn               temporalutil.ExecuteActivityFunc[FindMachineArgs, GetMachineResult]
	getDpuMachineActFn             temporalutil.ExecuteActivityFunc[GetDpuMachineArgs, GetDpuMachineResult]
	validateDpuTargetActFn         temporalutil.ExecuteActivityFunc[ValidateDpuTargetArgs, ValidateDpuTargetResult]
	healthOverrideAddRESTActFn     temporalutil.ExecuteActivityFunc[HealthOverrideAddArgs, HealthOverrideAddResult]
	healthOverrideRemoveRESTActFn  temporalutil.ExecuteActivityFunc[HealthOverrideRemoveArgs, HealthOverrideRemoveResult]
	dpuReprovisionRestartRESTFn    temporalutil.ExecuteActivityFunc[DpuReprovisionRestartArgs, DpuReprovisionRestartResult]
	dpuReprovisionActFn            temporalutil.ExecuteActivityFunc[DpuReprovisionArgs, DpuReprovisionResult]
	setMaintenanceRESTActFn        temporalutil.ExecuteActivityFunc[SetMaintenanceArgs, SetMaintenanceResult]
	powerActFn                     temporalutil.ExecuteActivityFunc[AdminPowerArgs, AdminPowerResult]
	bmcResetRESTActFn              temporalutil.ExecuteActivityFunc[BmcResetArgs, BmcResetResult]
	statusHistoryActFn             temporalutil.ExecuteActivityFunc[StatusHistoryArgs, StatusHistoryResult]
	createRepairInstanceActFn      temporalutil.ExecuteActivityFunc[CreateRepairInstanceArgs, CreateRepairInstanceResult]
	setRepairOutcomeLabelsActFn    temporalutil.ExecuteActivityFunc[SetRepairOutcomeLabelsArgs, UpdateMachineResult]
	releaseRepairInstanceActFn     temporalutil.ExecuteActivityFunc[ReleaseRepairInstanceArgs, ReleaseRepairInstanceResult]
	getInstanceActFn               temporalutil.ExecuteActivityFunc[GetInstanceArgs, GetInstanceResult]
	listOperatingSystemsActFn      temporalutil.ExecuteActivityFunc[ListOperatingSystemsArgs, ListOperatingSystemsResult]
	getSubnetActFn                 temporalutil.ExecuteActivityFunc[GetSubnetArgs, GetSubnetResult]
	getVPCActFn                    temporalutil.ExecuteActivityFunc[GetVPCArgs, GetVPCResult]
	createVPCActFn                 temporalutil.ExecuteActivityFunc[CreateVPCArgs, CreateVPCResult]
	ensureTenantOperationsVPCActFn temporalutil.ExecuteActivityFunc[EnsureTenantOperationsVPCArgs, EnsureTenantOperationsVPCResult]
	createScreeningOSActFn         temporalutil.ExecuteActivityFunc[CreateScreeningOperatingSystemArgs, CreateScreeningOperatingSystemResult]
	// listScreeningOSActFn is the list_operating_systems activity on the
	// reconciler's own timeouts; see screeningStepTimeout.
	listScreeningOSActFn              temporalutil.ExecuteActivityFunc[ListOperatingSystemsArgs, ListOperatingSystemsResult]
	fetchScreeningManifestActFn       temporalutil.ExecuteActivityFunc[fetchScreeningImageManifestArgs, ScreeningImageManifest]
	resolveMachineNetworkContextActFn temporalutil.ExecuteActivityFunc[ResolveMachineNetworkContextArgs, ResolveMachineNetworkContextResult]
	resolveBreakfixNetworkCtx         temporalutil.ExecuteActivityFunc[ResolveBreakfixNetworkContextArgs, ResolveBreakfixNetworkContextResult]
	listVPCsActFn                     temporalutil.ExecuteActivityFunc[ListVPCsArgs, ListVPCsResult]
	createVPCPeeringActFn             temporalutil.ExecuteActivityFunc[CreateVPCPeeringArgs, CreateVPCPeeringResult]
	listVPCPeeringsActFn              temporalutil.ExecuteActivityFunc[ListVPCPeeringsArgs, ListVPCPeeringsResult]
	getVPCPeeringActFn                temporalutil.ExecuteActivityFunc[GetVPCPeeringArgs, GetVPCPeeringResult]
	deleteVPCPeeringActFn             temporalutil.ExecuteActivityFunc[DeleteVPCPeeringArgs, DeleteVPCPeeringResult]
	ensureVPCPeeringActFn             temporalutil.ExecuteActivityFunc[EnsureVPCPeeringArgs, EnsureVPCPeeringResult]

	// rack functions
	listRacksActFn           temporalutil.ExecuteActivityFunc[ListRacksArgs, ListRacksResult]
	getRackActFn             temporalutil.ExecuteActivityFunc[GetRackArgs, GetRackResult]
	validateRacksActFn       temporalutil.ExecuteActivityFunc[ValidateRacksArgs, ValidateRacksResult]
	validateRackActFn        temporalutil.ExecuteActivityFunc[ValidateRackArgs, ValidateRackResult]
	firmwareUpdateRackActFn  temporalutil.ExecuteActivityFunc[FirmwareUpdateRackArgs, FirmwareUpdateRackResult]
	firmwareUpdateRacksActFn temporalutil.ExecuteActivityFunc[FirmwareUpdateRacksArgs, FirmwareUpdateRacksResult]
	powerControlRackActFn    temporalutil.ExecuteActivityFunc[PowerControlRackArgs, PowerControlRackResult]
	powerControlRacksActFn   temporalutil.ExecuteActivityFunc[PowerControlRacksArgs, PowerControlRacksResult]
	listRackTasksActFn       temporalutil.ExecuteActivityFunc[ListRackTasksArgs, ListRackTasksResult]
	getTaskActFn             temporalutil.ExecuteActivityFunc[GetTaskArgs, GetTaskResult]
	waitForTaskActFn         temporalutil.ExecuteActivityFunc[GetTaskArgs, WaitForTaskResult]

	// tray functions
	listTraysActFn           temporalutil.ExecuteActivityFunc[ListTraysArgs, ListTraysResult]
	getTrayActFn             temporalutil.ExecuteActivityFunc[GetTrayArgs, GetTrayResult]
	validateTraysActFn       temporalutil.ExecuteActivityFunc[ValidateTraysArgs, ValidateTraysResult]
	validateTrayActFn        temporalutil.ExecuteActivityFunc[ValidateTrayArgs, ValidateTrayResult]
	firmwareUpdateTrayActFn  temporalutil.ExecuteActivityFunc[FirmwareUpdateTrayArgs, FirmwareUpdateTrayResult]
	firmwareUpdateTraysActFn temporalutil.ExecuteActivityFunc[FirmwareUpdateTraysArgs, FirmwareUpdateTraysResult]
	powerControlTrayActFn    temporalutil.ExecuteActivityFunc[PowerControlTrayArgs, PowerControlTrayResult]
	powerControlTraysActFn   temporalutil.ExecuteActivityFunc[PowerControlTraysArgs, PowerControlTraysResult]

	// task run functions
	listTaskRunsActFn       temporalutil.ExecuteActivityFunc[ListTaskRunsArgs, ListTaskRunsResult]
	getTaskRunActFn         temporalutil.ExecuteActivityFunc[GetTaskRunArgs, GetTaskRunResult]
	createTaskRunActFn      temporalutil.ExecuteActivityFunc[CreateTaskRunArgs, CreateTaskRunResult]
	pauseTaskRunActFn       temporalutil.ExecuteActivityFunc[TaskRunRefArgs, PauseTaskRunResult]
	resumeTaskRunActFn      temporalutil.ExecuteActivityFunc[TaskRunRefArgs, ResumeTaskRunResult]
	advanceTaskRunActFn     temporalutil.ExecuteActivityFunc[TaskRunRefArgs, AdvanceTaskRunResult]
	cancelTaskRunActFn      temporalutil.ExecuteActivityFunc[TaskRunRefArgs, CancelTaskRunResult]
	waitForTaskRunActFn     temporalutil.ExecuteActivityFunc[WaitForTaskRunArgs, WaitForTaskRunResult]
	listTaskRunTargetsActFn temporalutil.ExecuteActivityFunc[ListTaskRunTargetsArgs, ListTaskRunTargetsResult]

	// health report functions
	machineHealthReportsActFn temporalutil.ExecuteActivityFunc[MachineHealthReportsArgs, MachineHealthReportsResult]

	startMachineValidationActFn    temporalutil.ExecuteActivityFunc[machineValidationArgs, map[string]any]
	listMachineValidationRunsActFn temporalutil.ExecuteActivityFunc[machineValidationArgs, []map[string]any]

	// ssh functions; registerSSHActivities says why the CA-key activity has no
	// Starlark binding.
	fetchSSHUserCAPublicKeyActFn temporalutil.ExecuteActivityFunc[FetchSSHUserCAPublicKeyArgs, FetchSSHUserCAPublicKeyResult]
	sshBashActFn                 temporalutil.ExecuteActivityFunc[SSHBashArgs, SSHBashResult]
	cancelSSHBashActFn           temporalutil.ExecuteActivityFunc[CancelSSHBashArgs, CancelSSHBashResult]

	dpuPowerActFn temporalutil.ExecuteActivityFunc[DpuPowerArgs, DpuPowerResult]
}

type moduleOptions struct {
	tenantWorkflowExecutor *workflowexec.TenantExecutor

	callHomeDispatcher CallHomeDispatcher
}

// ModuleOption supplies process infrastructure that is intentionally absent
// from tenant TOML configuration.
type ModuleOption func(*moduleOptions)

// WithTenantWorkflowExecutor supplies startup tenant policy for recovery children;
// tenant TOML cannot replace their parent's execution identity.
func WithTenantWorkflowExecutor(executor *workflowexec.TenantExecutor) ModuleOption {
	return func(options *moduleOptions) { options.tenantWorkflowExecutor = executor }
}

// WithCallHomeDispatcher routes Agent call-home data halls through dispatcher.
func WithCallHomeDispatcher(dispatcher CallHomeDispatcher) ModuleOption {
	return func(options *moduleOptions) {
		options.callHomeDispatcher = dispatcher
	}
}

// WithCallHomeBindingsOnly permits metadata-only module construction without
// process networking. Any accidental request returns an explicit error.
func WithCallHomeBindingsOnly() ModuleOption {
	return func(options *moduleOptions) {
		options.callHomeDispatcher = unavailableCallHomeDispatcher{}
	}
}

func NewModule(cfg *ModuleConfig, w worker.Worker, opts ...ModuleOption) (*Module, error) {
	if cfg == nil {
		return nil, fmt.Errorf("nico module: nil config")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("nico module: %w", err)
	}
	options := moduleOptions{}
	for _, option := range opts {
		option(&options)
	}
	var err error
	m := &Module{
		config:                 cfg,
		tenantWorkflowExecutor: options.tenantWorkflowExecutor,
		screeningReconcile:     cfg.screeningReconcileArgs(),
	}

	if w == nil {
		return nil, fmt.Errorf("nico module: nil worker")
	}

	m.activities, err = newActivities(cfg, options.callHomeDispatcher)
	if err != nil {
		return nil, fmt.Errorf("nico module: %w", err)
	}

	for _, dh := range cfg.DataHalls {
		if dh.restEnabled() && m.rest == nil {
			m.rest, err = nicorest.NewModule(w, m.activities.resolveRESTClient, m.routeDataHall)
			if err != nil {
				return nil, fmt.Errorf("nico module: rest: %w", err)
			}
		}
		if dh.grpcEnabled() && m.grpc == nil {
			m.grpc, err = nicogrpc.NewModule(
				w, m.activities.resolveGRPCClient, m.routeDataHall, nicogrpc.WithRequestTimeout(cfg.requestTimeout()),
			)
			if err != nil {
				return nil, fmt.Errorf("nico module: grpc: %w", err)
			}
		}
	}

	const moduleName = "nico"
	m.listMachinesActFn = temporalutil.RegisterActivity(
		w, moduleName, "list_machines",
		m.activities.ListMachinesActivity, temporalutil.DefaultFastTimeout,
	)
	m.getMachineActFn = temporalutil.RegisterActivity(
		w, moduleName, "get_machine",
		m.activities.GetMachineActivity, temporalutil.DefaultFastTimeout,
	)
	m.findMachineActFn = temporalutil.RegisterActivity(
		w, moduleName, "find_machine",
		m.activities.FindMachineActivity, temporalutil.DefaultFastTimeout,
	)
	m.registerDpuSafetyActivities(w, moduleName)
	m.registerDpuRecoveryActivity(w, moduleName)
	m.registerDpuPowerActivity(w, moduleName)
	m.registerDpuPreservingRepair(w, moduleName)
	m.healthOverrideAddRESTActFn = temporalutil.RegisterActivity(
		w, moduleName, "health_override_add",
		m.activities.HealthOverrideAddRESTActivity, temporalutil.DefaultFastTimeout,
	)
	m.healthOverrideRemoveRESTActFn = temporalutil.RegisterActivity(
		w, moduleName, "health_override_remove",
		m.activities.HealthOverrideRemoveRESTActivity, temporalutil.DefaultFastTimeout,
	)
	m.powerActFn = temporalutil.RegisterActivity(
		w, moduleName, "power",
		m.activities.PowerActivity, temporalutil.DefaultFastTimeout,
	)
	m.bmcResetRESTActFn = temporalutil.RegisterActivity(
		w, moduleName, "bmc_reset",
		m.activities.BmcResetRESTActivity, temporalutil.DefaultFastTimeout,
	)
	m.dpuReprovisionRestartRESTFn = temporalutil.RegisterActivity(
		w, moduleName, "dpu_reprovision_restart",
		m.activities.DpuReprovisionRestartRESTActivity, temporalutil.DefaultFastTimeout,
	)
	m.setMaintenanceRESTActFn = temporalutil.RegisterActivity(
		w, moduleName, "set_maintenance",
		m.activities.SetMaintenanceRESTActivity, temporalutil.DefaultFastTimeout,
	)
	m.statusHistoryActFn = temporalutil.RegisterActivity(
		w, moduleName, "status_history",
		m.activities.StatusHistoryActivity, temporalutil.DefaultFastTimeout,
	)
	m.registerRepairActivities(w)
	m.registerNetworkActivities(w)
	m.registerScreeningOperatingSystemActivities(w, moduleName)
	m.registerScreeningManifestActivities(w, moduleName)
	w.RegisterWorkflow(screeningOSReconcilerWorkflowName, m.reconcileScreeningOperatingSystems)
	m.registerDpuFirmwareActivities(w, moduleName)
	m.registerRackActivities(w, moduleName)
	m.registerTrayActivities(w, moduleName)
	m.registerTaskRunActivities(w, moduleName)
	m.registerHealthReportActivities(w, moduleName)
	m.registerMachineValidationActivities(w, moduleName)
	m.registerSSHActivities(w, moduleName)
	m.registerOperatingSystemActivities(w, moduleName)
	m.listScreeningOSActFn = temporalutil.NewExecuteActivityFunc(moduleName, "list_operating_systems", m.activities.listOperatingSystemsActivity, screeningStepTimeout)
	return m, nil
}

func (m *Module) Close() error {
	var errs []error
	if m.activities == nil {
		return errors.Join(errs...)
	}
	for i := range m.activities.halls {
		if err := m.activities.halls[i].admin.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *Module) Doc() string {
	clusters := make([]string, len(m.config.DataHalls))
	for i, dh := range m.config.DataHalls {
		clusters[i] = dh.Cluster
	}
	doc := fmt.Sprintf("Maestro client for NICo data halls [%s]. "+
		"NICo (NVIDIA Infrastructure Controller) manages compute hosts, DPUs, firmware, and multi-tenant networking.",
		strings.Join(clusters, ", "))
	if m.grpc != nil {
		doc += " Generated gRPC bindings are available under nico.grpc."
	}
	if m.rest != nil {
		doc += " Generated REST bindings are available under nico.rest."
	}
	return doc
}

func (m *Module) StarTypes() []scriptrt.StarType {
	types := []scriptrt.StarType{
		scriptrt.MakeStarType("Read-only identity and configured API capabilities of a NICo data hall.", &DataHallContext{}),
		scriptrt.MakeStarType("A NICo machine", &Machine{}),
		scriptrt.MakeStarType("Attached tenant instance on a NICo machine", &Instance{}),
		scriptrt.MakeStarType("Health block (.source + .alerts) for a NICo machine", &Health{}),
		scriptrt.MakeStarType("A single NICo health alert", &Alert{}),
		scriptrt.MakeStarType("A NICo machine capability (e.g. {type:'GPU', count:8})", &Capability{}),
		scriptrt.MakeStarType("Result of nico.list_machines()", &ListMachinesResult{}),
		scriptrt.MakeStarType("Result of nico.get_machine()", &GetMachineResult{}),
		scriptrt.MakeStarType("Result of nico.power()", &AdminPowerResult{}),
		scriptrt.MakeStarType("Result of nico.health_override_add()", &HealthOverrideAddResult{}),
		scriptrt.MakeStarType("Result of nico.health_override_remove()", &HealthOverrideRemoveResult{}),
		scriptrt.MakeStarType("Result of nico.dpu_reprovision_restart()", &DpuReprovisionRestartResult{}),
		scriptrt.MakeStarType("Result of nico.bmc_reset()", &BmcResetResult{}),
		scriptrt.MakeStarType("Result of nico.set_maintenance()/nico.clear_maintenance()", &SetMaintenanceResult{}),
		scriptrt.MakeStarType("Result of nico.status_history()", &StatusHistoryResult{}),
		scriptrt.MakeStarType("A single status transition entry", &StatusEntry{}),
		scriptrt.MakeStarType("Result of nico.create_repair_instance()", &CreateRepairInstanceResult{}),
		scriptrt.MakeStarType("Result of nico.set_repair_outcome_labels()", &UpdateMachineResult{}),
		scriptrt.MakeStarType("Result of nico.release_repair_instance()", &ReleaseRepairInstanceResult{}),
		scriptrt.MakeStarType("Accepted NICo DPU reprovisioning request", &DpuReprovisionResult{}),
		scriptrt.MakeStarType("Reviewed assigned-Instance preservation contract", &DpuPreservationContract{}),
	}
	types = append(types, dpuSafetyStarTypes()...)
	types = append(types, scriptrt.MakeStarType("Explicit DPU recovery policy", &DpuRecoveryPolicy{}), scriptrt.MakeStarType("Verified DPU recovery or escalation", &dpurecovery.Result{}))
	types = append(types, scriptrt.MakeStarType("Accepted NICo DPU power request", &DpuPowerResult{}))
	types = append(types, m.networkStarTypes()...)
	types = append(types, rackStarTypes()...)
	types = append(types, trayStarTypes()...)
	types = append(types, taskRunStarTypes()...)
	types = append(types, healthReportStarTypes()...)
	types = append(types, operatingSystemStarTypes()...)
	types = append(types, sshStarTypes()...)
	if m.grpc != nil || m.rest != nil {
		types = append(types, common.StarlarkRetryPolicyType())
	}
	if m.grpc != nil {
		types = append(types, scriptrt.MakeStarType(m.grpc.Doc(), m.grpc))
		types = append(types, m.grpc.StarTypes()...)
	}
	if m.rest != nil {
		types = append(types, scriptrt.MakeStarTypeWithName(m.rest.Doc(), m.rest, "nico.rest"))
		types = append(types, m.rest.StarTypes()...)
	}
	return types
}

func (m *Module) ToStarDict(s *scriptrt.Session, l *slog.Logger) scriptrt.StarDict {
	dict := scriptrt.StarDict{
		"get_data_hall_contexts": scriptrt.MakeStarFn(
			"Return read-only contexts for configured data halls in configuration order. API flags describe configured routes, not live health. The preferred API is REST when enabled, otherwise gRPC. No NICo request is made.",
			nil,
			[]scriptrt.Return{{Name: "data_halls", Doc: "Configured data-hall contexts."}},
			m.getDataHallContexts,
		),
		"list_machines": scriptrt.MakeStarFn(
			"List the machines of one data hall, optionally filtered to one NICo site. "+
				"Each machine includes a .data_hall field identifying its source.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "Optional NICo site UUID forwarded as the siteId filter.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "ListMachinesResult with .success, .machines, .count."},
			},
			func(ctx workflow.Context, dataHall, siteID string) (*ListMachinesResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.listMachinesActFn(ctx, ListMachinesArgs{DataHall: dataHall, SiteID: siteID}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("list_machines activity failed: %w", err)
				}
				return result, nil
			},
		),
		"get_machine": scriptrt.MakeStarFn(
			"Retrieve a single machine by ID from one data hall.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id (the long fm... id)."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "GetMachineResult with .success, .cluster, .machine."},
			},
			func(ctx workflow.Context, dataHall, machineID string) (*GetMachineResult, error) {
				return m.GetMachine(ctx, GetMachineArgs{MachineID: machineID, DataHall: dataHall})
			},
		),
		"health_override_add": scriptrt.MakeStarFn(
			"Insert a health report override on a NICo machine via the REST admin surface "+
				"(PUT .../machine/{id}/health-report). Uses the SSA bearer-token REST client, "+
				"avoiding the admin gRPC mTLS/CA path.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
				{Name: "template", Doc: "Override template name (supported: \"host-update\", \"request-repair\")."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "HealthOverrideAddResult with .success, .error, .cluster, .machine_id, .template."},
			},
			func(ctx workflow.Context, dataHall, machineID, template string) (*HealthOverrideAddResult, error) {
				return m.HealthOverrideAdd(ctx, HealthOverrideAddArgs{MachineID: machineID, Template: template, DataHall: dataHall})
			},
		),
		"health_override_remove": scriptrt.MakeStarFn(
			"Remove a health report override from a NICo machine via the REST admin surface "+
				"(DELETE .../machine/{id}/health-report/{source}). Uses the SSA bearer-token REST client, "+
				"avoiding the admin gRPC mTLS/CA path.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
				{Name: "template", Doc: "Override template name to remove (supported: \"host-update\", \"request-repair\")."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "HealthOverrideRemoveResult with .success, .error, .cluster, .machine_id, .template."},
			},
			func(ctx workflow.Context, dataHall, machineID, template string) (*HealthOverrideRemoveResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.healthOverrideRemoveRESTActFn(ctx, HealthOverrideRemoveArgs{MachineID: machineID, Template: template, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("health_override_remove_rest activity failed: %w", err)
				}
				return result, nil
			},
		),
		"set_maintenance": scriptrt.MakeStarFn(
			"Put a NICo machine into maintenance mode via the REST lifecycle surface "+
				"(PATCH .../machine/{id} with setMaintenanceMode=true). Unlike a raw health "+
				"override, this excludes the host from state-machine SLA tracking, suppresses "+
				"external alerting, and blocks new instance assignment. Uses the SSA bearer-token "+
				"REST client. Note: maintenance does NOT stop NICo firmware/lifecycle work on the host.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
				{Name: "message", Doc: "Maintenance reason (5-256 chars, typically a ticket URL). Required."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "SetMaintenanceResult with .success, .error, .cluster, .machine_id, .enabled, .message."},
			},
			func(ctx workflow.Context, dataHall, machineID, message string) (*SetMaintenanceResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.setMaintenanceRESTActFn(ctx, SetMaintenanceArgs{MachineID: machineID, Enable: true, Message: message, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("set_maintenance activity failed: %w", err)
				}
				return result, nil
			},
		),
		"clear_maintenance": scriptrt.MakeStarFn(
			"Take a NICo machine out of maintenance mode via the REST lifecycle surface "+
				"(PATCH .../machine/{id} with setMaintenanceMode=false). Returns the host to normal "+
				"operation so it can be allocated again and rejoins SLA tracking. Uses the SSA "+
				"bearer-token REST client.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "SetMaintenanceResult with .success, .error, .cluster, .machine_id, .enabled."},
			},
			func(ctx workflow.Context, dataHall, machineID string) (*SetMaintenanceResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.setMaintenanceRESTActFn(ctx, SetMaintenanceArgs{MachineID: machineID, Enable: false, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("clear_maintenance activity failed: %w", err)
				}
				return result, nil
			},
		),
		"dpu_reprovision_restart": scriptrt.MakeStarFn(
			"Trigger a DPU reprovisioning restart on a NICo machine via the REST admin surface "+
				"(PATCH .../machine/{id}/dpu/reprovision, mode=Restart). Uses the SSA bearer-token "+
				"REST client. Requires enable_dpu_remediation and a verified host-to-DPU relation. "+
				"Attached hosts are rejected because the REST endpoint cannot enforce the expected instance identity atomically.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "host_machine_id", Doc: "NICo host machine ID."},
				{Name: "dpu_machine_id", Doc: "NICo DPU machine ID attached to that host."},
				{Name: "site_id", Doc: "Expected site UUID; omit to use the host record's site.", Optional: true, Default: ""},
				{Name: "expected_instance_id", Doc: "Reserved for target validation; attached hosts are rejected by this operation.", Optional: true, Default: ""},
				{Name: "expected_tenant_id", Doc: "Reserved for target validation; attached hosts are rejected by this operation.", Optional: true, Default: ""},
				{Name: "acknowledge_attached_instance", Doc: "Reserved for target validation; attached hosts are rejected by this operation.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "DpuReprovisionRestartResult with .success, .error, .cluster, .machine_id."},
			},
			func(ctx workflow.Context, dataHall, hostMachineID, dpuMachineID, siteID, expectedInstanceID, expectedTenantID string, acknowledgeAttachedInstance bool) (*DpuReprovisionRestartResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.dpuReprovisionRestartRESTFn(ctx, DpuReprovisionRestartArgs{
					MachineID: hostMachineID, DpuMachineID: dpuMachineID, SiteID: siteID,
					ExpectedInstanceID: expectedInstanceID, ExpectedTenantID: expectedTenantID,
					AcknowledgeAttachedInstance: acknowledgeAttachedInstance, DataHall: dataHall,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("dpu_reprovision_restart_rest activity failed: %w", err)
				}
				return result, nil
			},
		),
		"power": scriptrt.MakeStarFn(
			"Send a Redfish power action to a NICo machine via the REST admin surface "+
				"(PATCH .../machine/{id}/power). Uses the SSA bearer-token REST client, "+
				"avoiding the admin gRPC mTLS/CA path. By default, NICo rejects the action "+
				"when the machine has an attached tenant instance. Set acknowledge_attached_instance=true "+
				"only after the workflow has explicitly approved disrupting that instance. "+
				"Supported actions: On, GracefulShutdown, ForceOff, GracefulRestart, ForceRestart, ACPowercycle.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
				{Name: "action", Doc: "Power action: On, GracefulShutdown, ForceOff, GracefulRestart, ForceRestart, ACPowercycle."},
				{Name: "acknowledge_attached_instance", Doc: "Explicitly allow the power action when a tenant instance is attached. Defaults to false so NICo enforces its workload-protection gate.", Optional: true, Default: false},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "AdminPowerResult with .success, .error, .cluster, .machine_id, .action."},
			},
			func(ctx workflow.Context, dataHall, machineID, action string, acknowledgeAttachedInstance bool) (*AdminPowerResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.powerActFn(ctx, AdminPowerArgs{
					MachineID:                   machineID,
					Action:                      action,
					DataHall:                    dataHall,
					AcknowledgeAttachedInstance: acknowledgeAttachedInstance,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("power activity failed: %w", err)
				}
				return result, nil
			},
		),
		"bmc_reset": scriptrt.MakeStarFn(
			"Reset the BMC (Baseboard Management Controller) on a NICo machine via the REST admin "+
				"surface (PATCH .../machine/{id}/bmc/reset). Uses the SSA bearer-token REST client, "+
				"avoiding the admin gRPC mTLS/CA path.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "BmcResetResult with .success, .error, .cluster, .machine_id."},
			},
			func(ctx workflow.Context, dataHall, machineID string) (*BmcResetResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.bmcResetRESTActFn(ctx, BmcResetArgs{MachineID: machineID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("bmc_reset_rest activity failed: %w", err)
				}
				return result, nil
			},
		),
		"status_history": scriptrt.MakeStarFn(
			"Fetch time-ordered state transitions for a NICo machine.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine id."},
				{Name: "limit", Doc: "Maximum number of status entries to return."},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "StatusHistoryResult with .success, .cluster, .machine_id, .entries, .count."},
			},
			func(ctx workflow.Context, dataHall, machineID string, limit int) (*StatusHistoryResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.statusHistoryActFn(ctx, StatusHistoryArgs{MachineID: machineID, Limit: limit, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("status_history activity failed: %w", err)
				}
				return result, nil
			},
		),
		"create_repair_instance": scriptrt.MakeStarFn(
			"Create a repair instance on a NICo machine from an operating system definition or an inline iPXE script.",
			[]scriptrt.Param{{Name: "data_hall", Doc: dataHallParamDoc}, {Name: "machine_id", Doc: "NICo machine ID."}, {Name: "tenant_id", Doc: "Repair tenant ID."}, {Name: "vpc_id", Doc: "Repair VPC ID."}, {Name: "operating_system_id", Doc: "Repair operating system ID; pass an empty string when using ipxe_script."}, {Name: "subnet_id", Doc: "Repair subnet ID; mutually exclusive with vpc_prefix_id.", Optional: true, Default: ""}, {Name: "vpc_prefix_id", Doc: "Repair VPC prefix ID; mutually exclusive with subnet_id.", Optional: true, Default: ""}, {Name: "labels", Doc: "Optional instance labels.", Optional: true, Default: map[string]string{}}, {Name: "ipxe_script", Doc: "Inline iPXE script to boot instead of an operating system definition; mutually exclusive with operating_system_id.", Optional: true, Default: ""}},
			[]scriptrt.Return{{Name: "result", Doc: "CreateRepairInstanceResult with the created instance."}},
			func(ctx workflow.Context, dataHall, machineID, tenantID, vpcID, operatingSystemID, subnetID, vpcPrefixID string, labels map[string]string, ipxeScript string) (*CreateRepairInstanceResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.createRepairInstanceActFn(ctx, CreateRepairInstanceArgs{MachineID: machineID, TenantID: tenantID, VPCID: vpcID, OperatingSystemID: operatingSystemID, IPXEScript: ipxeScript, SubnetID: subnetID, VPCPrefixID: vpcPrefixID, Labels: labels, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("create_repair_instance activity failed: %w", err)
				}
				return result, nil
			},
		),
		"set_repair_outcome_labels": scriptrt.MakeStarFn(
			"Set repair outcome labels on a NICo machine.",
			[]scriptrt.Param{{Name: "data_hall", Doc: dataHallParamDoc}, {Name: "machine_id", Doc: "NICo machine ID."}, {Name: "labels", Doc: "Repair outcome labels to set."}},
			[]scriptrt.Return{{Name: "result", Doc: "UpdateMachineResult with the updated machine."}},
			func(ctx workflow.Context, dataHall, machineID string, labels map[string]string) (*UpdateMachineResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.setRepairOutcomeLabelsActFn(ctx, SetRepairOutcomeLabelsArgs{MachineID: machineID, Labels: labels, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("set_repair_outcome_labels activity failed: %w", err)
				}
				return result, nil
			},
		),
		"release_repair_instance": scriptrt.MakeStarFn(
			"Release a NICo repair instance.",
			[]scriptrt.Param{{Name: "data_hall", Doc: dataHallParamDoc}, {Name: "repair_instance_id", Doc: "NICo repair instance ID."}},
			[]scriptrt.Return{{Name: "result", Doc: "ReleaseRepairInstanceResult confirming the release."}},
			func(ctx workflow.Context, dataHall, instanceID string) (*ReleaseRepairInstanceResult, error) {
				return m.ReleaseRepairInstance(ctx, ReleaseRepairInstanceArgs{InstanceID: instanceID, DataHall: dataHall})
			},
		),
	}
	networkDict := m.networkStarDict()
	for _, name := range []string{
		"INSTANCE_STATUS_READY",
		"get_instance",
		"get_subnet",
		"get_vpc",
		"create_vpc",
		"ensure_tenant_operations_vpc",
		"ensure_dynamic_breakfix_peering",
		"resolve_machine_network_context",
		"resolve_breakfix_network_context",
		"list_vpcs",
		"create_vpc_peering",
		"list_vpc_peerings",
		"get_vpc_peering",
		"delete_vpc_peering",
		"ensure_vpc_peering",
	} {
		dict[name] = networkDict[name]
	}
	m.addDpuSafetyBindings(dict)
	m.addDpuRecoveryBindings(dict)
	m.addDpuPowerBinding(dict)
	m.addDpuPreservingRepairBindings(dict)
	m.addRackBindings(dict)
	m.addTrayBindings(dict)
	m.addTaskRunBindings(dict)
	m.addHealthReportBindings(dict)
	m.addMachineValidationBindings(dict)
	m.addOperatingSystemBindings(dict)
	m.addDpuFirmwareBindings(dict)
	m.addSSHBindings(dict)
	if m.grpc != nil {
		dict["grpc"] = scriptrt.MakeStarValue(m.grpc.Doc(), m.grpc)
	}
	if m.rest != nil {
		dict["rest"] = scriptrt.MakeStarValue(m.rest.Doc(), m.rest)
	}
	return dict
}

// ListInstancesCtx lists the instances in dataHall, optionally filtered by
// status. It does live NICo I/O, so it must not be called from workflow code.
func (m *Module) ListInstancesCtx(ctx context.Context, dataHall, status string) ([]*Instance, error) {
	instances, err := m.activities.listInstances(ctx, dataHall, status)
	if err != nil {
		return nil, classifyNICoActivityError(err)
	}
	return instances, nil
}

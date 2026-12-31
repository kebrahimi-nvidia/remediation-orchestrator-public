// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	tenantOperationsVPCReadyInactivityTimeout = 30 * time.Minute
	tenantOperationsVPCReadyPollInterval      = 30 * time.Second
	tenantOperationsVPCReadyStatus            = "Ready"
)

func (m *Module) registerNetworkActivities(w worker.Worker) {
	const moduleName = "nico"
	m.getInstanceActFn = temporalutil.RegisterActivity(
		w, moduleName, "get_instance",
		m.activities.GetInstanceActivity, temporalutil.DefaultFastTimeout,
	)
	m.getSubnetActFn = temporalutil.RegisterActivity(
		w, moduleName, "get_subnet",
		m.activities.GetSubnetActivity, temporalutil.DefaultFastTimeout,
	)
	m.getVPCActFn = temporalutil.RegisterActivity(
		w, moduleName, "get_vpc",
		m.activities.GetVPCActivity, temporalutil.DefaultFastTimeout,
	)
	m.createVPCActFn = temporalutil.RegisterActivity(
		w, moduleName, "create_vpc",
		m.activities.CreateVPCActivity, temporalutil.DefaultFastTimeout,
		temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
	)
	m.ensureTenantOperationsVPCActFn = temporalutil.RegisterActivity(
		w, moduleName, "ensure_tenant_operations_vpc",
		m.activities.EnsureTenantOperationsVPCActivity, temporalutil.DefaultFastTimeout,
	)
	m.resolveMachineNetworkContextActFn = temporalutil.RegisterActivity(
		w, moduleName, "resolve_machine_network_context",
		m.activities.ResolveMachineNetworkContextActivity, temporalutil.DefaultFastTimeout,
	)
	m.resolveBreakfixNetworkCtx = temporalutil.RegisterActivity(
		w, moduleName, "resolve_breakfix_network_context",
		m.activities.ResolveBreakfixNetworkContextActivity, temporalutil.DefaultFastTimeout,
	)
	m.listVPCsActFn = temporalutil.RegisterActivity(
		w, moduleName, "list_vpcs",
		m.activities.ListVPCsActivity, temporalutil.DefaultFastTimeout,
	)
	m.createVPCPeeringActFn = temporalutil.RegisterActivity(
		w, moduleName, "create_vpc_peering",
		m.activities.CreateVPCPeeringActivity, temporalutil.DefaultFastTimeout,
		temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
	)
	m.listVPCPeeringsActFn = temporalutil.RegisterActivity(
		w, moduleName, "list_vpc_peerings",
		m.activities.ListVPCPeeringsActivity, temporalutil.DefaultFastTimeout,
	)
	m.getVPCPeeringActFn = temporalutil.RegisterActivity(
		w, moduleName, "get_vpc_peering",
		m.activities.GetVPCPeeringActivity, temporalutil.DefaultFastTimeout,
	)
	m.deleteVPCPeeringActFn = temporalutil.RegisterActivity(
		w, moduleName, "delete_vpc_peering",
		m.activities.DeleteVPCPeeringActivity, temporalutil.DefaultFastTimeout,
	)
	m.ensureVPCPeeringActFn = temporalutil.RegisterActivity(
		w, moduleName, "ensure_vpc_peering",
		m.activities.EnsureVPCPeeringActivity, temporalutil.DefaultSlowTimeout,
		temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
	)
}

func (m *Module) networkStarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A NICo instance network interface", &InstanceInterface{}),
		scriptrt.MakeStarType("A NICo subnet", &Subnet{}),
		scriptrt.MakeStarType("A NICo VPC", &VPC{}),
		scriptrt.MakeStarType("A NICo VPC peering", &VPCPeering{}),
		scriptrt.MakeStarType("Result of nico.get_instance()", &GetInstanceResult{}),
		scriptrt.MakeStarType("Result of nico.get_subnet()", &GetSubnetResult{}),
		scriptrt.MakeStarType("Result of nico.get_vpc()", &GetVPCResult{}),
		scriptrt.MakeStarType("Result of nico.create_vpc()", &CreateVPCResult{}),
		scriptrt.MakeStarType("Result of nico.ensure_tenant_operations_vpc()", &EnsureTenantOperationsVPCResult{}),
		scriptrt.MakeStarType("Result of nico.ensure_dynamic_breakfix_peering()", &EnsureDynamicBreakfixPeeringResult{}),
		scriptrt.MakeStarType("Resolved machine network context", &MachineNetworkContext{}),
		scriptrt.MakeStarType("Result of nico.resolve_machine_network_context()", &ResolveMachineNetworkContextResult{}),
		scriptrt.MakeStarType("Resolved break-fix network context", &BreakfixNetworkContext{}),
		scriptrt.MakeStarType("Result of nico.resolve_breakfix_network_context()", &ResolveBreakfixNetworkContextResult{}),
		scriptrt.MakeStarType("Result of nico.list_vpcs()", &ListVPCsResult{}),
		scriptrt.MakeStarType("Result of nico.create_vpc_peering()", &CreateVPCPeeringResult{}),
		scriptrt.MakeStarType("Result of nico.list_vpc_peerings()", &ListVPCPeeringsResult{}),
		scriptrt.MakeStarType("Result of nico.get_vpc_peering()", &GetVPCPeeringResult{}),
		scriptrt.MakeStarType("Result of nico.delete_vpc_peering()", &DeleteVPCPeeringResult{}),
		scriptrt.MakeStarType("Result of nico.ensure_vpc_peering()", &EnsureVPCPeeringResult{}),
	}
}

func (m *Module) networkStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"INSTANCE_STATUS_READY": scriptrt.MakeStarValue(
			"NICo instance status Ready. If the instance was created with phone home enabled, Ready also means cloud-init has run.", InstanceStatusReady),
		"get_instance": scriptrt.MakeStarFn(
			"Retrieve a NICo tenant instance by ID.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "instance_id", Doc: "NICo instance UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "GetInstanceResult with the instance and source data hall."}},
			func(ctx workflow.Context, dataHall, instanceID string) (*GetInstanceResult, error) {
				return m.GetInstance(ctx, GetInstanceArgs{InstanceID: instanceID, DataHall: dataHall})
			},
		),
		"get_subnet": scriptrt.MakeStarFn(
			"Retrieve a NICo subnet by ID.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "subnet_id", Doc: "NICo subnet UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "GetSubnetResult with the subnet and source data hall."}},
			func(ctx workflow.Context, dataHall, subnetID string) (*GetSubnetResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.getSubnetActFn(ctx, GetSubnetArgs{SubnetID: subnetID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("get_subnet activity failed: %w", err)
				}
				return result, nil
			},
		),
		"get_vpc": scriptrt.MakeStarFn(
			"Retrieve a NICo VPC by ID.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "vpc_id", Doc: "NICo VPC UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "GetVPCResult with the VPC and source data hall."}},
			func(ctx workflow.Context, dataHall, vpcID string) (*GetVPCResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.getVPCActFn(ctx, GetVPCArgs{VPCID: vpcID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("get_vpc activity failed: %w", err)
				}
				return result, nil
			},
		),
		"create_vpc": scriptrt.MakeStarFn(
			"Create a NICo VPC through the named data hall. Reconcile by VPC ID before retrying an uncertain create.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "name", Doc: "NICo VPC name."},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
				{Name: "vpc_id", Doc: "Optional caller-supplied VPC UUID.", Optional: true, Default: ""},
				{Name: "description", Doc: "Optional VPC description.", Optional: true, Default: ""},
				{Name: "labels", Doc: "Optional VPC labels.", Optional: true, Default: map[string]string{}},
			},
			[]scriptrt.Return{{Name: "result", Doc: "CreateVPCResult with the accepted VPC and source data hall."}},
			func(ctx workflow.Context, dataHall, name, siteID, vpcID, description string, labels map[string]string) (*CreateVPCResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.createVPCActFn(ctx, CreateVPCArgs{
					VPCID: vpcID, Name: name, SiteID: siteID, Description: description, Labels: labels, DataHall: dataHall,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("create_vpc activity failed: %w", err)
				}
				return result, nil
			},
		),
		"ensure_tenant_operations_vpc": scriptrt.MakeStarFn(
			"Ensure the deterministic Maestro tenant-operations VPC exists for a site, creating it when absent. The returned VPC may not yet be Ready.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "NICo site UUID used to derive the VPC ID and forwarded to NICo."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "EnsureTenantOperationsVPCResult with the created or reused VPC in its current status."}},
			func(ctx workflow.Context, dataHall, siteID string) (*EnsureTenantOperationsVPCResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.ensureTenantOperationsVPCActFn(ctx, EnsureTenantOperationsVPCArgs{SiteID: siteID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("ensure_tenant_operations_vpc activity failed: %w", err)
				}
				return result, nil
			},
		),
		"ensure_dynamic_breakfix_peering": scriptrt.MakeStarFn(
			"Ensure the on-demand Maestro VPC to datahall tenant-operations VPC peering exists and is Ready for break-fix.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "NICo site UUID used to derive the tenant-operations VPC ID and forwarded to NICo."},
				{Name: "max_wait_attempts", Doc: "Maximum bounded peering status checks before returning not-ready.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{{Name: "result", Doc: "EnsureDynamicBreakfixPeeringResult with the VPC pair and Ready peering."}},
			func(ctx workflow.Context, dataHall, siteID string, maxWaitAttempts int) (*EnsureDynamicBreakfixPeeringResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				return m.ensureDynamicBreakfixPeering(ctx, EnsureDynamicBreakfixPeeringArgs{
					DataHall:        dataHall,
					SiteID:          siteID,
					MaxWaitAttempts: maxWaitAttempts,
				})
			},
		),
		"resolve_machine_network_context": scriptrt.MakeStarFn(
			"Resolve the site, data hall, instance, tenant VPC, and interface IPs for a NICo machine.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "machine_id", Doc: "NICo machine UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "ResolveMachineNetworkContextResult with the resolved context."}},
			func(ctx workflow.Context, dataHall, machineID string) (*ResolveMachineNetworkContextResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.resolveMachineNetworkContextActFn(ctx, ResolveMachineNetworkContextArgs{MachineID: machineID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("resolve_machine_network_context activity failed: %w", err)
				}
				return result, nil
			},
		),
		"resolve_breakfix_network_context": scriptrt.MakeStarFn(
			"Resolve the Maestro and Break-Fix VPC pair for a site.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
				{Name: "maestro_vpc_id", Doc: "Optional explicit Maestro VPC UUID.", Optional: true, Default: ""},
				{Name: "maestro_vpc_query", Doc: "NICo VPC search value used when maestro_vpc_id is empty.", Optional: true, Default: ""},
				{Name: "breakfix_vpc_id", Doc: "Optional explicit Break-Fix VPC UUID.", Optional: true, Default: ""},
				{Name: "breakfix_vpc_query", Doc: "NICo VPC search value used when breakfix_vpc_id is empty.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "result", Doc: "ResolveBreakfixNetworkContextResult with Maestro and Break-Fix VPC context."}},
			func(ctx workflow.Context, dataHall, siteID, maestroVPCID, maestroVPCQuery, breakfixVPCID, breakfixVPCQuery string) (*ResolveBreakfixNetworkContextResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.resolveBreakfixNetworkCtx(ctx, ResolveBreakfixNetworkContextArgs{
					SiteID:           siteID,
					DataHall:         dataHall,
					MaestroVPCID:     maestroVPCID,
					MaestroVPCQuery:  maestroVPCQuery,
					BreakfixVPCID:    breakfixVPCID,
					BreakfixVPCQuery: breakfixVPCQuery,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("resolve_breakfix_network_context activity failed: %w", err)
				}
				return result, nil
			},
		),
		"list_vpcs": scriptrt.MakeStarFn(
			"List NICo VPCs for a site, optionally filtering by status or search text.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
				{Name: "query", Doc: "Optional NICo full-text search value.", Optional: true, Default: ""},
				{Name: "status", Doc: "Optional NICo VPC status filter.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{{Name: "result", Doc: "ListVPCsResult with matching VPCs."}},
			func(ctx workflow.Context, dataHall, siteID, query, status string) (*ListVPCsResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.listVPCsActFn(ctx, ListVPCsArgs{
					SiteID: siteID, Query: query, Status: status, DataHall: dataHall,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("list_vpcs activity failed: %w", err)
				}
				return result, nil
			},
		),
		"create_vpc_peering": scriptrt.MakeStarFn(
			"Request a bidirectional NICo VPC peering. The workflow must reconcile before retrying an uncertain create.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "vpc1_id", Doc: "First NICo VPC UUID."},
				{Name: "vpc2_id", Doc: "Second NICo VPC UUID."},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "CreateVPCPeeringResult with the accepted peering."}},
			func(ctx workflow.Context, dataHall, vpc1ID, vpc2ID, siteID string) (*CreateVPCPeeringResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.createVPCPeeringActFn(ctx, CreateVPCPeeringArgs{
					VPC1ID: vpc1ID, VPC2ID: vpc2ID, SiteID: siteID, DataHall: dataHall,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("create_vpc_peering activity failed: %w", err)
				}
				return result, nil
			},
		),
		"list_vpc_peerings": scriptrt.MakeStarFn(
			"List NICo VPC peerings for a site so workflows can reconcile existing connectivity.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "ListVPCPeeringsResult with matching peerings."}},
			func(ctx workflow.Context, dataHall, siteID string) (*ListVPCPeeringsResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.listVPCPeeringsActFn(ctx, ListVPCPeeringsArgs{SiteID: siteID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("list_vpc_peerings activity failed: %w", err)
				}
				return result, nil
			},
		),
		"get_vpc_peering": scriptrt.MakeStarFn(
			"Retrieve a NICo VPC peering by ID for status checks.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "peering_id", Doc: "NICo VPC peering UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "GetVPCPeeringResult with the current peering state."}},
			func(ctx workflow.Context, dataHall, peeringID string) (*GetVPCPeeringResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.getVPCPeeringActFn(ctx, GetVPCPeeringArgs{PeeringID: peeringID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("get_vpc_peering activity failed: %w", err)
				}
				return result, nil
			},
		),
		"delete_vpc_peering": scriptrt.MakeStarFn(
			"Delete a NICo VPC peering after the workflow confirms teardown is allowed.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "peering_id", Doc: "NICo VPC peering UUID."},
			},
			[]scriptrt.Return{{Name: "result", Doc: "DeleteVPCPeeringResult for the accepted deletion."}},
			func(ctx workflow.Context, dataHall, peeringID string) (*DeleteVPCPeeringResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.deleteVPCPeeringActFn(ctx, DeleteVPCPeeringArgs{PeeringID: peeringID, DataHall: dataHall}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("delete_vpc_peering activity failed: %w", err)
				}
				return result, nil
			},
		),
		"ensure_vpc_peering": scriptrt.MakeStarFn(
			"Ensure a NICo VPC peering exists and is Ready, reusing an existing peering for the same VPC pair.",
			[]scriptrt.Param{
				{Name: "data_hall", Doc: dataHallParamDoc},
				{Name: "vpc1_id", Doc: "First NICo VPC UUID."},
				{Name: "vpc2_id", Doc: "Second NICo VPC UUID."},
				{Name: "site_id", Doc: "NICo site UUID forwarded to NICo."},
				{Name: "max_wait_attempts", Doc: "Maximum bounded status checks before returning not-ready.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{{Name: "result", Doc: "EnsureVPCPeeringResult with the selected peering and readiness state."}},
			func(ctx workflow.Context, dataHall, vpc1ID, vpc2ID, siteID string, maxWaitAttempts int) (*EnsureVPCPeeringResult, error) {
				dataHall, err := m.routeDataHall(ctx, dataHall)
				if err != nil {
					return nil, err
				}
				result, err := m.ensureVPCPeeringActFn(ctx, EnsureVPCPeeringArgs{
					VPC1ID: vpc1ID, VPC2ID: vpc2ID, SiteID: siteID, DataHall: dataHall, MaxWaitAttempts: maxWaitAttempts,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("ensure_vpc_peering activity failed: %w", err)
				}
				return result, nil
			},
		),
	}
}

func (m *Module) ensureDynamicBreakfixPeering(ctx workflow.Context, args EnsureDynamicBreakfixPeeringArgs) (*EnsureDynamicBreakfixPeeringResult, error) {
	result := &EnsureDynamicBreakfixPeeringResult{}
	if args.SiteID == "" {
		result.Error = "site_id is required"
		return result, nil
	}
	tenantOperationsVPCID, err := deriveTenantOperationsVPCID(args.SiteID)
	if err != nil {
		result.Error = networkStepError("derive tenant-operations VPC ID", err.Error())
		return result, nil
	}

	tenantOperations, err := m.ensureTenantOperationsVPCActFn(ctx, EnsureTenantOperationsVPCArgs{
		SiteID:   args.SiteID,
		DataHall: args.DataHall,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("ensure tenant-operations VPC: %w", err)
	}
	if tenantOperations == nil {
		return nil, fmt.Errorf("ensure_tenant_operations_vpc activity returned an empty result")
	}
	result.Cluster = tenantOperations.Cluster
	result.TenantOperationsVPCCreated = tenantOperations.Created
	if !tenantOperations.Success {
		result.Error = networkStepError("ensure tenant-operations VPC", tenantOperations.Error)
		return result, nil
	}
	if tenantOperations.VPC == nil {
		return nil, fmt.Errorf("ensure_tenant_operations_vpc activity returned an empty VPC")
	}
	if tenantOperations.Cluster == "" {
		return nil, fmt.Errorf("ensure_tenant_operations_vpc activity returned an empty data hall")
	}

	tenantOperationsVPC, err := validateTenantOperationsVPC(
		tenantOperations.VPC, tenantOperationsVPCID, args.SiteID,
	)
	if err != nil {
		result.Error = networkStepError("validate tenant-operations VPC", err.Error())
		return result, nil
	}

	readyVPC, attempts, err := m.waitForTenantOperationsVPCReady(
		ctx, tenantOperationsVPC, tenantOperations.Cluster,
	)
	result.TenantOperationsVPCWaitAttempts = attempts
	if readyVPC != nil {
		result.TenantOperationsVPCReady = readyVPC.Status == tenantOperationsVPCReadyStatus
	}
	if err != nil {
		result.Error = networkStepError("wait for tenant-operations VPC readiness", err.Error())
		return result, nil
	}

	networkContext, err := m.resolveBreakfixNetworkCtx(ctx, ResolveBreakfixNetworkContextArgs{
		SiteID:        args.SiteID,
		DataHall:      tenantOperations.Cluster,
		BreakfixVPCID: readyVPC.ID,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve_breakfix_network_context activity failed: %w", err)
	}
	if networkContext == nil {
		return nil, fmt.Errorf("resolve_breakfix_network_context activity returned an empty result")
	}
	result.Cluster = networkContext.Cluster
	if !networkContext.Success {
		result.Error = networkStepError("resolve break-fix network context", networkContext.Error)
		return result, nil
	}
	if networkContext.Context == nil {
		return nil, fmt.Errorf("resolve_breakfix_network_context activity returned an empty context")
	}
	result.Context = networkContext.Context

	peering, err := m.ensureVPCPeeringActFn(ctx, EnsureVPCPeeringArgs{
		VPC1ID:          networkContext.Context.MaestroVPCID,
		VPC2ID:          networkContext.Context.BreakfixVPCID,
		SiteID:          args.SiteID,
		DataHall:        tenantOperations.Cluster,
		MaxWaitAttempts: args.MaxWaitAttempts,
	}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("ensure_vpc_peering activity failed: %w", err)
	}
	if peering == nil {
		return nil, fmt.Errorf("ensure_vpc_peering activity returned an empty result")
	}
	result.Cluster = peering.Cluster
	result.PeeringID = peering.PeeringID
	result.Peering = peering.Peering
	result.PeeringReady = peering.Ready
	result.PeeringCreated = peering.Created
	result.PeeringReused = peering.Reused
	result.PeeringWaitAttempts = peering.Attempts
	if !peering.Success {
		result.Error = networkStepError("ensure VPC peering", peering.Error)
		return result, nil
	}

	result.Success = true
	return result, nil
}

func (m *Module) waitForTenantOperationsVPCReady(
	ctx workflow.Context,
	vpc *VPC,
	dataHall string,
) (*VPC, int, error) {
	current := vpc
	attempts := 1
	lastProgressAt := workflow.Now(ctx)
	for {
		if current == nil || current.ID == "" {
			return current, attempts, fmt.Errorf("tenant-operations VPC response is empty")
		}
		if current.Status == tenantOperationsVPCReadyStatus {
			return current, attempts, nil
		}
		if workflow.Now(ctx).Sub(lastProgressAt) >= tenantOperationsVPCReadyInactivityTimeout {
			return current, attempts, fmt.Errorf(
				"tenant-operations VPC %q made no observable progress for %s (last status %q)",
				current.ID,
				tenantOperationsVPCReadyInactivityTimeout,
				current.Status,
			)
		}
		if err := workflow.Sleep(ctx, tenantOperationsVPCReadyPollInterval); err != nil {
			return current, attempts, fmt.Errorf("wait to poll tenant-operations VPC %q: %w", current.ID, err)
		}

		lookup, err := m.getVPCActFn(ctx, GetVPCArgs{VPCID: current.ID, DataHall: dataHall}).Get(ctx)
		if err != nil {
			return current, attempts, fmt.Errorf("get tenant-operations VPC %q: %w", current.ID, err)
		}
		if lookup == nil {
			return current, attempts, fmt.Errorf("get_vpc activity returned an empty result")
		}
		if !lookup.Success {
			return current, attempts, fmt.Errorf("get tenant-operations VPC %q: %s", current.ID, lookup.Error)
		}
		attempts++
		if tenantOperationsVPCMadeProgress(current, lookup.VPC) {
			lastProgressAt = workflow.Now(ctx)
		}
		current = lookup.VPC
	}
}

func tenantOperationsVPCMadeProgress(previous, current *VPC) bool {
	if previous == nil || current == nil {
		return false
	}
	return current.Status != previous.Status || current.Updated != "" && current.Updated != previous.Updated
}

func networkStepError(step, detail string) string {
	if detail == "" {
		return step + " failed"
	}
	return fmt.Sprintf("%s: %s", step, detail)
}

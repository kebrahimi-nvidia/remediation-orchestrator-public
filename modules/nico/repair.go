// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const invalidRepairArgumentErrorType = "InvalidArgument"

// RepairInstanceCreateRequest is the NICo REST payload for allocating a repair instance.
type RepairInstanceCreateRequest struct {
	Name                  string                    `json:"name"`
	TenantID              string                    `json:"tenantId"`
	VPCID                 string                    `json:"vpcId"`
	MachineID             string                    `json:"machineId"`
	OperatingSystemID     string                    `json:"operatingSystemId,omitempty"`
	IPXEScript            string                    `json:"ipxeScript,omitempty"`
	Interfaces            []RepairInstanceInterface `json:"interfaces"`
	Labels                map[string]string         `json:"labels,omitempty"`
	AllowUnhealthyMachine bool                      `json:"allowUnhealthyMachine"`
}

// IPFamily is an address family NICo can pick a prefix for.
type IPFamily string

const (
	IPFamilyIPv4 IPFamily = "IPv4"
	IPFamilyIPv6 IPFamily = "IPv6"
)

// RepairInstanceInterface selects the network attached to the repair instance.
type RepairInstanceInterface struct {
	SubnetID    string `json:"subnetId,omitempty"`
	VPCPrefixID string `json:"vpcPrefixId,omitempty"`
	// VPCID and IPFamilies together ask NICo to pick a prefix from the VPC.
	VPCID      string     `json:"vpcId,omitempty"`
	IPFamilies []IPFamily `json:"ipFamilies,omitempty"`
}

// MachineLabelsUpdateRequest is the NICo REST payload for replacing machine labels.
type MachineLabelsUpdateRequest struct {
	Labels map[string]string `json:"labels,omitempty"`
}

// RepairInstanceDeleteRequest identifies the deleted instance as repair-tenant owned.
type RepairInstanceDeleteRequest struct {
	IsRepairTenant bool `json:"isRepairTenant"`
}

type CreateRepairInstanceArgs struct {
	MachineID string `json:"machine_id"`
	TenantID  string `json:"tenant_id"`
	VPCID     string `json:"vpc_id"`
	// Name overrides the instance name. Empty keeps the repair default of
	// "maestro-repair-<machine_id>"; the screening claim workflow passes its
	// own prefix so claims and repairs stay tellable apart in NICo.
	Name              string `json:"name,omitempty"`
	OperatingSystemID string `json:"operating_system_id,omitempty"`
	IPXEScript        string `json:"ipxe_script,omitempty"`
	SubnetID          string `json:"subnet_id,omitempty"`
	VPCPrefixID       string `json:"vpc_prefix_id,omitempty"`
	// IPFamilies asks NICo to pick a prefix from the VPC for these address
	// families. Set it in place of SubnetID and VPCPrefixID.
	IPFamilies []IPFamily        `json:"ip_families,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
	DataHall   string            `json:"data_hall,omitempty"`
}

type CreateRepairInstanceResult struct {
	Success  bool      `json:"success"`
	Error    string    `json:"error,omitempty"`
	Cluster  string    `json:"cluster,omitempty"`
	Instance *Instance `json:"instance,omitempty"`
}

func (r *CreateRepairInstanceResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"success":  scriptrt.MakeStarValue("Whether the call succeeded", r.Success),
		"error":    scriptrt.MakeStarValue("Error message if failed", r.Error),
		"cluster":  scriptrt.MakeStarValue("Source data hall label", r.Cluster),
		"instance": scriptrt.MakeStarValue("Created NICo repair instance", r.Instance),
	}
}

type SetRepairOutcomeLabelsArgs struct {
	MachineID string            `json:"machine_id"`
	Labels    map[string]string `json:"labels"`
	DataHall  string            `json:"data_hall,omitempty"`
}

type UpdateMachineResult struct {
	Success bool     `json:"success"`
	Error   string   `json:"error,omitempty"`
	Cluster string   `json:"cluster,omitempty"`
	Machine *Machine `json:"machine,omitempty"`
}

func (r *UpdateMachineResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"success": scriptrt.MakeStarValue("Whether the call succeeded", r.Success),
		"error":   scriptrt.MakeStarValue("Error message if failed", r.Error),
		"cluster": scriptrt.MakeStarValue("Source data hall label", r.Cluster),
		"machine": scriptrt.MakeStarValue("Updated NICo machine", r.Machine),
	}
}

type ReleaseRepairInstanceArgs struct {
	InstanceID string `json:"instance_id"`
	DataHall   string `json:"data_hall,omitempty"`
}

type ReleaseRepairInstanceResult struct {
	Success    bool   `json:"success"`
	Error      string `json:"error,omitempty"`
	Cluster    string `json:"cluster,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
}

func (r *ReleaseRepairInstanceResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"success":     scriptrt.MakeStarValue("Whether the call succeeded", r.Success),
		"error":       scriptrt.MakeStarValue("Error message if failed", r.Error),
		"cluster":     scriptrt.MakeStarValue("Source data hall label", r.Cluster),
		"instance_id": scriptrt.MakeStarValue("Released NICo repair instance ID", r.InstanceID),
	}
}

func (m *Module) registerRepairActivities(w worker.Worker) {
	const moduleName = "nico"
	m.createRepairInstanceActFn = temporalutil.RegisterActivity(w, moduleName, "create_repair_instance", m.activities.CreateRepairInstanceActivity, temporalutil.DefaultSlowTimeout,
		temporalutil.WithActivityScheduleToCloseTimeout(15*time.Minute))
	m.setRepairOutcomeLabelsActFn = temporalutil.RegisterActivity(w, moduleName, "set_repair_outcome_labels", m.activities.SetRepairOutcomeLabelsActivity, temporalutil.DefaultFastTimeout)
	m.releaseRepairInstanceActFn = temporalutil.RegisterActivity(w, moduleName, "release_repair_instance", m.activities.ReleaseRepairInstanceActivity, temporalutil.DefaultFastTimeout)
}

// CreateRepairInstance allocates an instance on a machine through the named
// data hall; see CreateRepairInstanceActivity for the idempotent-adoption
// contract.
func (m *Module) CreateRepairInstance(ctx workflow.Context, args CreateRepairInstanceArgs) (*CreateRepairInstanceResult, error) {
	dataHall, err := m.routeDataHall(ctx, args.DataHall)
	if err != nil {
		return nil, err
	}
	args.DataHall = dataHall
	result, err := m.createRepairInstanceActFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("create_repair_instance activity failed: %w", err)
	}
	return result, nil
}

func (a *activities) CreateRepairInstanceActivity(ctx context.Context, args CreateRepairInstanceArgs) (*CreateRepairInstanceResult, error) {
	if err := validateCreateRepairInstanceArgs(args); err != nil {
		return nil, invalidRepairArgumentError(err)
	}
	entry, machine, err := a.routeMachine(ctx, args.DataHall, args.MachineID)
	if err != nil {
		return repairInstanceCreateError(err)
	}
	request := RepairInstanceCreateRequest{
		Name:                  repairInstanceName(args),
		TenantID:              args.TenantID,
		VPCID:                 args.VPCID,
		MachineID:             args.MachineID,
		OperatingSystemID:     args.OperatingSystemID,
		IPXEScript:            args.IPXEScript,
		Interfaces:            []RepairInstanceInterface{repairInstanceInterface(args)},
		Labels:                args.Labels,
		AllowUnhealthyMachine: true,
	}
	existing, err := matchingRepairInstance(ctx, entry.client, machine, request)
	if err != nil {
		return repairInstanceCreateError(err)
	}
	if existing != nil {
		return repairInstanceCreateSuccess(entry, existing), nil
	}

	instance, err := entry.client.CreateRepairInstance(ctx, request)
	if err != nil {
		machine, reconcileErr := entry.client.GetMachine(ctx, args.MachineID)
		if reconcileErr == nil {
			existing, reconcileErr = matchingRepairInstance(ctx, entry.client, machine, request)
		}
		if reconcileErr == nil {
			if existing != nil {
				return repairInstanceCreateSuccess(entry, existing), nil
			}
		} else if !errors.As(reconcileErr, new(*notFoundError)) {
			return &CreateRepairInstanceResult{Error: err.Error(), Cluster: entry.cluster}, errors.Join(err, fmt.Errorf("reconcile repair instance create: %w", reconcileErr))
		}
		return &CreateRepairInstanceResult{Error: err.Error(), Cluster: entry.cluster}, err
	}
	activity.GetLogger(ctx).Info("nico.create_repair_instance: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "instance_id", instance.ID)
	return repairInstanceCreateSuccess(entry, instance), nil
}

// repairInstanceName applies the repair default; adoption matching keys on
// the name, so both create and reconcile must derive it the same way.
func repairInstanceName(args CreateRepairInstanceArgs) string {
	if args.Name != "" {
		return args.Name
	}
	return "maestro-repair-" + args.MachineID
}

// repairInstanceInterface builds the one network interface of the create
// request. With IPFamilies set, NICo picks the prefix from the VPC.
func repairInstanceInterface(args CreateRepairInstanceArgs) RepairInstanceInterface {
	if len(args.IPFamilies) > 0 {
		return RepairInstanceInterface{VPCID: args.VPCID, IPFamilies: args.IPFamilies}
	}
	return RepairInstanceInterface{SubnetID: args.SubnetID, VPCPrefixID: args.VPCPrefixID}
}

// matchingRepairInstance returns the machine's current instance when it is the
// one this request would create. It returns nil with no error when the
// machine has no instance, so the caller should create one. A machine with a
// different instance is an error, because NICo would refuse the create
// anyway. The machine reply carries only a summary of its instance, so the
// instance is fetched by ID before it is compared.
func matchingRepairInstance(ctx context.Context, c *client, machine *Machine, request RepairInstanceCreateRequest) (*Instance, error) {
	if machine == nil || machine.InstanceID == "" {
		return nil, nil
	}
	instance, err := c.GetInstance(ctx, machine.InstanceID)
	if err != nil {
		// The instance was deleted after the machine was read.
		if errors.As(err, new(*notFoundError)) {
			return nil, nil
		}
		return nil, fmt.Errorf("get instance %q on machine %q: %w", machine.InstanceID, machine.ID, err)
	}
	mismatch := fmt.Errorf("machine %q already has instance %q (name %q), which is not the instance this request creates", machine.ID, instance.ID, instance.Name)
	if instance.ID == "" || instance.Name != request.Name || instance.MachineID != request.MachineID ||
		instance.TenantID != request.TenantID || instance.VPCID != request.VPCID ||
		instance.OperatingSystemID != request.OperatingSystemID {
		return nil, mismatch
	}
	for _, existingInterface := range instance.Interfaces {
		for _, requestedInterface := range request.Interfaces {
			if requestedInterface.VPCID != "" {
				// NICo picked the prefix, so the prefix cannot be compared.
				// The VPC and the address families can.
				if existingInterface.VPCID == requestedInterface.VPCID &&
					interfaceCoversIPFamilies(existingInterface, requestedInterface.IPFamilies) {
					return instance, nil
				}
				continue
			}
			if existingInterface.SubnetID == requestedInterface.SubnetID && existingInterface.VPCPrefixID == requestedInterface.VPCPrefixID {
				return instance, nil
			}
		}
	}
	return nil, mismatch
}

// interfaceCoversIPFamilies reports whether the interface has an address in
// every requested family. A reported prefix counts as an
// address of its family. An interface with no address yet
// is still being set up and cannot be judged, so it passes. Without that, a
// retried create that finds its own instance mid-setup would fail.
func interfaceCoversIPFamilies(existing InstanceInterface, families []IPFamily) bool {
	reported := slices.Concat(existing.IPAddresses, existing.IPPrefixes)
	if len(reported) == 0 {
		return true
	}
	var hasIPv4, hasIPv6 bool
	for _, raw := range reported {
		address, err := netip.ParseAddr(raw)
		if err != nil {
			prefix, prefixErr := netip.ParsePrefix(raw)
			if prefixErr != nil {
				continue
			}
			address = prefix.Addr()
		}
		if address.Unmap().Is4() {
			hasIPv4 = true
		} else {
			hasIPv6 = true
		}
	}
	for _, family := range families {
		switch family {
		case IPFamilyIPv4:
			if !hasIPv4 {
				return false
			}
		case IPFamilyIPv6:
			if !hasIPv6 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func repairInstanceCreateSuccess(entry *dataHallEntry, instance *Instance) *CreateRepairInstanceResult {
	return &CreateRepairInstanceResult{Success: true, Cluster: entry.cluster, Instance: instance}
}

func validateCreateRepairInstanceArgs(args CreateRepairInstanceArgs) error {
	required := []struct {
		name  string
		value string
	}{
		{name: "machine_id", value: args.MachineID},
		{name: "tenant_id", value: args.TenantID},
		{name: "vpc_id", value: args.VPCID},
	}
	for _, field := range required {
		if field.value == "" {
			return fmt.Errorf("%s is required", field.name)
		}
	}
	if (args.OperatingSystemID == "") == (args.IPXEScript == "") {
		return errors.New("exactly one of operating_system_id or ipxe_script is required")
	}
	selectors := 0
	for _, set := range []bool{args.SubnetID != "", args.VPCPrefixID != "", len(args.IPFamilies) > 0} {
		if set {
			selectors++
		}
	}
	if selectors != 1 {
		return errors.New("exactly one of subnet_id, vpc_prefix_id, or ip_families is required")
	}
	return nil
}

func repairInstanceCreateError(err error) (*CreateRepairInstanceResult, error) {
	if errors.As(err, new(*notFoundError)) {
		return &CreateRepairInstanceResult{Error: err.Error()}, nil
	}
	return nil, err
}

func (a *activities) SetRepairOutcomeLabelsActivity(ctx context.Context, args SetRepairOutcomeLabelsArgs) (*UpdateMachineResult, error) {
	if args.MachineID == "" {
		return nil, invalidRepairArgumentError(errors.New("machine_id is required"))
	}
	if len(args.Labels) == 0 {
		return nil, invalidRepairArgumentError(errors.New("labels are required"))
	}
	entry, machine, err := a.routeMachine(ctx, args.DataHall, args.MachineID)
	if err != nil {
		if errors.As(err, new(*notFoundError)) {
			return &UpdateMachineResult{Error: err.Error()}, nil
		}
		return nil, err
	}
	labels := make(map[string]string, len(machine.Labels)+len(args.Labels))
	for key, value := range machine.Labels {
		labels[key] = value
	}
	for key, value := range args.Labels {
		labels[key] = value
	}
	machine, err = entry.client.UpdateMachineLabels(ctx, args.MachineID, MachineLabelsUpdateRequest{Labels: labels})
	if err != nil {
		return &UpdateMachineResult{Error: err.Error(), Cluster: entry.cluster}, err
	}
	machine.DataHall = entry.cluster
	activity.GetLogger(ctx).Info("nico.update_machine_labels: ok", "cluster", entry.cluster, "machine_id", args.MachineID)
	return &UpdateMachineResult{Success: true, Cluster: entry.cluster, Machine: machine}, nil
}

// ReleaseRepairInstance deletes one NICo instance through the named data
// hall. An instance that is already gone counts as released.
func (m *Module) ReleaseRepairInstance(ctx workflow.Context, args ReleaseRepairInstanceArgs) (*ReleaseRepairInstanceResult, error) {
	dataHall, err := m.routeDataHall(ctx, args.DataHall)
	if err != nil {
		return nil, err
	}
	args.DataHall = dataHall
	result, err := m.releaseRepairInstanceActFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("release_repair_instance activity failed: %w", err)
	}
	return result, nil
}

func (a *activities) ReleaseRepairInstanceActivity(ctx context.Context, args ReleaseRepairInstanceArgs) (*ReleaseRepairInstanceResult, error) {
	if args.InstanceID == "" {
		return nil, invalidRepairArgumentError(errors.New("instance_id is required"))
	}
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	restClient, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	if _, err := restClient.GetInstance(ctx, args.InstanceID); err != nil {
		if errors.As(err, new(*notFoundError)) {
			if activity.IsActivity(ctx) {
				activity.GetLogger(ctx).Warn(
					"nico.release_repair_instance: instance already absent",
					"instance_id", args.InstanceID,
					"data_hall", args.DataHall,
				)
			}
			return &ReleaseRepairInstanceResult{Success: true, InstanceID: args.InstanceID}, nil
		}
		return nil, err
	}
	if err := entry.client.DeleteRepairInstance(ctx, args.InstanceID, RepairInstanceDeleteRequest{IsRepairTenant: true}); err != nil {
		if errors.As(err, new(*notFoundError)) {
			if activity.IsActivity(ctx) {
				activity.GetLogger(ctx).Warn(
					"nico.release_repair_instance: instance disappeared during release",
					"cluster", entry.cluster,
					"instance_id", args.InstanceID,
				)
			}
			return &ReleaseRepairInstanceResult{Success: true, Cluster: entry.cluster, InstanceID: args.InstanceID}, nil
		}
		return &ReleaseRepairInstanceResult{Error: err.Error(), Cluster: entry.cluster, InstanceID: args.InstanceID}, err
	}
	activity.GetLogger(ctx).Info("nico.release_repair_instance: ok", "cluster", entry.cluster, "instance_id", args.InstanceID)
	return &ReleaseRepairInstanceResult{Success: true, Cluster: entry.cluster, InstanceID: args.InstanceID}, nil
}

func invalidRepairArgumentError(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), invalidRepairArgumentErrorType, err)
}

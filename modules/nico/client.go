// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
)

const (
	defaultPageNumber = 1
	defaultPageSize   = 100
)

// maxErrorResponseBodyBytes bounds upstream response text included in errors,
// preventing large proxy or HTML error pages from bloating logs and retries.
const maxErrorResponseBodyBytes = 512

// notSubmittedError marks a failure before Remediation Orchestrator sent a request to NICo.
type notSubmittedError struct{ err error }

func (e *notSubmittedError) Error() string { return e.err.Error() }

func (e *notSubmittedError) Unwrap() error { return e.err }

// notFoundError is returned when the NICo REST API responds with HTTP 404.
type notFoundError struct{ msg string }

func (e *notFoundError) Error() string { return e.msg }

// conflictError is returned when the NICo REST API responds with HTTP 409.
type conflictError struct{ msg string }

func (e *conflictError) Error() string { return e.msg }

// unauthorizedError is returned when the NICo REST API responds with HTTP 401.
type unauthorizedError struct{ msg string }

func (e *unauthorizedError) Error() string { return e.msg }

// forbiddenError is returned when the NICo REST API responds with HTTP 403.
// A 403 means the credentials lack permission, so retrying will not help and
// the activity layer treats it as non-retryable.
type forbiddenError struct{ msg string }

func (e *forbiddenError) Error() string { return e.msg }

// client wraps a per-data-hall NICo REST connection. Auth uses an OAuth2
// client-credentials bearer token from the shared token source.
type client struct {
	cfg        *resolvedRESTConfig
	httpClient *http.Client
	tokens     *ssaauth.TokenSource
	agent      *agentRESTClient
	callHome   agentRESTRelay
}

type agentRESTRelay interface {
	doJSON(context.Context, string, string, url.Values, any, any, int) error
	submitTaskRequest(context.Context, string, string, any) ([]string, error)
	relay(context.Context, string, string, url.Values, any) (*relayResponse, error)
}

func (c *client) agentRelay() agentRESTRelay {
	if c.callHome != nil {
		return c.callHome
	}
	if c.agent != nil {
		return c.agent
	}
	return nil
}

// newClient builds the REST client for one data hall. The token source is
// shared across data halls and supplied by the caller.
func newClient(cfg *resolvedRESTConfig, tokens *ssaauth.TokenSource) *client {
	if cfg.AgentREST != nil {
		return &client{cfg: cfg, tokens: tokens, agent: newAgentRESTClient(*cfg.AgentREST, cfg.RequestTimeout)}
	}
	httpClient := &http.Client{
		Timeout:   cfg.RequestTimeout,
		Transport: &http.Transport{},
	}

	return &client{cfg: cfg, httpClient: httpClient, tokens: tokens}
}

// Do executes one NICo request through this connection and preserves pagination.
// apiPath is relative to /v2/org/<org>/; callers own the response body.
func (c *client) Do(ctx context.Context, method, apiPath string, query url.Values, requestBody any) (*http.Response, error) {
	if relay := c.agentRelay(); relay != nil {
		response, err := relay.relay(ctx, method, c.scopedAPIPath(apiPath), query, requestBody)
		if err != nil {
			return nil, err
		}

		headers := http.Header{}
		if response.PaginationHeader != "" {
			headers.Set("X-Pagination", response.PaginationHeader)
		}

		return &http.Response{
			StatusCode: response.StatusCode,
			Header:     headers,
			Body:       io.NopCloser(bytes.NewReader(response.BodyJSON)),
		}, nil
	}

	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return nil, &notSubmittedError{err: fmt.Errorf("auth: %w", err)}
	}

	var body io.Reader
	if requestBody != nil {
		encoded, marshalErr := json.Marshal(requestBody)
		if marshalErr != nil {
			return nil, fmt.Errorf("encode request: %w", marshalErr)
		}
		body = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.apiURL(apiPath, query), body)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	if requestBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}

	return resp, nil
}

// ListMachines pages through GET /v2/org/<org>/nico/machine with pageSize=100
// until a short page signals the end. siteID is the caller's optional NICo
// filter, forwarded only when supplied; the connection's configured site is
// never substituted.
func (c *client) ListMachines(ctx context.Context, siteID string) ([]*Machine, error) {
	const pageSize = 100
	var all []*Machine
	for page := 1; ; page++ {
		query := url.Values{
			"pageSize":   {strconv.Itoa(pageSize)},
			"pageNumber": {strconv.Itoa(page)},
		}
		if siteID != "" {
			query.Set("siteId", siteID)
		}
		var machines []*Machine
		if err := c.doJSON(ctx, http.MethodGet, "nico/machine", query, nil, &machines, http.StatusOK); err != nil {
			return nil, err
		}
		all = append(all, machines...)
		if len(machines) < pageSize {
			break
		}
	}
	return all, nil
}

// GetMachine fetches a single machine by ID via GET /v2/org/<org>/nico/machine/<id>.
func (c *client) GetMachine(ctx context.Context, machineID string) (*Machine, error) {
	var m Machine
	if err := c.doJSON(ctx, http.MethodGet, "nico/machine/"+url.PathEscape(machineID), nil, nil, &m, http.StatusOK); err != nil {
		return nil, err
	}
	return &m, nil
}

// GetDpuMachine fetches a DPU by ID in its NICo site. The response includes
// the authoritative host-machine relation used by remediation safety checks.
func (c *client) GetDpuMachine(ctx context.Context, dpuMachineID, siteID string) (*DpuMachine, error) {
	var dpu DpuMachine
	query := url.Values{"siteId": {siteID}}
	if err := c.doJSON(ctx, http.MethodGet, "nico/dpu/"+url.PathEscape(dpuMachineID), query, nil, &dpu, http.StatusOK); err != nil {
		return nil, err
	}
	return &dpu, nil
}

// StatusHistory fetches time-ordered state transitions for a machine via
// GET /v2/org/<org>/nico/machine/<id>/status-history?limit=N.
func (c *client) StatusHistory(ctx context.Context, machineID string, limit int) ([]*StatusEntry, error) {
	var entries []*StatusEntry
	query := url.Values{"limit": {strconv.Itoa(limit)}}
	if err := c.doJSON(ctx, http.MethodGet, "nico/machine/"+url.PathEscape(machineID)+"/status-history", query, nil, &entries, http.StatusOK); err != nil {
		return nil, err
	}
	return entries, nil
}

// GetInstance fetches a single NICo instance by ID.
func (c *client) GetInstance(ctx context.Context, instanceID string) (*Instance, error) {
	var instance Instance
	if err := c.doJSON(ctx, "GET", "nico/instance/"+url.PathEscape(instanceID), nil, nil, &instance, http.StatusOK); err != nil {
		return nil, err
	}
	return &instance, nil
}

// ListInstances lists one page of NICo instances. The filter can narrow by
// VPC and request relation expansion (e.g. Machine, which carries the
// hardware serial number).
func (c *client) ListInstances(ctx context.Context, filter InstanceFilter) ([]*Instance, error) {
	var instances []*Instance
	query := valuesForInstanceFilter(filter)
	setPagination(query, filter.PageNumber, filter.PageSize)
	if err := c.doJSON(ctx, http.MethodGet, "nico/instance", query, nil, &instances, http.StatusOK); err != nil {
		return nil, err
	}
	return instances, nil
}

// CreateRepairInstance allocates a repair instance on machineID.
func (c *client) CreateRepairInstance(ctx context.Context, request RepairInstanceCreateRequest) (*Instance, error) {
	var instance Instance
	if err := c.doJSON(ctx, http.MethodPost, "nico/instance", nil, request, &instance, http.StatusCreated); err != nil {
		return nil, err
	}
	return &instance, nil
}

// UpdateMachineLabels replaces the labels on a machine.
func (c *client) UpdateMachineLabels(ctx context.Context, machineID string, request MachineLabelsUpdateRequest) (*Machine, error) {
	var machine Machine
	if err := c.doJSON(ctx, http.MethodPatch, "nico/machine/"+url.PathEscape(machineID), nil, request, &machine, http.StatusOK); err != nil {
		return nil, err
	}
	return &machine, nil
}

// SetMaintenance enables or disables maintenance mode on a machine via PATCH nico/machine/{id} with setMaintenanceMode
func (c *client) SetMaintenance(ctx context.Context, machineID string, enable bool, message string) (*Machine, error) {
	request := MachineMaintenanceUpdateRequest{SetMaintenanceMode: &enable}
	if enable {
		request.MaintenanceMessage = &message
	}
	var machine Machine
	if err := c.doJSON(ctx, http.MethodPatch, "nico/machine/"+url.PathEscape(machineID), nil, request, &machine, http.StatusOK); err != nil {
		return nil, err
	}
	return &machine, nil
}

// MachinePowerControl sends a Redfish power action to a machine via the REST
// admin surface: PATCH nico/machine/{id}/power. Returns 202 on success. This is
// the REST equivalent of the gRPC AdminPowerControl path and avoids the admin
// mTLS/CA trust dependency.
func (c *client) MachinePowerControl(ctx context.Context, machineID, action string, acknowledgeAttachedInstance bool) error {
	request := MachinePowerControlRequest{
		Action:                      action,
		AcknowledgeAttachedInstance: acknowledgeAttachedInstance,
	}
	return c.doJSON(ctx, http.MethodPatch,
		"nico/machine/"+url.PathEscape(machineID)+"/power",
		nil, request, nil, http.StatusAccepted)
}

// HealthReportOverrideAdd inserts/updates a health report override on a machine
// via the REST admin surface: PUT nico/machine/{id}/health-report. Returns 200.
// This is the REST equivalent of the gRPC InsertMachineHealthReport path.
func (c *client) HealthReportOverrideAdd(ctx context.Context, machineID string, request MachineHealthReportEntryRequest) error {
	return c.doJSON(ctx, http.MethodPut,
		"nico/machine/"+url.PathEscape(machineID)+"/health-report",
		nil, request, nil, http.StatusOK)
}

// HealthReportOverrideRemove removes a health report override by source via the
// REST admin surface: DELETE nico/machine/{id}/health-report/{source}. Returns
// 204. This is the REST equivalent of the gRPC RemoveMachineHealthReport path.
func (c *client) HealthReportOverrideRemove(ctx context.Context, machineID, source string) error {
	return c.doJSON(ctx, http.MethodDelete,
		"nico/machine/"+url.PathEscape(machineID)+"/health-report/"+url.PathEscape(source),
		nil, nil, nil, http.StatusNoContent)
}

// HealthOverrideTemplateRequestRepair is the override template that asks
// break-fix to repair a machine.
const HealthOverrideTemplateRequestRepair = "request-repair"

// templateToSource maps a template name to its override source string.
func templateToSource(template string) (string, error) {
	switch template {
	case "host-update":
		return "overrides.host-update", nil
	case "dpu-preserving-repair":
		return "overrides.dpu-preserving-repair", nil
	case HealthOverrideTemplateRequestRepair:
		// NICo clears this source on a repair-tenant release labeled repair_status=Completed.
		return "repair-request", nil
	default:
		return "", fmt.Errorf("unknown health override template: %q (supported: host-update, request-repair, dpu-preserving-repair)", template)
	}
}

// buildHealthOverrideREST maps a template name to its REST request body.
func buildHealthOverrideREST(template string) (MachineHealthReportEntryRequest, error) {
	source, err := templateToSource(template)
	if err != nil {
		return MachineHealthReportEntryRequest{}, err
	}
	switch template {
	case "host-update", "dpu-preserving-repair":
		classifications := []string{"PreventAllocations"}
		if template == "dpu-preserving-repair" {
			classifications = append(classifications, "PreventInstanceDeletion")
		}
		return MachineHealthReportEntryRequest{
			Source: source,
			Mode:   "Merge",
			Alerts: []MachineHealthProbeAlert{{
				ID:              "HostUpdateInProgress",
				Message:         "Host update in progress (set by Maestro automation)",
				Classifications: classifications,
			}},
		}, nil
	case HealthOverrideTemplateRequestRepair:
		return MachineHealthReportEntryRequest{
			Source: source,
			Mode:   "Merge",
			Alerts: []MachineHealthProbeAlert{{
				ID:              "RequestRepair",
				Message:         "Repair requested (set by Maestro automation)",
				Classifications: []string{"PreventAllocations", "SuppressExternalAlerting"},
			}},
		}, nil
	default:
		return MachineHealthReportEntryRequest{}, fmt.Errorf("no health override definition for template: %q", template)
	}
}

// BmcReset resets a machine's BMC via the REST admin surface:
// PATCH nico/machine/{id}/bmc/reset. Returns 202. REST equivalent of the gRPC
// AdminBmcReset path.
func (c *client) BmcReset(ctx context.Context, machineID string, acknowledgeAttachedInstance bool) error {
	request := BMCResetRequest{
		AcknowledgeAttachedInstance: acknowledgeAttachedInstance,
	}
	return c.doJSON(ctx, http.MethodPatch,
		"nico/machine/"+url.PathEscape(machineID)+"/bmc/reset",
		nil, request, nil, http.StatusAccepted)
}

// DpuReprovisionRestart triggers a DPU reprovisioning restart via the REST admin
// surface: PATCH nico/machine/{id}/dpu/reprovision with mode=Restart. Returns
// 202. REST equivalent of the gRPC TriggerDpuReprovisioning restart path, which
// also sends UpdateFirmware=true (admin_client.go). The initiator is set
// server-side by the NICo REST handler, so it is not sent here.
func (c *client) DpuReprovisionRestart(ctx context.Context, machineID string, acknowledgeAttachedInstance bool) error {
	request := DpuReprovisionRequest{
		Mode:                        "Restart",
		UpdateFirmware:              true,
		AcknowledgeAttachedInstance: acknowledgeAttachedInstance,
	}
	return c.doJSON(ctx, http.MethodPatch,
		"nico/machine/"+url.PathEscape(machineID)+"/dpu/reprovision",
		nil, request, nil, http.StatusAccepted)
}

// DeleteRepairInstance releases a repair instance.
func (c *client) DeleteRepairInstance(ctx context.Context, instanceID string, request RepairInstanceDeleteRequest) error {
	return c.doJSON(ctx, http.MethodDelete, "nico/instance/"+url.PathEscape(instanceID), nil, request, nil, http.StatusAccepted)
}

// GetSubnet fetches a single NICo subnet by ID.
func (c *client) GetSubnet(ctx context.Context, subnetID string) (*Subnet, error) {
	var subnet Subnet
	if err := c.doJSON(ctx, "GET", "nico/subnet/"+url.PathEscape(subnetID), nil, nil, &subnet, http.StatusOK); err != nil {
		return nil, err
	}
	return &subnet, nil
}

// GetVPC fetches a single NICo VPC by ID.
func (c *client) GetVPC(ctx context.Context, vpcID string) (*VPC, error) {
	var vpc VPC
	if err := c.doJSON(ctx, "GET", "nico/vpc/"+url.PathEscape(vpcID), nil, nil, &vpc, http.StatusOK); err != nil {
		return nil, err
	}
	return &vpc, nil
}

// ListVPCs lists one page of NICo VPCs. The filter can narrow by site, status,
// search query, and requested relation expansion.
func (c *client) ListVPCs(ctx context.Context, filter VPCFilter) ([]*VPC, error) {
	var vpcs []*VPC
	query := valuesForVPCFilter(filter)
	setPagination(query, filter.PageNumber, filter.PageSize)
	if err := c.doJSON(ctx, "GET", "nico/vpc", query, nil, &vpcs, http.StatusOK); err != nil {
		return nil, err
	}
	return vpcs, nil
}

// CreateVPC asks NICo to create a VPC, optionally using a caller-supplied ID.
func (c *client) CreateVPC(ctx context.Context, createRequest VPCCreateRequest) (*VPC, error) {
	if err := createRequest.Validate(); err != nil {
		return nil, fmt.Errorf("validate create VPC request: %w", err)
	}

	var vpc VPC
	if err := c.doJSON(ctx, http.MethodPost, "nico/vpc", nil, createRequest, &vpc, http.StatusCreated); err != nil {
		return nil, err
	}
	return &vpc, nil
}

// CreateVPCPeering asks NICo to create a bidirectional VPC peering.
func (c *client) CreateVPCPeering(ctx context.Context, createRequest VPCPeeringCreateRequest) (*VPCPeering, error) {
	var peering VPCPeering
	if err := c.doJSON(ctx, "POST", "nico/vpc-peering", nil, createRequest, &peering, http.StatusCreated); err != nil {
		return nil, err
	}
	return &peering, nil
}

// ListVPCPeerings lists one page of NICo VPC peerings.
func (c *client) ListVPCPeerings(ctx context.Context, filter VPCPeeringFilter) ([]*VPCPeering, error) {
	var peerings []*VPCPeering
	query := valuesForVPCPeeringFilter(filter)
	setPagination(query, filter.PageNumber, filter.PageSize)
	if err := c.doJSON(ctx, "GET", "nico/vpc-peering", query, nil, &peerings, http.StatusOK); err != nil {
		return nil, err
	}
	return peerings, nil
}

// GetVPCPeering fetches a single NICo VPC peering by ID.
func (c *client) GetVPCPeering(ctx context.Context, peeringID string) (*VPCPeering, error) {
	var peering VPCPeering
	if err := c.doJSON(ctx, "GET", "nico/vpc-peering/"+url.PathEscape(peeringID), nil, nil, &peering, http.StatusOK); err != nil {
		return nil, err
	}
	return &peering, nil
}

// DeleteVPCPeering asks NICo to delete a VPC peering by ID.
func (c *client) DeleteVPCPeering(ctx context.Context, peeringID string) error {
	return c.doJSON(ctx, "DELETE", "nico/vpc-peering/"+url.PathEscape(peeringID), nil, nil, nil, http.StatusNoContent)
}

func (c *client) doJSON(ctx context.Context, method, apiPath string, query url.Values, requestBody, responseBody any, expectedStatus int) error {
	if relay := c.agentRelay(); relay != nil {
		return relay.doJSON(ctx, method, c.scopedAPIPath(apiPath), query, requestBody, responseBody, expectedStatus)
	}
	resp, err := c.Do(ctx, method, apiPath, query, requestBody)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return &notFoundError{msg: fmt.Sprintf("%s %s: status 404: %s", method, apiPath, truncate(respBody, maxErrorResponseBodyBytes))}
	}
	if resp.StatusCode == http.StatusConflict {
		return &conflictError{msg: fmt.Sprintf("%s %s: status 409: %s", method, apiPath, truncate(respBody, maxErrorResponseBodyBytes))}
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return &unauthorizedError{msg: fmt.Sprintf("%s %s: status 401: %s", method, apiPath, truncate(respBody, maxErrorResponseBodyBytes))}
	}
	if resp.StatusCode == http.StatusForbidden {
		return &forbiddenError{msg: fmt.Sprintf("%s %s: status 403: %s", method, apiPath, truncate(respBody, maxErrorResponseBodyBytes))}
	}
	if resp.StatusCode != expectedStatus {
		// Typed rather than a bare fmt.Errorf so classifyNICoActivityError can
		// see the status: a 4xx is a request the caller must change, and
		// retrying it just re-issues the same bad request until the policy
		// gives up. The message is unchanged.
		return &httpResponseError{
			operation:  method + " " + apiPath,
			statusCode: resp.StatusCode,
			body:       truncate(respBody, maxErrorResponseBodyBytes),
		}
	}
	if responseBody == nil {
		return nil
	}
	if len(respBody) == 0 {
		return fmt.Errorf("%s %s: empty response body", method, apiPath)
	}
	if err := json.Unmarshal(respBody, responseBody); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func (c *client) apiURL(apiPath string, query url.Values) string {
	u := fmt.Sprintf("%s/%s",
		strings.TrimRight(c.cfg.RESTBaseURL, "/"),
		c.scopedAPIPath(apiPath))
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (c *client) scopedAPIPath(apiPath string) string {
	return fmt.Sprintf("v2/org/%s/%s", url.PathEscape(c.cfg.Org), strings.TrimLeft(apiPath, "/"))
}

func valuesForVPCFilter(filter VPCFilter) url.Values {
	query := url.Values{}
	if filter.SiteID != "" {
		query.Add("siteId", filter.SiteID)
	}
	if filter.Query != "" {
		query.Set("query", filter.Query)
	}
	if filter.Status != "" {
		query.Add("status", filter.Status)
	}
	for _, relation := range filter.IncludeRelations {
		query.Add("includeRelation", relation)
	}
	return query
}

func valuesForInstanceFilter(filter InstanceFilter) url.Values {
	query := url.Values{}
	if filter.VPCID != "" {
		query.Set("vpcId", filter.VPCID)
	}
	if filter.SiteID != "" {
		query.Set("siteId", filter.SiteID)
	}
	if filter.Status != "" {
		query.Add("status", filter.Status)
	}
	for _, relation := range filter.IncludeRelations {
		query.Add("includeRelation", relation)
	}
	return query
}

func valuesForVPCPeeringFilter(filter VPCPeeringFilter) url.Values {
	query := url.Values{}
	if filter.SiteID != "" {
		query.Set("siteId", filter.SiteID)
	}
	if filter.IsMultiTenant != nil {
		query.Set("isMultiTenant", strconv.FormatBool(*filter.IsMultiTenant))
	}
	for _, relation := range filter.IncludeRelations {
		query.Add("includeRelation", relation)
	}
	return query
}

func setPagination(query url.Values, pageNumber, pageSize int) {
	if pageNumber <= 0 {
		pageNumber = defaultPageNumber
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	query.Set("pageNumber", strconv.Itoa(pageNumber))
	query.Set("pageSize", strconv.Itoa(pageSize))
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "...(truncated)"
}

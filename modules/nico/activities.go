// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nico

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	nicogrpc "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc"
	nicorest "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/ssaauth"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/sshexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/vaultssh"
)

// dataHallEntry holds the REST and gRPC clients available for one data hall.
type dataHallEntry struct {
	cluster      string
	maestroVPCID string
	client       *client
	admin        *adminClient
	// agentCallHome distinguishes a hall that can never have an Agent session
	// (direct — a permanent route failure) from one whose Agent is merely
	// reconnecting (retryable). The dispatcher reports both as a missing
	// session, so the route must be classified before dialing.
	agentCallHome bool
}

// restClient returns the configured NICo REST client or a non-retryable error.
func (dh *dataHallEntry) restClient() (*client, error) {
	if dh.client == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("nico REST client not configured for data hall %q", dh.cluster),
			"nico_client_unavailable", nil,
		)
	}
	return dh.client, nil
}

// grpcClient returns the configured NICo gRPC client or a non-retryable error.
func (dh *dataHallEntry) grpcClient() (*adminClient, error) {
	if dh.admin == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("nico admin gRPC client not configured for data hall %q", dh.cluster),
			"nico_admin_unavailable", nil,
		)
	}
	return dh.admin, nil
}

// nicoActivityMetrics groups the module's observability instruments apart
// from the functional members of activities.
type nicoActivityMetrics struct {
	dpuPowerRequests       metric.Int64Counter
	dpuReprovisionRequests metric.Int64Counter
	// sshDialDuration is the latency signal for the tunnel dial plus SSH
	// handshake; a slow Agent hop is invisible in command output because the
	// detached command's runtime dwarfs it.
	sshDialDuration metric.Float64Histogram
	// sshDials counts dial outcomes; repeated "exhausted" means the fan-out is
	// wider than the Agent's tunnel cap. sshCancellationCleanups mirrors the
	// ssh module's cleanup metric.
	sshDials                metric.Int64Counter
	sshCancellationCleanups metric.Int64Counter
}

// activities holds the configured per-data-hall connections.
type activities struct {
	halls                 []dataHallEntry
	waitForVPCPeeringPoll func(context.Context) error
	screeningImage        ScreeningImageConfig
	// manifestClient fetches the screening image manifest from the image
	// store, which is not NICo and takes no NICo credential.
	manifestClient        *http.Client
	dpuRemediationEnabled bool
	metrics               nicoActivityMetrics
	// sshSigner reads Vault SSH certificate-authority material and signs
	// per-connection certificates; nil when [modules.nico.ssh] is not
	// configured, as is sshConfig. sshUserCAMount names the mount holding the
	// user CA — user and host CAs will live on separate mounts.
	sshSigner      sshCertAuthoritySource
	sshUserCAMount string
	sshConfig      *SSHConfig
	// callHomeDispatcher opens tunnels for SSH; the per-hall clients hold their own
	// reference for REST and gRPC relay. Nil in direct-only deployments.
	callHomeDispatcher CallHomeDispatcher
}

func newActivities(cfg *ModuleConfig, dispatchers ...CallHomeDispatcher) (*activities, error) {
	var callHomeDispatcher CallHomeDispatcher
	if len(dispatchers) > 0 {
		callHomeDispatcher = dispatchers[0]
	}

	dpuPowerRequests, err := otel.GetMeterProvider().Meter("maestro-nico").Int64Counter(
		"maestro_nico_dpu_power_requests_total", metric.WithDescription("Guarded NICo DPU power requests by outcome"),
	)
	if err != nil {
		return nil, fmt.Errorf("create DPU power request counter: %w", err)
	}
	dpuReprovisionRequests, err := otel.GetMeterProvider().Meter("maestro-nico").Int64Counter(
		"maestro_nico_dpu_reprovision_requests_total", metric.WithDescription("Guarded host-scoped DPU reprovision attempts by mode and outcome"),
	)
	if err != nil {
		return nil, fmt.Errorf("create DPU reprovision request counter: %w", err)
	}
	sshDialDuration, err := otel.GetMeterProvider().Meter("maestro-nico").Float64Histogram(
		"maestro_nico_ssh_dial_duration_seconds",
		metric.WithDescription("Time to open the Agent tunnel and complete the SSH handshake, by outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(sshexec.NetworkLatencyBucketBoundaries...),
	)
	if err != nil {
		return nil, fmt.Errorf("create SSH dial duration histogram: %w", err)
	}
	sshDials, err := otel.GetMeterProvider().Meter("maestro-nico").Int64Counter(
		"maestro_nico_ssh_dials_total", metric.WithDescription("SSH dials through the Agent tunnel by outcome"),
	)
	if err != nil {
		return nil, fmt.Errorf("create SSH dial counter: %w", err)
	}
	sshCancellationCleanups, err := otel.GetMeterProvider().Meter("maestro-nico").Int64Counter(
		"maestro_nico_ssh_cancellation_cleanups_total", metric.WithDescription("SSH cancellation cleanups by outcome"),
	)
	if err != nil {
		return nil, fmt.Errorf("create SSH cancellation cleanup counter: %w", err)
	}
	a := &activities{
		waitForVPCPeeringPoll: waitForVPCPeeringPoll,
		screeningImage:        cfg.ScreeningImage,
		manifestClient:        newScreeningManifestClient(),
		dpuRemediationEnabled: cfg.EnableDPURemediation,
		metrics: nicoActivityMetrics{
			dpuPowerRequests:        dpuPowerRequests,
			dpuReprovisionRequests:  dpuReprovisionRequests,
			sshDialDuration:         sshDialDuration,
			sshDials:                sshDials,
			sshCancellationCleanups: sshCancellationCleanups,
		},
		callHomeDispatcher: callHomeDispatcher,
	}

	// Initialize the shared token source when the first direct REST hall needs it.
	var tokens *ssaauth.TokenSource

	for _, dh := range cfg.DataHalls {
		if dh.AgentCallHome && callHomeDispatcher == nil {
			return nil, errors.New("Agent call-home dispatcher is required")
		}

		var restClient *client
		if dh.restEnabled() {
			if !dh.AgentCallHome && dh.AgentRESTURL == "" && tokens == nil {
				tokens, err = ssaauth.NewTokenSource(ssaauth.Config{
					TokenURL:         cfg.SSATokenURL,
					ClientID:         cfg.ClientID,
					ClientSecret:     cfg.ClientSecret,
					ClientSecretPath: cfg.ClientSecretPath,
					Scope:            cfg.scope(),
					RequestTimeout:   cfg.requestTimeout(),
				})
				if err != nil {
					return nil, err
				}
			}
			restClient = newClient(cfg.resolveRESTConfig(dh), tokens)
			if dh.AgentCallHome {
				restClient.callHome = &callHomeRESTClient{
					dispatcher:     callHomeDispatcher,
					cluster:        dh.Cluster,
					requestTimeout: cfg.requestTimeout(),
				}
			}
		}

		var admin *adminClient
		if dh.grpcEnabled() {
			if dh.AgentCallHome {
				admin = newCallHomeAdminClient(callHomeDispatcher, dh.Cluster)
			} else {
				admin = newAdminClient(cfg.resolveGRPCConfig(dh))
			}
		}

		a.halls = append(a.halls, dataHallEntry{
			cluster:       dh.Cluster,
			maestroVPCID:  dh.MaestroVPCID,
			client:        restClient,
			admin:         admin,
			agentCallHome: dh.AgentCallHome,
		})
	}

	// Built at module load so a bad Vault config fails at boot, not on the
	// first activity.
	if cfg.SSH != nil {
		vaultCfg := cfg.SSH.vaultConfig()
		signer, err := vaultssh.NewSignerSource(vaultCfg)
		if err != nil {
			return nil, fmt.Errorf("build ssh signer source: %w", err)
		}
		a.sshSigner = signer
		a.sshUserCAMount = vaultCfg.Mount
		a.sshConfig = cfg.SSH
	}
	return a, nil
}

// dataHallParamDoc is the shared Starlark documentation for the routing
// parameter every NICo-backed binding takes first.
const dataHallParamDoc = "Configured data hall (connection) name. Every call touches exactly this connection."

// routeEntry selects a configured connection. An empty name selects the sole
// configured data hall; with multiple halls, callers must choose explicitly.
// An unknown name is refused before any I/O.
func (a *activities) routeEntry(dataHall string) (*dataHallEntry, error) {
	if dataHall == "" {
		if len(a.halls) == 1 {
			return &a.halls[0], nil
		}
		return nil, routeError("data_hall is required; configured: " + a.hallNames())
	}
	for i := range a.halls {
		if a.halls[i].cluster == dataHall {
			return &a.halls[i], nil
		}
	}
	return nil, routeError(fmt.Sprintf("unknown data hall %q (configured: %s)", dataHall, a.hallNames()))
}

// resolveGRPCClient rejects a configured REST-only hall instead of silently
// sending its request through a different hall's gRPC connection.
func (a *activities) resolveGRPCClient(dataHall string) (nicogrpc.RPCClient, error) {
	entry, err := a.routeEntry(dataHall)
	if err != nil {
		return nil, err
	}
	return entry.grpcClient()
}

// resolveRESTClient selects the REST connection without changing native site scope.
func (a *activities) resolveRESTClient(dataHall string) (nicorest.RESTClient, error) {
	entry, err := a.routeEntry(dataHall)
	if err != nil {
		return nil, err
	}
	return entry.restClient()
}

// routeMachine routes exactly like routeEntry and then reads the machine from
// that one connection.
func (a *activities) routeMachine(ctx context.Context, dataHall, machineID string) (*dataHallEntry, *Machine, error) {
	entry, err := a.routeEntry(dataHall)
	if err != nil {
		return nil, nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, nil, err
	}
	machine, err := client.GetMachine(ctx, machineID)
	return entry, machine, err
}

// routeError carries no cause on purpose: an unknown data hall must not read
// as a missing resource to callers that treat a NICo 404 as a soft outcome.
func routeError(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, nicoAPIErrorType, nil)
}

// routeDataHall records the chosen connection or rejection so a replay never
// consults changed module configuration. Activities still require a currently
// configured connection when they execute; the marker does not retain one.
func (m *Module) routeDataHall(ctx workflow.Context, dataHall string) (string, error) {
	return common.RecordDataHallRoute(ctx, dataHall, m.activities.resolveDataHall)
}

func (a *activities) resolveDataHall(dataHall string) (string, error) {
	entry, err := a.routeEntry(dataHall)
	if err != nil {
		return "", err
	}

	return entry.cluster, nil
}

func (a *activities) hallNames() string {
	names := make([]string, len(a.halls))
	for i, h := range a.halls {
		names[i] = h.cluster
	}
	return strings.Join(names, ", ")
}

// nonRetryableIfForbidden marks a 403 as non-retryable (no permission) but leaves a 401 retryable (transient token refresh).
func nonRetryableIfForbidden(err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, new(*forbiddenError)) {
		return temporal.NewNonRetryableApplicationError(err.Error(), "nico_rest_forbidden", err)
	}
	return err
}

// ListMachinesActivity lists the machines of exactly one named data hall and
// stamps each with that label.
func (a *activities) ListMachinesActivity(ctx context.Context, args ListMachinesArgs) (*ListMachinesResult, error) {
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	return a.listFromEntry(ctx, entry, args.SiteID)
}

func (a *activities) listFromEntry(ctx context.Context, entry *dataHallEntry, siteID string) (*ListMachinesResult, error) {
	log := activity.GetLogger(ctx)
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	machines, err := client.ListMachines(ctx, siteID)
	if err != nil {
		log.Info("nico.list_machines: error", "cluster", entry.cluster, "error", err.Error())
		return &ListMachinesResult{
			Success: false,
			Error:   err.Error(),
			Cluster: entry.cluster,
		}, err
	}
	for _, m := range machines {
		m.DataHall = entry.cluster
	}
	log.Info("nico.list_machines: ok", "cluster", entry.cluster, "count", len(machines))
	return &ListMachinesResult{
		Success:  true,
		Cluster:  entry.cluster,
		Machines: machines,
		Count:    len(machines),
	}, nil
}

// GetMachine fetches one NICo machine through the named data hall.
func (m *Module) GetMachine(ctx workflow.Context, args GetMachineArgs) (*GetMachineResult, error) {
	dataHall, err := m.routeDataHall(ctx, args.DataHall)
	if err != nil {
		return nil, err
	}
	args.DataHall = dataHall
	result, err := m.getMachineActFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("get_machine activity failed: %w", err)
	}
	return result, nil
}

func (a *activities) GetMachineActivity(ctx context.Context, args GetMachineArgs) (*GetMachineResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	machine, err := client.GetMachine(ctx, args.MachineID)
	if err != nil {
		log.Info("nico.get_machine: error", "cluster", entry.cluster, "machine_id", args.MachineID, "error", err.Error())
		return &GetMachineResult{
			Success: false,
			Error:   err.Error(),
			Cluster: entry.cluster,
		}, err
	}
	machine.DataHall = entry.cluster
	log.Info("nico.get_machine: ok", "cluster", entry.cluster, "machine_id", args.MachineID)
	return &GetMachineResult{
		Success: true,
		Cluster: entry.cluster,
		Machine: machine,
	}, nil
}

// FindMachineArgs names the machine to find.
type FindMachineArgs struct {
	MachineID string `json:"machine_id"`
}

// FindMachineActivity asks every data hall with a REST client for the
// machine and returns the first hall that answers with it. The halls are
// asked at the same time, and the first hit cancels the other requests, so a
// slow hall does not hold up the answer. A hall that answers "not found" is a
// miss. If a hall fails in any other way and no hall has the machine, the
// activity returns an error, because the failed hall may be the one that has
// it.
func (a *activities) FindMachineActivity(ctx context.Context, args FindMachineArgs) (*GetMachineResult, error) {
	log := activity.GetLogger(ctx)
	if args.MachineID == "" {
		return nil, nonRetryableNICoError(errors.New("machine_id is required"))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type hallReply struct {
		hall    int
		machine *Machine
		err     error
	}
	// The buffer lets every request finish after an early return.
	replies := make(chan hallReply, len(a.halls))
	var asked []string
	for i := range a.halls {
		if a.halls[i].client == nil {
			continue
		}
		asked = append(asked, a.halls[i].cluster)
		go func(hall int) {
			machine, err := a.halls[hall].client.GetMachine(ctx, args.MachineID)
			replies <- hallReply{hall: hall, machine: machine, err: err}
		}(i)
	}

	errs := make([]error, len(a.halls))
	for range asked {
		reply := <-replies
		if reply.err == nil {
			cluster := a.halls[reply.hall].cluster
			reply.machine.DataHall = cluster
			log.Info("nico.find_machine: ok", "cluster", cluster, "machine_id", args.MachineID)
			return &GetMachineResult{Success: true, Cluster: cluster, Machine: reply.machine}, nil
		}
		errs[reply.hall] = reply.err
	}

	var failed error
	forbiddenOnly := true
	for i, hallErr := range errs {
		if hallErr == nil || errors.As(hallErr, new(*notFoundError)) {
			continue
		}
		failed = errors.Join(failed, fmt.Errorf("data hall %q: %w", a.halls[i].cluster, hallErr))
		forbiddenOnly = forbiddenOnly && errors.As(hallErr, new(*forbiddenError))
	}
	if failed != nil {
		err := fmt.Errorf("find machine %q: %w", args.MachineID, failed)
		log.Info("nico.find_machine: error", "machine_id", args.MachineID, "error", err.Error())
		// A 403 does not clear on a retry. Any other failure may.
		if forbiddenOnly {
			return nil, nonRetryableIfForbidden(err)
		}
		return nil, err
	}
	if len(asked) == 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			"nico REST client not configured for any data hall", "nico_client_unavailable", nil,
		)
	}
	log.Info("nico.find_machine: not found", "machine_id", args.MachineID, "asked", asked)
	return &GetMachineResult{
		Error: fmt.Sprintf("no configured data hall has machine %q (asked %s)", args.MachineID, strings.Join(asked, ", ")),
	}, nil
}

// FindMachine finds the data hall whose NICo knows the machine and returns
// the machine from that hall. Each data hall runs its own NICo, so a caller
// that holds only a machine ID cannot know which hall to ask. A machine that
// no hall knows comes back as a result with Success false, not an error.
func (m *Module) FindMachine(ctx workflow.Context, machineID string) (*GetMachineResult, error) {
	result, err := m.findMachineActFn(ctx, FindMachineArgs{MachineID: machineID}).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("find_machine activity failed: %w", err)
	}
	return result, nil
}

// PowerActivity sends a Redfish power action via the NICo REST surface
// (PATCH nico/machine/{id}/power) using the SSA bearer-token client, avoiding
// the admin gRPC mTLS/CA trust path.
func (a *activities) PowerActivity(ctx context.Context, args AdminPowerArgs) (*AdminPowerResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	if err := client.MachinePowerControl(ctx, args.MachineID, args.Action, args.AcknowledgeAttachedInstance); err != nil {
		log.Info("nico.power: error", "cluster", entry.cluster, "machine_id", args.MachineID, "action", args.Action, "acknowledge_attached_instance", args.AcknowledgeAttachedInstance, "error", err.Error())
		return &AdminPowerResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Action:    args.Action,
		}, nonRetryableIfForbidden(err)
	}
	log.Info("nico.power: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "action", args.Action, "acknowledge_attached_instance", args.AcknowledgeAttachedInstance)
	return &AdminPowerResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
		Action:    args.Action,
	}, nil
}

// HealthOverrideAdd puts a health report override on one NICo machine through
// the named data hall. Adding an override that is already there replaces it,
// so a repeated call is safe.
func (m *Module) HealthOverrideAdd(ctx workflow.Context, args HealthOverrideAddArgs) (*HealthOverrideAddResult, error) {
	dataHall, err := m.routeDataHall(ctx, args.DataHall)
	if err != nil {
		return nil, err
	}
	args.DataHall = dataHall
	result, err := m.healthOverrideAddRESTActFn(ctx, args).Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("health_override_add_rest activity failed: %w", err)
	}
	return result, nil
}

// HealthOverrideAddRESTActivity inserts a health report override via the NICo
// REST surface (PUT nico/machine/{id}/health-report) using the SSA bearer-token
// client, avoiding the admin gRPC mTLS/CA trust path.
func (a *activities) HealthOverrideAddRESTActivity(ctx context.Context, args HealthOverrideAddArgs) (*HealthOverrideAddResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	request, err := buildHealthOverrideREST(args.Template)
	if err != nil {
		return &HealthOverrideAddResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Template:  args.Template,
		}, temporal.NewNonRetryableApplicationError(err.Error(), "invalid_input", err)
	}
	if err := client.HealthReportOverrideAdd(ctx, args.MachineID, request); err != nil {
		log.Info("nico.health_override_add_rest: error", "cluster", entry.cluster, "machine_id", args.MachineID, "template", args.Template, "error", err.Error())
		return &HealthOverrideAddResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Template:  args.Template,
		}, nonRetryableIfForbidden(err)
	}
	log.Info("nico.health_override_add_rest: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "template", args.Template)
	return &HealthOverrideAddResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
		Template:  args.Template,
	}, nil
}

// HealthOverrideRemoveRESTActivity removes a health report override via the NICo
// REST surface (DELETE nico/machine/{id}/health-report/{source}) using the SSA
// bearer-token client, avoiding the admin gRPC mTLS/CA trust path.
func (a *activities) HealthOverrideRemoveRESTActivity(ctx context.Context, args HealthOverrideRemoveArgs) (*HealthOverrideRemoveResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	source, err := templateToSource(args.Template)
	if err != nil {
		return &HealthOverrideRemoveResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Template:  args.Template,
		}, temporal.NewNonRetryableApplicationError(err.Error(), "invalid_input", err)
	}
	if err := client.HealthReportOverrideRemove(ctx, args.MachineID, source); err != nil {
		log.Info("nico.health_override_remove_rest: error", "cluster", entry.cluster, "machine_id", args.MachineID, "template", args.Template, "error", err.Error())
		return &HealthOverrideRemoveResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Template:  args.Template,
		}, nonRetryableIfForbidden(err)
	}
	log.Info("nico.health_override_remove_rest: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "template", args.Template)
	return &HealthOverrideRemoveResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
		Template:  args.Template,
	}, nil
}

// BmcResetRESTActivity resets a machine's BMC via the NICo REST surface
// (PATCH nico/machine/{id}/bmc/reset) using the SSA bearer-token client,
// avoiding the admin gRPC mTLS/CA trust path.
func (a *activities) BmcResetRESTActivity(ctx context.Context, args BmcResetArgs) (*BmcResetResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	// acknowledgeAttachedInstance=true so BMC reset works on InUse machines
	// during breakfix.
	if err := client.BmcReset(ctx, args.MachineID, true); err != nil {
		log.Info("nico.bmc_reset_rest: error", "cluster", entry.cluster, "machine_id", args.MachineID, "error", err.Error())
		return &BmcResetResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
		}, classifySubmissionError(err)
	}
	log.Info("nico.bmc_reset_rest: ok", "cluster", entry.cluster, "machine_id", args.MachineID)
	return &BmcResetResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
	}, nil
}

// DpuReprovisionRestartRESTActivity triggers a DPU reprovisioning restart via
// the NICo REST surface (PATCH nico/machine/{id}/dpu/reprovision, mode=Restart)
// using the SSA bearer-token client, avoiding the admin gRPC mTLS/CA trust path.
func (a *activities) DpuReprovisionRestartRESTActivity(ctx context.Context, args DpuReprovisionRestartArgs) (*DpuReprovisionRestartResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	target, err := a.validateDpuTarget(ctx, client, args.dpuTargetRequest())
	if err != nil {
		return nil, err
	}
	// The REST endpoint only accepts a generic acknowledgement, so it cannot
	// atomically prove that the attached instance is still the one validated
	// above. Keep attached hosts out of this path; if an unassigned host is
	// allocated after validation, acknowledgeAttachedInstance=false makes NICo
	// reject the action at dispatch.
	if target.InstanceID != "" || target.TenantID != "" {
		return nil, dpuSafetyError("DPU reprovision restart does not support attached hosts without atomic instance identity enforcement")
	}
	if err := client.DpuReprovisionRestart(ctx, args.MachineID, args.AcknowledgeAttachedInstance); err != nil {
		log.Info("nico.dpu_reprovision_restart_rest: error", "cluster", entry.cluster, "machine_id", args.MachineID, "error", err.Error())
		return &DpuReprovisionRestartResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
		}, nonRetryableIfForbidden(err)
	}
	log.Info("nico.dpu_reprovision_restart_rest: ok", "cluster", entry.cluster, "machine_id", args.MachineID)
	return &DpuReprovisionRestartResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
	}, nil
}

// SetMaintenanceRESTActivity enables or disables maintenance mode on a machine via the NICo REST surface (PATCH nico/machine/{id} with setMaintenanceMode).
func (a *activities) SetMaintenanceRESTActivity(ctx context.Context, args SetMaintenanceArgs) (*SetMaintenanceResult, error) {
	log := activity.GetLogger(ctx)
	if args.Enable {
		msg := strings.TrimSpace(args.Message)
		if len(msg) < 5 || len(msg) > 256 {
			err := fmt.Errorf("maintenance message must be 5-256 characters when enabling maintenance (got %d)", len(msg))
			return &SetMaintenanceResult{
				Success:   false,
				Error:     err.Error(),
				MachineID: args.MachineID,
				Enabled:   args.Enable,
			}, temporal.NewNonRetryableApplicationError(err.Error(), "invalid_input", err)
		}
		args.Message = msg
	}
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	if _, err := client.SetMaintenance(ctx, args.MachineID, args.Enable, args.Message); err != nil {
		log.Info("nico.set_maintenance_rest: error", "cluster", entry.cluster, "machine_id", args.MachineID, "enable", args.Enable, "error", err.Error())
		return &SetMaintenanceResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
			Enabled:   args.Enable,
		}, nonRetryableIfForbidden(err)
	}
	log.Info("nico.set_maintenance_rest: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "enable", args.Enable)
	return &SetMaintenanceResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
		Enabled:   args.Enable,
		Message:   args.Message,
	}, nil
}

func (a *activities) StatusHistoryActivity(ctx context.Context, args StatusHistoryArgs) (*StatusHistoryResult, error) {
	log := activity.GetLogger(ctx)
	entry, err := a.routeEntry(args.DataHall)
	if err != nil {
		return nil, err
	}
	client, err := entry.restClient()
	if err != nil {
		return nil, err
	}
	entries, err := client.StatusHistory(ctx, args.MachineID, args.Limit)
	if err != nil {
		log.Info("nico.status_history: error", "cluster", entry.cluster, "machine_id", args.MachineID, "error", err.Error())
		return &StatusHistoryResult{
			Success:   false,
			Error:     err.Error(),
			Cluster:   entry.cluster,
			MachineID: args.MachineID,
		}, err
	}
	log.Info("nico.status_history: ok", "cluster", entry.cluster, "machine_id", args.MachineID, "count", len(entries))
	return &StatusHistoryResult{
		Success:   true,
		Cluster:   entry.cluster,
		MachineID: args.MachineID,
		Entries:   entries,
		Count:     len(entries),
	}, nil
}

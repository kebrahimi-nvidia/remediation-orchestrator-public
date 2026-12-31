# touchless

Orchestration primitives for spec-defined screen test pipelines. A pure-data
spec describes the pipeline's shape; pure planners decide; a thin executor
performs planned actions through capability interfaces; per-platform wrappers
implement those interfaces. Why a behavior is the way it is lives as a
comment at the code it governs. This file is the map: where things live, the
model a change must keep, and where to add things.

Member states are not stored: each tick re-derives them. The recorder writes
a node-state projection, and a tick reads it back only through
`RecordedStories` (to thin its own records) and `RoutedNodes` (the routing
read).

## Layer map

```
engine (Starlark)              sequences the primitives
  └─ Module primitives         compose: fetch, then plan, then run
       module.go tick.go engine.go engine_print.go
       engine_execute.go engine_execute_judge.go engine_execute_pairs.go
       engine_execute_perform.go
       engine_select.go engine_walk.go
       engine_reconcile.go engine_reconcile_marked.go engine_reconcile_strays.go
       engine_flush.go
       ├─ planners             decide  — pure, evidence in / actions out
       │    decisions.go routing.go discovery.go evidence.go gates.go
       │    gate_conditions.go participants.go launch.go grouping.go graph.go
       │    phase.go pipeline_spec.go spec.go roles.go bindings.go reconcile.go
       ├─ executor             perform — plans in, capability calls out
       │    mechanics.go (also home of the capability interfaces = the seam)
       │    screentest_module.go (the interface wrappers call the parent screentest module through)
       └─ wrappers             the seam's implementing half
            slurm_adapter.go slurm_bindings.go slurm_classification.go
            slurm_placement.go
            nico_adapter.go nico_bindings.go nico_classification.go
            nico_placement.go
            kubernetes_adapter.go kubernetes_bindings.go
            kubernetes_classification.go kubernetes_placement.go
            bcm_health.go
            launcher.go dispatch.go recorder.go registry.go notifier.go metrics.go
            printer.go eligible_nodes.go screentest_reads.go operator_inputs.go
            sim_assembly.go slurm_sim_api.go (assembly entry points for
            simulator-backed harnesses)
```

types.go holds the shared vocabularies; config.go holds the per-cluster
config and the platform registry. spec_shape.go is the read-only projection
of a registered spec for readers outside the engine, such as the pipeline
page: it parses with spec.go and plans nothing.

Planners take no `workflow.Context` and import no Temporal SDK. They never
touch the platform, the DB, or Temporal. Wrappers never make pipeline
decisions. `platform_imports_test.go` enforces the file half of this:

- Only `slurm_`-prefixed files may import the slurm module, only
  `nico_`-prefixed files the nico module, only `kubernetes_`-prefixed files
  the kubernetes module, and only `bcm_`-prefixed files the bcm module
  (`platformImportPrefixes`).
- Each planner file imports only the standard library and the packages
  listed for it in `plannerImports`, and no planner mentions `TickContext`.
- Every production file sits in exactly one of `plannerImports` and
  `nonPlannerFiles`, so a new file must be placed in one of them.

module.go registers the primitives the Starlark engine sequences:
`begin_tick`, `resolve_spec`, `discover_and_classify`, `select_ready_nodes`,
`reconcile_placement`, `execute_test_rounds`, `flush_notifications`, and
`run_pipeline` (the whole per-tick sequence in one call).

## The spec

### Pipeline shape

A spec's phases form one linear chain: one entry phase, each phase passing to
at most one next phase, ending in a terminal phase that declares `to_role`.
Loading refuses:

- a cycle, since a node on it would retest forever (`invertEdges`, graph.go);
- a merge where two phases pass to the same phase, since the readiness gate
  accounts one prerequisite (`assignPrerequisites`, spec.go);
- more than one entry phase, since a node's owed phase needs exactly one walk
  root (`entryPhase`, pipeline_spec.go);
- a phase with neither an `on_pass` edge nor a terminal `to_role`, since a
  passing node would have no defined future (`validateDeclaredPassMechanisms`,
  graph.go).

`on_fail` targets roles, not phases, so failures never branch the phase graph.
Supporting merges or parallel chains means teaching the readiness gate and the
evidence walk (`entryPhase`, `prerequisiteOf`) to account more than one
upstream phase first.

### Example

A two-phase spec, SNST then MNST, with MNST terminal
(`on_pass: {"to_role": "healthy"}`) so the excerpt is a complete spec that
loads.

```python
{
    "name": "example",
    "suites": {
        "snst": {"script_name": "screen.star", "workflow_name": "screen_snst_phase"},
        "mnst": {"script_name": "screen.star", "workflow_name": "screen_fast_in_domain_phase"},
    },
    "bindings": {
        "role_bindings": {
            "screening": "oos_val_screentest_reservation",
            "failed": "oos_val_screentest_failed_reservation",
            "healthy": "oos_val_screentest_healthy_node_reservation",
        },
        "role_intake_policy": {"failed": "quiesced", "healthy": "none"},
        "notification_channel": "screentest-notifications",
    },
    "hold_policy": {"failed": "never"},
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "node"},
            "launch": {"unit": "domain", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "on_pass": {"to": "MNST", "via": "history"},
            "on_fail": {"node": {"to_role": "failed"}},
        },
        {
            "name": "MNST",
            "role": "screening",
            "suite": "mnst",
            "grouping": {"unit": "domain"},
            "launch": {"unit": "domain", "mode": "all_or_nothing"},
            "min_nodes": 12,
            "max_test_runs": 3,
            "on_pass": {"to_role": "healthy"},
            "on_fail": {"node": {"to_role": "failed"}},
        },
    ],
}
```

- `name`: the pipeline's identity and the one tag its runs carry (see
  Scope), so it must be a legal phase name of at most 128 characters, the
  run-tag length limit.
- `suites` (top level): each named suite is one validator test dict
  (`script_name`, `workflow_name`, and optionally `advisory_on_failure`,
  `tags`, `invocations`, `framework_config`, `framework_name`). Every
  declared suite must be named by a phase, and no suite runs at two phases.
- `framework_name` (on a suite): an optional framework name for a suite
  with `invocations`, copied to dispatch `framework.name`. A dispatch validator
  can register `framework_name` to reject a different declared name before
  execution. Results report the version that ran.
- `framework_config` (on a suite): an optional dict of run-wide settings for
  a suite with `invocations`. Touchless copies it to
  `test_invocation.framework_config` in each Dispatch message for that suite.
  The receiving framework interprets the settings.
- `suite` (on a phase): the name of the one suite the phase runs, a
  non-empty string; a phase without `suite` is refused. Several tests
  on one validator are one dispatch suite's `invocations`, and different
  validators are separate phases. Suite keys and the phases' references to
  them are trimmed and upper-cased like phase names, so `"snst"` and
  `"SNST"` name the same suite and two keys that normalise alike are
  refused. A dispatch run (a suite with `invocations`) records its phase's
  name as its `phase_name`, which one suite per phase makes unique. The
  suite key only matches a phase's reference to its suite: launch receipts
  and a dispatch suite's test label name the phase. A suite without
  `invocations` may take any key, but its validator
  (`script_name`/`workflow_name`) must back no other suite, since its
  evidence reads cannot tell suites apart; dispatch suites may share a
  validator.
- `advisory_on_failure`: a phase whose only suite is advisory is a trial
  phase. Any recorded outcome (passed, failed or canceled) passes the node,
  so it records results without ever gating graduation; a node with no
  recorded run yet waits for its launch. A launch covers its whole cohort,
  so a node that already has an outcome runs again when its group launches
  for an unrun member; that later outcome passes it the same way.
- `bindings.role_bindings`: the placement each role maps to (see Bindings). A
  testing role such as `screening` takes no `role_intake_policy` entry.
- `bindings.role_intake_policy`: the intake state each destination role
  delivers (see Bindings).
- `hold_policy`: `never` makes `failed` an `unhealthy_failure` role (see
  Roles); an awaited failure would declare `{"wait_seconds": N}` as its
  `hold_policy` entry instead, and its `on_fail` edge must then declare
  `on_return` (`credit` or `retest_phase`); a terminal phase cannot use
  `credit` (`validateReturnPolicies`, roles.go).
- `grouping.unit`: who is judged together; SNST judges per node, MNST per
  domain (see Grouping and launch units).
- `launch`: who is dispatched together and the dispatch floor; SNST launches
  per domain as soon as one node is ready (see Grouping and launch units).
- `min_nodes`: the quorum a group needs at the gate.
- `max_test_runs`: how many recorded runs, passes included, make a node's
  failing result at this phase final (`decideDisposition`, decisions.go).
- `on_pass`: `to` names the next phase and `via` how the node
  advances (`history` by the recorded pass alone with no move, `move` by
  relocating it to the next phase's placement); the
  terminal `to_role` graduates the node (see Pipeline shape). A terminal
  phase may also declare
  `"fitness_policy": {"policy_id": ..., "policy_version": ...}` (see Fitness
  decisions).
- `on_fail`: `node` is the one admitted level; `to_role` names the failure
  destination (see Roles).

### Fitness decisions

When a domain-grouped terminal phase declares `on_pass.fitness_policy`, every
tick that moves any of a domain's nodes out through the terminal `to_role`
asks the shared result store for one fitness decision on that domain, under
the named kept policy (`decideMovedFitness`, engine_execute_perform.go). The
subject is the domain, named by its label as a `NAME`, with every node the
phase knows in it as a member: the nodes moving now, the ones that left
earlier, and the ones that failed or are away in repair. Each member is named
by its durable `REGISTRY_ID` alone, never its hostname, since a hostname can
be reassigned to other hardware (`domainFitnessSubject`, fitness.go). The
pipeline's dispatches carry the same id, so the store maps a dispatched run's
results to the member. A domain whose nodes move over several ticks gets a
decision on each.

The decision follows a move that landed, so a failed move asks for none. A
failed decision joins the tick's errors without holding the move back, and it
is lost: nothing asks again until more of the domain's nodes move, which never
happens once the whole domain has left. A spec naming a policy refuses at
`begin_tick` unless the screentest module has a `shared_result_store_publisher`
configured, so a missing store stops the tick instead of losing every decision.
The store keeps a record per request, so a request retried after its answer
was lost keeps a second decision, and the outcome holds the last. The policy
must judge a `DOMAIN`; loading refuses the key on a phase that is not terminal,
not domain-grouped, or finishes in place, since nothing moves out of one.

### Roles

A loaded spec's roles class into one of four `roleClass` values (roles.go):

| class | meaning |
| --- | --- |
| `testing` | a phase runs in the role |
| `graduation_target` | a terminal `to_role` no phase runs in |
| `awaited_failure` | an on_fail destination, or a role its owner holds nodes in, that the pipeline holds groups for, on a declared wait |
| `unhealthy_failure` | a `hold_policy: never` role, whose occupants owe their groups nothing |

A `hold_policy` entry may also name a role no `on_fail` edge targets: the
placement a failure destination's owner moves a node to while it repairs it.
Such a role is bound in `bindings.role_bindings`, takes a
`bindings.role_intake_policy` entry like any non-testing role (`none`, since
nothing is delivered there), and is classed by its entry. A node found there
is in repair exactly as in the destination, counted from the same repair
start. Give it the destination's wait: a return is judged late against the
destination's wait (`returnedLate`, decisions.go). Without the role, a node
in an unbound placement is judged vanished and its group stops waiting for
it.

### Grouping and launch units

Each phase has two units (phase.go, spec.go). `grouping.unit` is who is
judged together: one cohort, one quorum, one verdict per group. `launch` is
who is dispatched together:

```
launch: {unit: domain, mode: all_or_nothing, combine: 2}
```

The units are `node`, `rack`, and `domain`. `launch.unit` is required and is
never finer than `grouping.unit`, so a group never splits across dispatches.
`launch.mode` only sets the dispatch floor (`available` at 1, `all_or_nothing` at the whole cohort, the default).
`launch.combine` (at least 2, not defined for a `node` launch unit) joins
that many launch units into one dispatch; a launch unit without enough
partners waits. SNST is the shape the split exists for: judged per node,
launched per domain.

A launch unit that waits for partners follows three rules
(`composeLaunches`, engine_execute_pairs.go; `partnerExpected`, launch.go):

1. A set formed this tick: the waiting unit is the rotation's leftover and
   stays silent.
2. A partner is on its way: it stays silent. That is any member outside the
   waiting units, at this phase or a phase that passes into it, that is
   `coming`, `due`, `held_by_others`, or `parked`.
3. Otherwise each waiting group raises `no_launch_partner`, which clears once
   the unit launches or a partner appears.

The check does not see a never-run node outside every testing role, and it
raises nothing when a phase that passes into this one was not judged earlier
in the tick.

### Bindings

The spec's `bindings` section (bindings.go) is validated once at load,
against the role set the phases and routing already derived. Each platform
parses its own block (`bindings.slurm` in slurm_bindings.go); a block for an
unwired platform is refused as an unknown key. The shared keys are
`role_bindings`, `release_roles`, `role_intake_policy`,
`notification_channel`, `max_parallel_tests`, and `check_bcm`.

A release role that is a failure destination needs a `role_intake_policy`
that hands the node to an owner, so `none` is refused there.

`bindings.kubernetes` (kubernetes_bindings.go) takes `fence_taint_key`
(required), the fence's taint key, and `tolerated_taint_keys`: the other taint
keys the validator's pods tolerate, which never make a node foreign. The list
defaults to none, so every other owner's NoSchedule or NoExecute taint blocks
launch. Each bound role's value must be a distinct Kubernetes label value, a
release role binds none, and a `quiesced` intake is refused.
`maintenance_request` is accepted only on a release role; Slurm and NICo
refuse it.

`bindings.nico` (nico_bindings.go) takes no keys. `role_bindings` binds
exactly one role, the testing role, and its value is the data hall. The
pipeline's nodes are the hall's instances that carry the screening claim
label. Every other role is a release role, because a node leaves the hall
only when its instance is deleted. `repair_request` is accepted only on a
failure destination; Slurm and Kubernetes refuse it.

### NICo nodes

- Population: the screentest module lists the hall's instances and keeps the
  ones with the screening claim label (`ClaimLabelScreeningClaimID` in the
  parent screentest module). The hostname and serial come from the node
  registry by NICo machine ID.
- Moves: a move starts one `screentest_release_node` workflow per node and
  does not wait for it. The workflow deletes the instance. It refuses an
  instance without the claim label.
- Outcome: the destination role's intake picks it (`nicoReleaseOutcome`,
  nico_bindings.go). `none` releases the node as passed. `repair_request`
  releases it as failed, and the workflow then raises the request-repair
  health override on the machine so break-fix takes it.
- Repeats: the workflow ID is fixed per instance. A start while a release for
  the instance is still running counts as delivered.

### Kubernetes nodes

- Role: label `nro.dgxc.nvidia.com/role=<value>` from `role_bindings`.
- Fence: a valueless NoSchedule taint under the spec's `fence_taint_key`,
  which the validator's pods tolerate. No cordon. The validator opts the node
  out of NVSentinel for each run; between runs NVSentinel may act on a held
  node, whose cordon reads as `ForeignTaint` until it lifts.
- Moves: fence, then label; release: unlabel, then lift the fence. Writes are
  per node with no rollback; a failed node is rejected with its step and cause
  and left for the next tick.
- Hand-in is the operator's job, from the REPL or kubectl; discovery only
  reads. A testing-role node missing the taint is `Unfenced`
  until the operator completes it:

  ```python
  nodes = ["node-a", "node-b"]
  kubernetes.bulk_add_taint(nodes, FENCE_TAINT_KEY)   # the spec's fence_taint_key; fence first
  kubernetes.bulk_set_node_labels(nodes, {"nro.dgxc.nvidia.com/role": "screening"})
  ```

  A node a failed release left tainted without a label reads as `ForeignTaint`
  until the operator lifts the fence by hand with `kubernetes.bulk_remove_taint`.
- Breakfix: a release role with the `maintenance_request` intake. Its move is a
  full release, then one batched `CreateMaintenanceRequests` call with a request
  per released node, named `screentest-<node>-<unix seconds>`. A failed request
  fails the node's move and leaves it released. Returns come back unlabelled by
  the engine's unplaced return path, which fences and labels them.
- Classification: NotReady, NoGPU, GPUUnhealthy, ForeignTaint, Unfenced. Rack and
  domain come from the topology provider, as on nico.

A minimal Kubernetes spec: one phase judged and launched per node. A failing
node moves to `failed`, keeping its fence so no workload lands on it, and is
written off (`hold_policy: never`). A passing node is released to `healthy`,
which binds no value, so the release takes the label and the fence off.

```python
{
    "name": "example-kubernetes",
    "suites": {
        "snst": {"script_name": "screen.star", "workflow_name": "screen_snst_phase"},
    },
    "bindings": {
        "role_bindings": {"screening": "screening", "failed": "failed"},
        "release_roles": ["healthy"],
        "role_intake_policy": {"failed": "none", "healthy": "none"},
        "notification_channel": "screentest-notifications",
        "kubernetes": {"fence_taint_key": "example.com/screentest"},
    },
    "hold_policy": {"failed": "never"},
    "phases": [
        {
            "name": "SNST",
            "role": "screening",
            "suite": "snst",
            "grouping": {"unit": "node"},
            "launch": {"unit": "node", "mode": "available"},
            "min_nodes": 1,
            "max_test_runs": 1,
            "on_pass": {"to_role": "healthy"},
            "on_fail": {"node": {"to_role": "failed"}},
        },
    ],
}
```

### Scope

A tick's pipeline scope is the script and workflow the call runs under
(`pipeline.ResolveRunningScope`), never a name the script passes. Its one
run-selection tag is the spec's `name`: every run the pipeline launches
carries it, and its evidence reads select by it alone. Runs keep their tag
forever, so renaming a pipeline resets its evidence, and a pipeline that takes
a name another once held inherits that history; never reuse a name. Whether a
tick is dry is its `dry_run` argument alone.

A live tick first records its pipeline in `screentest_pipelines` (keyed by
script and workflow, named by the spec's `name`, which no other pipeline of
the tenant may hold) and its spec, as the raw dict, in
`screentest_pipeline_specs` under the running script version
(`pipeline.RegisterPipeline`, ../pipeline/pipeline_registry.go). A failed
registration fails the tick; a dry tick records nothing. `begin_tick` then
mints the tick's run id (none on a dry run) and snapshots the tick: standing
notices, threshold overrides, launch tags, run participation, and the nodes
the routing record last sent to breakfix.

All schedules running the same script version of a pipeline must agree on the
phase chain and each phase's validator. Settings such as `min_nodes` can vary.
Dispatch evidence is scoped to the phase name, so renaming a suite key preserves
compatibility. A new script version can change the chain or its validators
under the same pipeline name.

The registered spec is the store's word on a pipeline's phases: the spec the
tenant's active script ticks with, or the newest recorded spec until that
script ticks (`specPhases`, ../pipeline/pipeline_registry.go). Threshold
override and eligible-node filter writes refuse a scope no tick has
registered. An override may name any phase of the spec and is filed at the
rack level for a rack-grouped phase, at the domain level otherwise; reads
mark it dangling if its phase is absent from the active spec or uses a different level. A
registered scope's transitions are held to its spec's phases and its resets
require a domain and hostnames; an unregistered scope's transitions are held
only to the phase token form.

## How a member is judged

### Member states

Every group member has one state per phase. The engine collects one
`memberFacts` record per member per phase (engine_select.go), `classifyMember`
(decisions.go) turns it into a verdict, and `judgeWork` assigns the state. The first rung that matches wins, and the order is meaning:

1. `ignored` (`vanished`): no role holds it and no routing record sent it
   away.
2. `moved_on`: it passed this phase and has since left the phase's role or
   begun later work (`passedOn`).
3. `ignored` by place: `written_off`, `handed_off`, `returned_late`, or
   `overdue`.
4. `coming`: in repair inside its wait, in an awaited failure destination or
   under an open remediation entry. The reason is the first that applies of
   `retest`, `routed`, `running`, `in_flight`, `repairing`.
5. `settled`: passed or credited at this phase.
6. `coming`: `retest`, `routed`, `running`, or `in_flight`.
7. `parked`: `canceled`, `unrouted`, or `retest_failed`; only an operator
   moves it on.
8. Live state: `ignored` (`excluded`) when the member is `NonLaunchable`,
   `held_by_others` when it is `Resolving` under someone else's drain or job;
   a `Launchable` member falls through to the next rung.
9. `stranded`: owes a phase its wider-than-node group already passed on
   past.
10. `due` when the work it owes is here, else `coming` (`upstream`).

A member counts toward its group only while the platform reports it
launchable and it owes this phase, or has `settled` or `moved_on` here
(`tallyGroup`, gates.go); a counted member that is `coming`,
`parked`, `moved_on`, or `ignored` never stands in for a due peer at quorum.
Launchability is a live fact, not a state.

A member's group label is `groupOf(NodeRef, unit)` (grouping.go): the node's
hostname, rack, or domain by unit, never a run row. The platform's hostname
rule supplies the rack and domain (`slurm_classification.go`). The nico
platform takes them from the screentest module's topology provider by the
node's hostname (`nico_classification.go`); a node the provider cannot place comes back
non-launchable with a blank group, which raises `unclassifiable_nodes` at the phase it owes.

### Notices

Notices are recomputed facts. A notice key is (kind, phase, label), and
`newConditionSet` (types.go) decides the label. A key's decider raises it
from current facts, keeps it standing, or says nothing; `settleNotices`
(gate_conditions.go) clears a standing notice no decider spoke for once its
phase was judged or left the spec. `moves_blocked` also has a keep rule of
its own (`keepMovesBlocked`, mechanics.go). A kind marked `operatorCleared`
is never cleared by the engine. `no_launch_partner`'s decider is the compose
stage (`composeLaunches`, engine_execute_pairs.go).

`conditionDispositions` (types.go) splits the vocabulary: a notified kind
carries its one-sentence operator action, a data-only kind is tick data that
is never sent.

## How to add things

### A new platform

1. Add sibling `<platform>_*.go` files implementing `PlacementCapability`
   and `NodeClassifierCapability` (mechanics.go); the other capabilities
   can reuse the shared wrappers.
2. Add one entry to the `platforms` registry in config.go: the module its
   wrappers drive, a `parseBindings` for its `bindings.<platform>` block (see
   `parseSlurmBindings`), and an `assemble` for its wrapper set (see
   `assembleSlurm`). Whatever the platform needs from a spec is a bindings
   knob, not cluster config.
3. Add its import prefix to `platformImportPrefixes` in
   platform_imports_test.go so the boundary test covers the new files.

### A new intake state

1. Add the constant and its entry in `knownIntakeStates` (bindings.go), and
   extend `quiesces()` if it lands the node quiesced.
2. In every platform wrapper that can deliver it, give it a verb in the
   wrapper's intake switch (`intakeFinal` in slurm_placement.go, `MoveGroups`
   in kubernetes_placement.go); a wrapper that cannot deliver it refuses it
   at load.
3. Add its contract check to `validateRoleContract` (bindings.go) when it
   constrains which roles may carry it.

### A new planned-action kind

1. Add the `ActionKind` constant in types.go, list it in `allActionKinds`,
   and add its fields to `PlannedAction`.
2. Add its structural checks to `validatePlan` (mechanics.go).
3. Add its execution branch to `executor.run`. Records batch into one write
   per flush; every other kind is an effect that flushes pending records
   first.
4. Emit it from a planner through its own constructor in types.go, like the
   existing ones (`newRecordAction`,
   `newMoveAction`, `newResumeAction`, `newResetPhaseTestAction`,
   `newLaunchAction`) so required fields stay explicit.

### A new capability

1. Define the interface in mechanics.go, at its point of use.
2. Add it to `Deps`, implement it in a wrapper file (platform-prefixed if it
   speaks a platform), and wire it in the assembly func.
3. Extend `fakeCluster` in fakes_test.go.

Pass a capability only the tick facts it uses, never a whole run context: no
wrapper reads the dry-run flag, so none can behave differently on a dry run.

### A new call into the parent screentest module

Grow the `screentestModule` interface (screentest_module.go) and add the
exported method on `screentest.Module`. Shared arg/result structs live in
the `pipeline` subpackage. The touchless package must not import the parent
screentest package; screentest wires touchless in through `TouchlessSeam`
(`touchless.go` in the parent screentest module), whose `init` also registers
the touchless module's constructor.

### A new notification condition

Add the kind constant in types.go, list it in `allConditionKinds`, and add
its entry in `conditionDispositions`.
A notified kind gets exactly one decider per key that raises it every tick
while it holds, and its reason and node list carry stable facts only, since
a changed payload re-sends the notice.

### A new launchability class

Add the constant, extend `Valid()`, and add a per-class accessor on
`DiscoverResult` plus its `Attrs()` entry (types.go).

### A new test-event class

Add it to exactly one of `blockingDefiniteness` or `nonBlockingEvents` in
decisions.go. `TestDispositionAndRoutingSwitchesAgree` pins that the
disposition switch and routing agree on it.

### A new member state or reason

Collect the new fact on `memberFacts` where it is known, never in a reader,
place the state on the `judgeWork` ladder, and list it in `allMemberStates`.
Each switch that refuses an unmapped state calls `refuseState`, so search
for it to find every switch that needs an arm.

### A new spec field

Parse it where its level is parsed (spec.go, `parseHoldPolicy` in roles.go,
`parseBindings` in bindings.go, or the platform's bindings file) and add it
to that level's accepted key list; unknown keys are refused.

## Doctrines

The rules every change is reviewed against.

- Planners are pure and executors are dumb: no decision lives in I/O code,
  and no planner touches the platform, the DB, or Temporal.
- Fail closed: unknown vocabulary errors the tick. A spec states every
  per-entity declaration; only universal knobs take defaults.
- One owner per rule: event classes, quorums, floors, tag rules, member
  states and notice keys each have a single source; other consumers derive
  from it.
- Records are settled evidence; the projection's story never plans
  behavior.
- Effect failures are tick data, never tick errors: a failed batch comes
  back in the primitive's result and raises its condition. A Go error is for
  producer bugs and whole-tick refusals.
- Reason strings are dedup contract: restatement thinning compares records
  byte for byte, so change a reason only when the situation it names
  changed.

## Naming

The layer map, not a file's name, decides its layer. Planner functions
use plan* when they assemble actions and verdict verbs (decide, fold, select,
route) when they judge.

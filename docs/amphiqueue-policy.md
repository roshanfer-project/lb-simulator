# AmphiQueue policy (decentralized pull)

This document describes the **amphiqueue** load-balancing policy: architecture, wire protocol, concurrency accounting (`in_flight`, `pending_pulls`, `pull_intent_load`, `local_inflight`), latency semantics, CLI flags, and how it differs between the `lb` and `ms` simulators.

See also:

- [lb-simulation.md](lb-simulation.md) — general `lb` simulator (push and centralized policies)
- [microservice-simulation.md](microservice-simulation.md) — general `ms` simulator
- [lb-vs-ms.md](lb-vs-ms.md) — feature comparison
- [amphiqueue-wiring-lessons.md](amphiqueue-wiring-lessons.md) — postmortem on ms amphiqueue pull port wiring (avoid repeating)



## Overview

**AmphiQueue** is a **decentralized pull** policy. Unlike push policies (tasks pushed to servers on arrival) or **centralized** (one global pull queue), amphiqueue gives each client/caller its own FIFO queue and uses a two-phase pull protocol:

1. **Pull intent** — the client balancer tells a server “I have work for you.”
2. **Pull + dispatch** — when the server has spare capacity, it pulls from that client balancer and starts service immediately. By default the pull is **bound** to the queued item identified by `request_id`; with `--amphiqueue-sched fcfs`, `edf`, or `edf+` the balancer ignores the pull's `request_id` and dispatches the queue head (FCFS or earliest-deadline, respectively).

Backlog lives at **client-side queues**, not at server task queues. Servers queue **pull intents**, not tasks.


| Aspect                  | Push                  | Centralized                 | AmphiQueue                                             |
| ----------------------- | --------------------- | --------------------------- | -------------------------------------------------- |
| Queue location          | Server FIFO           | Single global LB FIFO       | Per-client LB FIFO                                 |
| Dispatch trigger        | Arrival               | Server pull (one global LB) | Pull intent → server pull                          |
| Server task queue       | Yes                   | No                          | No                                                 |
| Load signal for routing | `local_inflight`      | N/A (FCFS pull order)       | `pull_intent_load`                                 |
| `--pull-policy`         | N/A                   | N/A                         | **Required**                                       |
| Pull fulfillment        | Bound by `request_id` | Bound by `request_id`       | Bound (default) or queue head via `--amphiqueue-sched` |
| `--lb-subset-size`      | Yes                   | Ignored (`lb`)              | Yes                                                |


Ingress in `ms` stays push power-of-two on `EdgeBalancer` (same as `centralized` / `cl`). AmphiQueue applies to **outbound** routing only in `ms`.

## Wire protocol

Types live in `[src/amphiqueue.rs](../src/amphiqueue.rs)`:

```rust
PullIntent { sender_id, request_id, deadline }  // balancer → server
PullRequest { server_idx, request_id }          // server → balancer
```


| Field        | `lb`                 | `ms`                                 |
| ------------ | -------------------- | ------------------------------------ |
| `sender_id`  | Client `lb_id`       | Caller `rb_id` (replica balancer id) |
| `request_id` | Per-client `task_id` | Hop `request_id`                     |
| `server_idx` | Pulling server index | Pulling replica index                |




## Architecture diagrams



### `lb` simulator

```mermaid
flowchart LR
  subgraph clients [Clients]
    ES0["arrival source 0"]
    ES1["arrival source 1"]
  end
  subgraph lbs [PerClientLBs]
    LB0["LoadBalancer 0\nFIFO queue"]
    LB1["LoadBalancer 1\nFIFO queue"]
  end
  subgraph pool [ServerPool]
    S0["Server 0\npull-intent queue"]
    S1["Server N\npull-intent queue"]
  end
  ES0 --> LB0
  ES1 --> LB1
  LB0 -->|"PullIntent"| S0
  LB0 -->|"PullIntent"| S1
  LB1 -->|"PullIntent"| S0
  LB1 -->|"PullIntent"| S1
  S0 -->|"PullRequest"| LB0
  S0 -->|"PullRequest"| LB1
  S0 -->|"Task"| LB0
  S1 -->|"PullRequest"| LB1
  S1 -->|"Task"| LB1
```





### `ms` simulator (outbound hop)

```
User → EdgeBalancer(handle) → frontend/0
                                │
frontend/0 ──▶ ReplicaBalancer(frontend/0) ──PullIntent──▶ backend1/*
                                ▲                              │
                                └──────── ReplicaPull ─────────┘
```

Each caller replica has a `ReplicaBalancer` per downstream target microservice. Queue topology matches `lb` amphiqueue, but queues hold `OutboundCall` items keyed by `request_id`.

## Load and concurrency counters

AmphiQueue uses **four distinct counters**. Confusing them leads to incorrect mental models (especially around end-to-end latency).

### 1. `pull_intent_load` (balancer-side, routing only)

Maintained per server index at each client `LoadBalancer` / `ReplicaBalancer`. Counts pull intents **sent but not yet fulfilled** by a successful pull + dispatch.


| Event                                           | `pull_intent_load[server]` |
| ----------------------------------------------- | -------------------------- |
| Task/call arrives; pull intent sent to `server` | `+1`                       |
| Server pull succeeds; task/call dispatched      | `-1`                       |


Bound pulls always succeed under correct operation. A failed lookup is an invariant violation and terminates the run (see [Intent binding invariant](#intent-binding-invariant)).

Used exclusively by `--pull-policy` for server selection. **Not** used by push `--lb-policy`.

### 2. `local_inflight` (balancer-side, release accounting)

Same as push policies: increments when a task is **dispatched to a server**, decrements on `release` at completion. Tracks “this balancer has assigned work to that server that has not finished yet.”

Under amphiqueue, increment happens in `dispatch_to_server` after a successful pull, not on arrival.

### 3. `in_flight` (server/replica-side, active service)

Tasks/hops currently being processed (`begin_service` running). Incremented when service starts; decremented on `complete`.

Under amphiqueue, servers **never** enqueue tasks locally — `input` always calls `begin_service` immediately. Concurrency is enforced by the pull mechanism, not by a server task queue.

### 4. `pending_pulls` (server/replica-side, reserved slots)

**Outstanding pull requests** sent to a client balancer whose corresponding task/hop has **not yet arrived** back at the server.


| Event                                                      | `pending_pulls`           |
| ---------------------------------------------------------- | ------------------------- |
| Server pops intent and sends `PullRequest` / `ReplicaPull` | `+1`                      |
| Dispatched task/hop arrives at `input`                     | `-1`                      |
| Pull output missing (misconfiguration)                     | `-1` (immediate rollback) |




#### Why `pending_pulls` exists

Pull handling is asynchronous: the server sends a pull, awaits message delivery, and only later receives the task on `input`. Without `pending_pulls`, a drain loop could issue **multiple pulls** while `in_flight` was still unchanged, dispatching several tasks in parallel beyond `--concurrency`. That bypassed the client LB queue, produced utilization > 100%, and made e2e latency artificially low compared to push policies.

**Capacity gate:**

```
in_flight + pending_pulls < max_concurrency
```

At most **one pull** is sent per `drain_pull_intents_async` invocation. After each completion, `drain_pull_intents_async` runs again to process the next queued pull intent.

```mermaid
sequenceDiagram
  participant LB as ClientLB
  participant S as Server
  Note over S: in_flight=0, pending=0, max=1
  LB->>S: PullIntent (task A)
  S->>S: pending += 1
  S->>LB: PullRequest (A)
  LB->>S: dispatch task A
  S->>S: pending -= 1, in_flight += 1
  Note over S: begin_service(A)
  S->>S: complete(A), in_flight -= 1
  S->>S: drain next intent if any
```





### Counter summary


| Counter            | Where            | Purpose                                   |
| ------------------ | ---------------- | ----------------------------------------- |
| `pull_intent_load` | Client balancer  | `--pull-policy` server selection          |
| `local_inflight`   | Client balancer  | Release lifecycle / partial observability |
| `in_flight`        | Server / replica | Active processing slots                   |
| `pending_pulls`    | Server / replica | Reserved slots for in-transit pulls       |




## Task lifecycle (`lb`)

1. **Arrival.** `task_source` delivers a task to the client LB `input`.
2. **Enqueue + intent.** LB assigns monotonic `task_id`, pushes task onto its FIFO queue, selects a server via `--pull-policy` on `pull_intent_load`, increments `pull_intent_load[server]`, sends `PullIntent { sender_id: lb_id, request_id }`.
3. **Intent queue.** Server `receive_pull_intent` pushes the intent and calls `drain_pull_intents_async`.
4. **Pull.** If capacity allows, server pops one intent, increments `pending_pulls`, sends `PullRequest` to the originating LB.
5. **Dispatch.** LB `pull` handler fulfills the pull: in **bound** mode (default, omit `--amphiqueue-sched`), removes the task whose `task_id` matches `pull.request_id`; with `--amphiqueue-sched fcfs`, removes the FIFO head regardless of `pull.request_id`. Then decrements `pull_intent_load`, increments `local_inflight`, sends task to `Server::input`.
6. **Service.** Server decrements `pending_pulls`, increments `in_flight`, schedules completion after `duration`.
7. **Completion.** `finish` set; task sent to stats sink; `release` decrements `local_inflight`; `in_flight` decremented; `drain_pull_intents_async` processes next intent.

Each pull intent is bound to a specific queued item via `request_id` at intent-send time. There is a 1:1 mapping between intents and queued requests. Fulfillment semantics depend on `--amphiqueue-sched` (see below).

## Intent binding invariant

Every `PullIntent` / `PullRequest` / `ReplicaPull` carries the `request_id` of exactly one queued item. Servers always send pulls with that bound id.

### Bound mode (default)

When a server pull arrives at the balancer, the bound item **must** be present in the queue. Lookup is by `request_id` (stored as `task_id` on the queued `Task`).

If lookup fails (missing `request_id`, unknown queue, or no matching id), the simulator logs details to stderr and **panics** via `fatal_pull_abort` in `[src/amphiqueue.rs](../src/amphiqueue.rs)`. This should never happen in a correct run; it indicates a simulator bug or miswired ports.

### Unbound pull modes (`--amphiqueue-sched`)

Omit `--amphiqueue-sched` for **bound** mode (default): pull fulfillment removes the item matching `pull.request_id`.

With `--amphiqueue-sched fcfs`, pull fulfillment **ignores** `pull.request_id` and always pops the **head** of the outbound queue (oldest enqueued item, FCFS). With `--amphiqueue-sched edf` or `edf+` (`ms` **only**), outbound queues are ordered by hop deadline and the head is the **earliest-deadline** item. `edf+` additionally orders the **replica pull-intent queue** by deadline.

In `lb`, `--amphiqueue-sched fcfs` uses FCFS on the client task queue (`queue.remove(0)`). In `ms`, unbound modes use the per-target outbound queue on each `ReplicaBalancer` (`outbound_queues[target].pop_front()`). Pull intents and pull messages still carry `request_id` on the wire — only the balancer's `pull` handler (and, for `edf+`, intent-queue enqueue) changes.


| Aspect               | Bound (default)                                | `--amphiqueue-sched fcfs`                         | `--amphiqueue-sched edf` (`ms`)        | `--amphiqueue-sched edf+` (`ms`)                          |
| -------------------- | ---------------------------------------------- | --------------------------------------------- | ---------------------------------- | ----------------------------------------------------- |
| Fulfillment          | Remove item matching `pull.request_id`         | Remove FIFO head                              | Remove earliest-deadline head      | Remove earliest-deadline head                         |
| Outbound queue       | FIFO                                           | FIFO                                          | EDF                                | EDF                                                   |
| Intent queue         | FIFO                                           | FIFO                                          | FIFO                               | EDF (by `PullIntent.deadline`)                        |
| `request_id` on wire | Required; must match a queued item             | Still sent; ignored at fulfillment            | Still sent; ignored at fulfillment | Still sent; ignored at fulfillment                    |
| Empty queue on pull  | Panic (`bound task/call not found` or similar) | Panic (`no queued task/call for amphiqueue pull`) | Same                               | Same                                                  |
| Simulator support    | `lb` and `ms`                                  | `lb` and `ms` (outbound only in `ms`)         | `ms` **only**                      | `ms` **only**                                         |


Use unbound modes to model decentralized pull where the server cannot rely on intent ids to identify a specific queued item — fulfillment is driven by queue discipline at the client/caller balancer regardless of which intent triggered the pull. In `ms`, outbound queue ordering is **per** `(rb_id, target_microservice)` queue. Intent-queue ordering is **per** downstream replica.

### Outbound queue scheduling (`--amphiqueue-sched`)

Independent of server-side `[--scheduling](scheduling.md)`. Requires `--lb-policy amphiqueue` or `amphiqueue-share`.


| Flag             | Default  | Values                 | Description                                                                                      |
| ---------------- | -------- | ---------------------- | ------------------------------------------------------------------------------------------------ |
| `--amphiqueue-sched` | *(omit)* | `fcfs`, `edf`, `edf+` | Omit for bound 1:1 pulls; `fcfs` / `edf` / `edf+` for unbound queue-head fulfillment |


- `fcfs`: append on enqueue (`push_back`); pulls `pop_front` (FCFS head). Intent queue remains FIFO.
- `edf`: insert by `hop.deadline` on enqueue (same tie-breaking as server EDF); pulls `pop_front` (earliest deadline at head). Intent queue remains FIFO. `ms` **only.**
- `edf+`: same outbound EDF as `edf`, plus EDF insert on the replica pull-intent queue by `PullIntent.deadline`. `ms` **only.**

Validation (`[src/policy.rs](../src/policy.rs)`): any `--amphiqueue-sched` value requires `--lb-policy amphiqueue`; `--amphiqueue-sched edf` / `edf+` are only supported by the `ms` simulator.

Trace-based tests record pull events via `[LbPullAudit](../src/lb_pull_audit.rs)` (`lb`) or `[AmphiQueuePullAudit](../src/amphiqueue_audit.rs)` (`ms`) and check `validate_no_bind()` (FCFS), `validate_no_bind_edf()` (EDF outbound, FIFO intents), or `validate_no_bind_edf_plus()` (EDF outbound and intent queues) invariants (queue head popped, intent id may differ from pulled id). See `[tests/lb_no_bind_audit.rs](../tests/lb_no_bind_audit.rs)`, `[tests/ms_no_bind_audit.rs](../tests/ms_no_bind_audit.rs)`, `[tests/ms_no_bind_edf_audit.rs](../tests/ms_no_bind_edf_audit.rs)`, and `[tests/ms_no_bind_edf_plus_audit.rs](../tests/ms_no_bind_edf_plus_audit.rs)`.

## Port wiring (`lb`)


| Port                                   | Direction           | Handler                                      |
| -------------------------------------- | ------------------- | -------------------------------------------- |
| `LoadBalancer::input`                  | arrival source → LB | Enqueue task; send pull intent               |
| `LoadBalancer::pull`                   | server → LB         | Fulfill pull; dispatch task                  |
| `LoadBalancer::release`                | server → LB         | Decrement `local_inflight`                   |
| `LoadBalancer::outputs[j]`             | LB → server         | Dispatched task → `Server::input`            |
| `LoadBalancer::pull_intent_outputs[j]` | LB → server         | `PullIntent` → `Server::receive_pull_intent` |
| `Server::pull_outputs[lb_id]`          | server → LB         | `PullRequest` → `LoadBalancer::pull`         |
| `Server::release_outputs[lb_id]`       | server → LB         | `usize` → `LoadBalancer::release`            |


Unlike centralized, amphiqueue does **not** call `schedule_initial_pulls` at t=0. The first pull happens when the first pull intent arrives (or after a completion drains the intent queue). This affects early transients only.

## Port wiring (`ms`)

Same protocol at the outbound layer:


| Component         | Role                                                                                               |
| ----------------- | -------------------------------------------------------------------------------------------------- |
| `ReplicaBalancer` | Per-caller-replica outbound queues; pull intents; `pull` handler (bound or unbound per target)     |
| `Replica`         | Pull-intent queue; `pending_pulls`; `amphiqueue_pull_outputs` (map keyed by `rb_id`) back to balancers |
| `ReplicaPull`     | Extended pull message including `target_microservice`                                              |


When an amphiqueue-dispatched hop arrives at a downstream replica with `slot_release` set, the replica decrements `pending_pulls` before `begin_service` (parallel to `Server::input` under amphiqueue).

## End-to-end latency

E2e is `finish - start` per completed task/hop. No separate LB-queue timestamp is stored.

Queue wait at the client balancer is included implicitly in the flat `lb` simulator:

```
queueing_delay = (finish - start) - duration
               ≈ time waiting in client LB queue + any other queueing on the path
```

Per-microservice visit metrics in `ms` use the same idea at each hop: subtract downstream dependency response times and local processing from total visit response time. See [microservice-simulation.md](microservice-simulation.md#per-microservice-visit-metrics).

Under correct concurrency enforcement, amphiqueue and push policies produce **similar** e2e distributions when routing is a no-op (e.g. `--clients 1 --servers 1`), because both model the same single-server FCFS system with backlog in different locations.

The regression test `lb_all_policies_similar_with_single_server` in `[tests/lb_policy_equivalence.rs](../tests/lb_policy_equivalence.rs)` checks this under overload with constant arrivals and service times.

## AmphiQueue-share (ms only)

`--lb-policy amphiqueue-share` groups replicas behind shared **sidecars** (like a service-mesh sidecar shared by a few application instances). Each server sidecar is **dual-mode**:

| Mode | When | Semantics |
|------|------|-----------|
| **Push** | User ingress via `EdgeBalancer` | Enqueue on a replica's local queue (same FIFO/EDF queue as `DownstreamReturn`). `N=1`: edge → replica directly. `N>1`: edge → entry sidecar → least-occupancy owned replica (`queue.len() + in_flight`). |
| **Pull** | Inter-service under amphiqueue-share | **AmphiQueue-share** protocol: shared intent queue, `--pull-policy` selects among target sidecars, bound/unbound via `--amphiqueue-sched`. |

Pull admission uses per-replica occupancy + `pending_pulls` vs concurrency. Ingress does not use a sidecar wait queue.

| Flag | Meaning |
|------|---------|
| `--amphiqueue-share N` | Replicas per sidecar (default `1`) |
| `--pull-policy` | **Required**; selects among **target sidecars** on `pull_intent_load` |
| `--amphiqueue-sched` | Same bound / unbound modes as amphiqueue |

For a microservice with `R` replicas and share `N`:

- `n_sidecars = ceil(R / N)`
- sidecar `i` owns replicas `[i*N, min((i+1)*N, R))` (last group may be smaller)

**Client sidecar:** one shared `ReplicaBalancer` per group — shared outbound request queue and intent pushing.

**Server sidecar (`AmphiQueueServerSidecar`):**

- **Push (ingress):** for `N>1`, pick the owned replica with least `queue.len() + in_flight` (ties → lowest index) and enqueue there as ordinary `Upstream`. For `N=1`, edge wires directly to the replica (sidecar handles pull only). Occupancy is reported from each replica so join-the-shortest stays current.
- **Pull (amphiqueue-share):** shared intent queue per group. A pull runs when a group replica has spare capacity; that same replica receives the work. Idle replicas are scanned in ascending index order.

**Ingress** for `N>1` is push P2C among **entry sidecars** (not individual replicas); edge release / inflight accounting uses sidecar ids. With `--amphiqueue-share 1`, topology degenerates to one sidecar per replica and stays close to `amphiqueue` (same pull protocol and audit invariants; ingress joins each replica's local queue like amphiqueue). `--lb-subset-size > 0` is rejected with `amphiqueue-share`. The `lb` binary rejects `--lb-policy amphiqueue-share`.

## CLI flags


| Flag                 | Required | Description                                                                                                                                                      |
| -------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--lb-policy amphiqueue` | —        | Enable amphiqueue                                                                                                                                                    |
| `--lb-policy amphiqueue-share` | —   | Enable shared-sidecar amphiqueue (`ms` **only**)                                                                                                                     |
| `--amphiqueue-share`     | No       | Replicas per sidecar with `amphiqueue-share` (default `1`)                                                                                                           |
| `--pull-policy`      | **Yes**  | Server/sidecar selection for pull intents: `random`, `power-of-two`, `least-request`, `round-robin`. Reuses push policy implementations on the `pull_intent_load` slice. |
| `--amphiqueue-sched`     | No       | Omit for bound 1:1 pulls. `fcfs`: unbound FCFS head. `edf`: unbound EDF outbound head (`ms` **only**). `edf+`: EDF outbound + EDF intent queue (`ms` **only**). Requires `amphiqueue` or `amphiqueue-share`. Independent of `--scheduling`. |
| `--lb-subset-size`   | No       | Supported with `amphiqueue` (same as push); **not** supported with `amphiqueue-share`                                                                                    |


Validation (`[src/policy.rs](../src/policy.rs)`):

- `--pull-policy` required with `amphiqueue` or `amphiqueue-share`; forbidden with other `--lb-policy` values
- `--amphiqueue-sched` only with `amphiqueue` or `amphiqueue-share`
- `--amphiqueue-sched edf` / `edf+` only on the `ms` binary
- `--amphiqueue-share` only with `amphiqueue-share` (must be `>= 1`); default `1` is allowed on other policies without passing the flag



## Incompatibilities


| Feature                      | Supported with amphiqueue? | Reason                                                          |
| ---------------------------- | ---------------------- | --------------------------------------------------------------- |
| `--expresslane` (`lb`)       | No                     | Backlog at client LBs, not server queues where eviction applies |
| `--shed-delay` (`lb`)        | No                     | Servers do not queue tasks locally                              |
| `cl`, `cl-lr`, `cl-r`, `cl-rr`, `cl-prequal`, `corr` (`lb`) | No                     | `ms`-only policies                                              |


See [work-shedding.md](work-shedding.md) and [expresslane.md](expresslane.md).

## Comparison with centralized


|                  | Centralized                                              | AmphiQueue                                            |
| ---------------- | -------------------------------------------------------- | ------------------------------------------------- |
| LB count         | 1 (`lb`) / 1 per downstream target (`ms`)                | 1 per client (`lb`) / 1 per caller replica (`ms`) |
| Task queue       | Global (or per-target)                                   | Per-client/per-caller                             |
| Pull trigger     | `request_pull` on completion + warm-start pulls          | Pull intent arrival + drain on completion         |
| Concurrency gate | One pull per completion; `in_flight` checked before pull | `in_flight + pending_pulls`; one pull per drain   |
| Routing          | FCFS pull order                                          | `--pull-policy` on `pull_intent_load`             |
| Subset routing   | Ignored (`lb`)                                           | Supported                                         |




## Design choices


| Choice              | Decision                                                                                                                 |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| LB topology         | One balancer per client (`lb`) / per caller replica (`ms`)                                                               |
| Server choice       | `--pull-policy` at arrival/intent time                                                                                   |
| Intent binding      | On by default (omit `--amphiqueue-sched`); violations panic. `--amphiqueue-sched fcfs`/`edf`/`edf+`: fulfill queue head, ignore pull id |
| Server task queue   | Disabled under amphiqueue                                                                                                    |
| Server intent queue | FIFO per server/replica for bound/`fcfs`/`edf`; EDF by deadline for `edf+` (`ms`)                                        |
| Load for routing    | `pull_intent_load`, not `local_inflight`                                                                                 |
| Release lifecycle   | Standard `local_inflight` via `release` on complete                                                                      |




## Source file map


| File                                                                  | Responsibility                                                                                             |
| --------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `[src/amphiqueue.rs](../src/amphiqueue.rs)`                                   | `PullIntent`, `PullRequest`, `fatal_pull_abort`                                                            |
| `[src/policy.rs](../src/policy.rs)`                                   | `PullPolicyKind`, CLI validation, `AmphiQueuePolicy` stub                                                      |
| `[src/load_balancer.rs](../src/load_balancer.rs)`                     | Client queue, pull intents, pull handler (bound and unbound)                                               |
| `[src/server.rs](../src/server.rs)`                                   | Intent queue, `pending_pulls`, drain, amphiqueue `input`                                                       |
| `[src/lb_pull_audit.rs](../src/lb_pull_audit.rs)`                     | Trace recorder for amphiqueue pull events; `validate_bound()` / `validate_no_bind()`                           |
| `[src/microservice/balancer.rs](../src/microservice/balancer.rs)`     | `ReplicaBalancer` amphiqueue / amphiqueue-share outbound (bound and unbound)                                       |
| `[src/microservice/replica.rs](../src/microservice/replica.rs)`       | Replica-side pull drain (`amphiqueue`) and sidecar occupancy/pull capacity notify (`amphiqueue-share`)               |
| `[src/microservice/sidecar.rs](../src/microservice/sidecar.rs)`       | Dual-mode `AmphiQueueServerSidecar` (least-occupancy ingress + pull amphiqueue-share) and grouping helpers         |
| `[src/amphiqueue_audit.rs](../src/amphiqueue_audit.rs)`                       | Trace recorder for `ms` amphiqueue pulls; `validate_bound()` / `validate_no_bind()` / `validate_no_bind_edf()` / `validate_no_bind_edf_plus()` |
| `[tests/lb_amphiqueue.rs](../tests/lb_amphiqueue.rs)`                         | AmphiQueue CLI validation and completion tests                                                                 |
| `[tests/lb_no_bind_audit.rs](../tests/lb_no_bind_audit.rs)`           | Trace-based `--amphiqueue-sched fcfs` invariant tests (`lb`)                                                   |
| `[tests/ms_no_bind_audit.rs](../tests/ms_no_bind_audit.rs)`           | Trace-based `--amphiqueue-sched fcfs` invariant tests (`ms`)                                                   |
| `[tests/ms_no_bind_edf_audit.rs](../tests/ms_no_bind_edf_audit.rs)`   | Trace-based `--amphiqueue-sched edf` invariant tests (`ms`)                                                    |
| `[tests/ms_no_bind_edf_plus_audit.rs](../tests/ms_no_bind_edf_plus_audit.rs)` | Trace-based `--amphiqueue-sched edf+` invariant tests (`ms`)                                            |
| `[tests/ms_amphiqueue_share_audit.rs](../tests/ms_amphiqueue_share_audit.rs)` | Trace-based topology, share=1≈amphiqueue, and share>1 least-occupancy balance tests                            |
| `[tests/lb_policy_equivalence.rs](../tests/lb_policy_equivalence.rs)` | Cross-policy latency equivalence (1 client / 1 server)                                                     |
| `[tests/ms_amphiqueue.rs](../tests/ms_amphiqueue.rs)`                         | `ms` amphiqueue / amphiqueue-share CLI integration tests                                                           |




## Tests

```bash
cargo test lb_amphiqueue --release
cargo test lb_no_bind_audit --release
cargo test ms_no_bind_audit --release
cargo test ms_no_bind_edf_audit --release
cargo test ms_no_bind_edf_plus_audit --release
cargo test lb_all_policies_similar_with_single_server --release
cargo test ms_amphiqueue --release
cargo test ms_amphiqueue_share_audit --release
```

Manual sanity check (amphiqueue vs random should show comparable e2e under the same load):

```bash
./target/release/lb --clients 1 --servers 1 --lb-policy amphiqueue --pull-policy random
./target/release/lb --clients 1 --servers 1 --lb-policy random
```

Compare bound vs unbound amphiqueue (same topology; unbound modes may diverge under multi-client / multi-server load):

```bash
./target/release/lb --lb-policy amphiqueue --pull-policy least-request --format human --n 10000
./target/release/lb --lb-policy amphiqueue --pull-policy least-request --amphiqueue-sched fcfs --format human --n 10000

./target/release/ms --callgraph tests/chain/3/callgraph.json --load-file tests/chain/3/load.json \
  --lb-policy amphiqueue --pull-policy least-request --format human --n 10000
./target/release/ms --callgraph tests/chain/3/callgraph.json --load-file tests/chain/3/load.json \
  --lb-policy amphiqueue --pull-policy least-request --amphiqueue-sched edf --format human --n 10000
./target/release/ms --callgraph tests/chain/3/callgraph.json --load-file tests/chain/3/load.json \
  --lb-policy amphiqueue --pull-policy least-request --amphiqueue-sched edf+ --format human --n 10000
```


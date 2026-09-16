# LB vs MS Feature Comparison

This repo ships two simulators built on the same load-balancing primitives:

| Binary | Purpose | Deep dive |
|--------|---------|-----------|
| **`lb`** | Flat pool of FCFS servers; configurable task arrivals from one or more clients | [lb-simulation.md](lb-simulation.md) |
| **`ms`** | Callgraph of microservices; nested synchronous RPCs with queueing at each replica | [microservice-simulation.md](microservice-simulation.md) |

Both use [`src/policy.rs`](../src/policy.rs) for routing algorithms and [`src/subset.rs`](../src/subset.rs) for server/replica subset assignment.

## Feature matrix

| Feature | lb | ms | Notes |
|---------|:--:|:--:|-------|
| Load-balancing policies | yes | yes | Push: `random`, `power-of-two`, `least-request`, `round-robin`. **Centralized** (`centralized`): lb = global flat pool; ms = per-downstream-target pull layer. **JBSQ** (`jbsq`, ms-only): same shared pull queues as centralized with occupancy bound `--jbsq-n`. **AmphiQueue** (`amphiqueue`): lb = per-client decentralized pull; ms = per-caller-replica outbound pull with `--pull-policy` (ingress stays P2C). **AmphiQueue-share** (`amphiqueue-share`, ms-only): amphiqueue protocol with shared sidecars (`--amphiqueue-share`). **Prequal** (`prequal`): async RIF probe pool (lb = per-client LB; ms = per-caller-replica outbound; ingress stays P2C). **CL** (`cl`), **CL-LR** (`cl-lr`), **CL-R** (`cl-r`), **CL-RR** (`cl-rr`), **CL-Prequal** (`cl-prequal`), and **Corr** (`corr`, experimental) are ms-only shared push layers. |
| Local inflight load view | yes | yes | Typical push policies use each balancer's **local inflight** counters; **prequal** additionally probes server/replica `queue.len + in_flight` |
| Subset routing | yes | yes | `--lb-subset-size`, `--lb-subset-policy` (`deterministic`, `random`). Not supported with `prequal`, `amphiqueue-share`, or with `cl`, `cl-lr`, `cl-r`, `cl-rr`, `cl-prequal`, or `corr` in ms. Both simulators support restricted partition subsetting for `centralized` / `jbsq` (see [lb-simulation.md](lb-simulation.md#centralized-subsetting)). |
| `--seed`, `--format`, `--verbose` | yes | yes | |
| FCFS queue + concurrency | yes | yes | lb: `--concurrency` per server; ms: `cpu / replicas` per replica |
| Server queue scheduling | — | yes | ms: `--scheduling fifo` (default) or `edf`; see [scheduling.md](scheduling.md) |
| Centralized pull-queue scheduling | — | yes | ms: `--centralized-sched fcfs` (default) or `edf` with `--lb-policy centralized` or `jbsq`; lb centralized remains FCFS; see [scheduling.md](scheduling.md#centralized-pull-queue-scheduling---centralized-sched) |
| Poisson arrivals | yes | yes | lb: from `--load` (exponential default); ms: per-API `rps` in `load.json` |
| Arrival distribution | yes | — | lb: `--arrival exponential|constant`; ms: exponential only |
| SLO violation rate | yes | yes | lb: optional `--slo` (seconds); ms: `slo_ms` per API in `load.json` |
| Unloaded latency p99 | yes | yes | lb: p99 of service durations; ms: p99 of `processing_time_ms` |
| **Express lane** | yes | — | lb-only; see [expresslane.md](expresslane.md) |
| **Work shedding** | yes | — | lb-only; `--shed-delay`; see [work-shedding.md](work-shedding.md) |
| **Centralized pull dispatch** | yes | yes | lb: one queue per subset (or one global queue); servers pull on spare capacity. ms: one pull queue per downstream target (or `S` partitioned queues when `k > 0`; outbound only; ingress P2C). See [lb-simulation.md](lb-simulation.md#centralized-policy-pull-based) and [microservice-simulation.md](microservice-simulation.md#centralized-policy-pull-based-layer). |
| **JBSQ bounded central pull** | — | yes (outbound only) | Same topology as ms `centralized`; pull while occupancy `< --jbsq-n`; see [jbsq-policy.md](jbsq-policy.md) |
| **AmphiQueue decentralized pull** | yes | yes (outbound only) | See [amphiqueue-policy.md](amphiqueue-policy.md) |
| **AmphiQueue-share (shared sidecars)** | — | yes (outbound only) | `--amphiqueue-share N` replicas per sidecar; see [amphiqueue-policy.md](amphiqueue-policy.md#amphiqueue-share-ms-only) |
| **Prequal async probe pool** | yes | yes (outbound only) | See [prequal-policy.md](prequal-policy.md); ms ingress stays P2C. **CL-Prequal** (`cl-prequal`, ms-only) uses the same algorithm on a shared `DownstreamBalancer`. |
| **`--amphiqueue-sched fcfs` (unbound amphiqueue pulls)** | yes | yes | Outbound amphiqueue only in `ms`; see [amphiqueue-policy.md](amphiqueue-policy.md) |
| **`--amphiqueue-sched edf` (outbound amphiqueue queue)** | — | yes | `ms` only; see [amphiqueue-policy.md](amphiqueue-policy.md) |
| **`--amphiqueue-sched edf+` (outbound + intent EDF)** | — | yes | `ms` only; EDF outbound and intent queues; see [amphiqueue-policy.md](amphiqueue-policy.md) |
| **CL centralized-layer outbound** | — | yes | One shared push P2C balancer per downstream microservice target. See [microservice-simulation.md](microservice-simulation.md#cl-policy-centralized-layer). |
| **CL-LR shared least-request outbound** | — | yes | Same shared topology as `cl`; downstream uses least-request on aggregate inflight. See [microservice-simulation.md](microservice-simulation.md#cl-lr-policy-shared-least-request-outbound). |
| **CL-R shared random outbound** | — | yes | Same shared topology as `cl`; ingress and downstream use random. See [microservice-simulation.md](microservice-simulation.md#cl-r-policy-shared-random-outbound). |
| **CL-RR shared round-robin outbound** | — | yes | Same shared topology as `cl`; downstream uses round-robin on aggregate inflight. See [microservice-simulation.md](microservice-simulation.md#cl-rr-policy-shared-round-robin-outbound). |
| **CL-Prequal shared probe-pool outbound** | — | yes | Same shared topology as `cl`; downstream uses the Prequal async RIF probe pool. See [microservice-simulation.md](microservice-simulation.md#cl-prequal-policy-shared-prequal-outbound). |
| **Corr (experimental)** | — | yes | Same shared topology as `cl`; outbound routing is experimental. See [microservice-simulation.md](microservice-simulation.md#corr-policy-experimental). |
| Multiple ingress client LBs | yes | — | `--clients`: independent arrival sources; push policies use one LB per client; centralized uses one shared dispatcher per subset (or one global when `k=0`) |
| Per-API ingress LB | — | yes | `EdgeBalancer`: one per API, routes user traffic to entry replicas |
| Per-replica outbound LB | — | yes | `ReplicaBalancer`: one per replica (default push policies) |
| Shared downstream outbound LB | — | yes | `DownstreamBalancer`: one per downstream target (`--lb-policy cl`, `cl-lr`, `cl-r`, `cl-rr`, `cl-prequal`, `centralized`, `jbsq`, or `corr`) |
| Flat topology CLI | yes | — | `--servers`, `--concurrency`, `--load` |
| Callgraph topology | — | yes | `--callgraph`, `--load-file` |
| Service distributions | yes | yes | lb: `exponential`, `constant`, `bimodal` (+ CLI modes); ms: `exp`, `fixed`, `bimodal` via `--service-dist` |
| Per-endpoint service-time means | — | yes | Means from callgraph (`avg_rt` or `exponential.mean`, in ms); ms `bimodal` scales fixed mode shape to each mean |
| Nested synchronous RPCs | — | yes | Multi-hop call trees; siblings dispatched sequentially |
| Direct return routing | — | yes | Callee → caller replica via `CallerRef` (not load-balanced) |
| Request tracing | — | yes | `--trace`, `--trace-limit` (timeline on stderr) |
| Topology scaling | — | yes | `--scale` adds CPU and replicas to every service (grows capacity). `--eq-scale N` / `--eq-scale NAME=N` adds CPU and replicas and stretches that tier's `avg_rt` so `cpu / E[S]` stays equivalent. |
| Load/SLO CLI overrides | — | yes | `--rps`, `--slo-ms` override `load.json` |
| Per-microservice / per-server utilization | yes (per-server) | yes | lb: `server_utilization_pct.server`; ms: `microservice_utilization_pct`, `server_utilization_pct` |
| Visit / hop metrics | yes (`by_hop`) | yes | lb: `client`/`server` hops (no slack-d); ms: `by_microservice`, `total_processing_p99_ms` |
| Processing time metric | yes | yes | lb: top-level `processing_times` + `by_hop.*.processing_time`; ms: `processing_time_ms` |
| Split express metrics | yes | — | `regular_*`, `express_*`, pre/post-eviction queueing |

Default `--lb-policy` for **both** binaries is **`power-of-two`**.

## Load balancing (shared behavior)

Policies implement `LoadBalancePolicy::select(&mut self, loads: &[u32]) -> usize` in [`src/policy.rs`](../src/policy.rs). Before `select` runs, all push policies fill the `loads` slice from **local counters** that track requests this balancer has dispatched but not yet received a release for.

| Simulator | Balancer | Local inflight scope |
|-----------|----------|----------------------|
| lb | `LoadBalancer` | Per server in the shared pool |
| ms | `EdgeBalancer` | Per entry-service replica |
| ms | `ReplicaBalancer` | Per downstream-service replica (one table per downstream target) |
| ms | `DownstreamBalancer` | Per downstream microservice target (shared across all callers; `cl`, `cl-lr`, `cl-r`, `cl-rr`, `cl-prequal`, `centralized`, `corr`) |

These counters do **not** reflect other balancers' traffic, tasks waiting in downstream queues, or in-flight work dispatched by someone else.

**Power-of-two** differs from **least-request** only in selection scope: P2C samples two random backends from the subset and picks the lower local inflight; least-request scans the full subset for the minimum (random tie-break among minima).

### Push policies vs centralized pull

Push policies (`random`, `power-of-two`, `least-request`, `round-robin`) dispatch on arrival via `LoadBalancePolicy::select()`. **Prequal** is also push-on-arrival but routes from an async probe pool (logic in LB/server handlers, not `select()`). **Centralized** is a different architecture: tasks queue at a dispatcher and servers pull work when they have spare capacity.

| | lb `centralized` | ms `centralized` |
|---|------------------|------------------|
| Scope | One global flat server pool | One pull queue per downstream microservice target (outbound only); or `S` partitioned queues when `k > 0` |
| Ingress | Pull-based (same pool) | Push P2C on `EdgeBalancer` (unchanged) |
| Subset | Strict partition when `k > 0` | Same constraints as lb, applied per caller→target edge |

**CL** (`cl`, ms-only) is also an architecture change: outbound RPCs share one `DownstreamBalancer` with push-based power-of-two on aggregate inflight. **CL-LR** (`cl-lr`, ms-only) uses the same shared topology but routes downstream with least-request on aggregate inflight. **CL-R** (`cl-r`, ms-only) uses random at ingress and downstream; **CL-RR** (`cl-rr`, ms-only) uses round-robin. **CL-Prequal** (`cl-prequal`, ms-only) uses the Prequal async RIF probe pool on the shared balancer. **Corr** (`corr`, ms-only, experimental) uses the same shared topology as `cl`. Ingress stays per-API `EdgeBalancer` (always P2C for `cl` / `cl-lr` / `cl-rr` / `cl-prequal` / `centralized` / `corr`; random for `cl-r`). See [microservice-simulation.md — CL policy](microservice-simulation.md#cl-policy-centralized-layer), [CL-LR policy](microservice-simulation.md#cl-lr-policy-shared-least-request-outbound), [CL-R policy](microservice-simulation.md#cl-r-policy-shared-random-outbound), [CL-RR policy](microservice-simulation.md#cl-rr-policy-shared-round-robin-outbound), [CL-Prequal policy](microservice-simulation.md#cl-prequal-policy-shared-prequal-outbound), and [Corr policy](microservice-simulation.md#corr-policy-experimental).

### Multiple LBs: ingress vs egress

These are **not** the same feature despite both involving more than one load balancer.

**lb — multiple ingress client LBs (`--clients`):**

```
Client0 → LB0 ─┐
Client1 → LB1 ─┼→ shared server pool
Client2 → LB2 ─┘
```

Each client has its own Poisson source and `LoadBalancer`. All LBs route to the same `--servers` pool. Models multiple independent frontends with partial observability. Subset `client_id` = load balancer index (`0 .. clients-1`).

**ms — per-API ingress + per-replica egress:**

```
User → EdgeBalancer(api) → entry replica
                              │
                              └→ ReplicaBalancer(service/replica) → downstream replica
```

- **EdgeBalancer** (one per API): routes **user ingress** to entry-service replicas. Honors `--lb-policy` for push policies; random for `cl-r`; always P2C for `cl` / `cl-lr` / `cl-rr` / `cl-prequal` / `centralized` / `corr`.
- **ReplicaBalancer** (one per replica per service): routes **that replica's outbound RPCs** to downstream services.

A single user request enters through one `EdgeBalancer`. Outbound LBs are tied to replicas making nested calls, not to independent traffic sources.

**ms — CL centralized-layer outbound (`--lb-policy cl`):**

```
User → EdgeBalancer(api) → entry replica
                              │
  Replica(A/0) ──┐
  Replica(A/1) ──┼→ DownstreamBalancer(target=B) → B replicas
  Replica(C/2) ──┘         (shared inflight + P2C push)
```

- **EdgeBalancer** (one per API): unchanged for push policies; random for `cl-r`; always P2C for `cl` / `cl-lr` / `cl-rr` / `cl-prequal` / `centralized` / `corr`.
- **DownstreamBalancer** (one per downstream microservice that receives RPCs): all caller replicas share one inflight table and one P2C routing decision per dispatch.
- **OutboundGateway** (one per replica): thin forwarder from a replica's single outbound port to the correct `DownstreamBalancer` (no load state).

Example (chain-3): one `EdgeBalancer` for API `handle`, plus `DownstreamBalancer` for `backend1` and `backend2`.

### Subset assignment

Both simulators call `subset::assign_subset(policy, n, client_id, subset_size)` but use different `client_id` values. **`cl`, `cl-lr`, `cl-r`, `cl-rr`, `cl-prequal`, and `corr` in ms reject `--lb-subset-size > 0`.** Both simulators accept centralized subsetting only as a strict partition (see [Centralized subsetting](lb-simulation.md#centralized-subsetting)); in ms the constraints apply per caller→target edge.

| Balancer | `client_id` |
|----------|-------------|
| lb push/amphiqueue `LoadBalancer` | Load balancer index (`0 .. clients-1`) |
| lb centralized subset LB | Subset index (`0 .. S-1`) |
| ms `EdgeBalancer` | n/a — always full entry replica pool (`k` ignored for ingress) |
| ms `ReplicaBalancer` | `replica_idx` within the calling service |
| ms centralized subset DownstreamBalancer | Subset index (`0 .. S-1`) per target |

See [lb-simulation.md — Server subset](lb-simulation.md#server-subset) for the algorithms and policy differences.

## lb-only features

### Express lane

Overflow path from regular servers to a dedicated express pool when queue depth or queueing delay exceeds a threshold. Use `--express-th`, `--express-del-th`, or both (combined OR eviction). `--ideal` applies to delay-only runs. Not implemented in `ms`.

Flags: `--expresslane`, `--express-size`, `--express-th`, `--express-del-th`, `--ideal`.

Full design: [expresslane.md](expresslane.md).

### Work shedding

Queue-delay shedding from regular servers back to the originating client load balancer for re-routing. Enable with `--shed-delay <seconds>`. Uses monitored delay triggers (head-of-line wait and projected delay). Mutually exclusive with express lane. Not implemented in `ms`.

Flag: `--shed-delay`.

Full design: [work-shedding.md](work-shedding.md).

### Multiple ingress clients

`--clients C` creates C independent arrival sources and C load balancers. Aggregate arrival rate is unchanged (`per_client_arrival_mean = arrival_mean × C`); `--n` is split evenly across clients.

With `--arrival constant`, client `i` (0-based) schedules its first task at `i × arrival_mean`, then every `per_client_arrival_mean` thereafter. Without this phase offsetting, all clients would fire in lockstep every `per_client_arrival_mean`, producing bursts of `C` tasks instead of uniform global spacing of `arrival_mean`. Example with `C=3`, `arrival_mean = 1 s`: client 0 at 0, 3, 6, …; client 1 at 1, 4, 7, …; client 2 at 2, 5, 8, ….

With `--arrival exponential` (default), each client starts at `t=0` and samples `Exp(per_client_arrival_mean)` gaps; randomness desynchronizes clients and no offset is applied.

### Flat topology and service distributions

Configure pool size and load directly: `--servers`, `--concurrency`, `--load`.

Service time sampling: `--service-dist exponential|constant|bimodal` with optional `--service-modes` / `--service-mode-probs`. Default exponential/constant mean is 1 second. On `ms`, use `--service-dist exp|fixed|bimodal` with per-endpoint means from the callgraph; `bimodal` uses a hardcoded unit-mean shape (`0.5`/`5.5` at `0.9`/`0.1`) scaled to each endpoint mean (no `--service-modes`).

Inter-arrival sampling: `--arrival exponential|constant` (default `exponential`). See [lb-simulation.md](lb-simulation.md#inter-arrival-distribution) for constant-mode multi-client phase offsetting.

### Optional SLO

Pass `--slo` (seconds) to emit `slo_latency` and `prob_latency_gt_slo`. Omit to skip SLO fields entirely.

## ms-only features

### Callgraph and nested RPCs

Topology comes from `callgraph.json` (services, endpoints, edges) and `load.json` (per-API RPS and SLO). Requests traverse the graph as nested synchronous RPCs; sibling calls at an endpoint run **sequentially** in JSON edge order.

### Per-replica outbound balancers

Each replica that makes downstream calls owns a `ReplicaBalancer` with independent local outbound inflight counters and (when subsetting) its own downstream replica subsets. This is the default for push policies (`random`, `power-of-two`, `least-request`, `round-robin`).

### CL centralized-layer outbound

With `--lb-policy cl`, outbound routing uses one shared `DownstreamBalancer` per downstream microservice target (push-based power-of-two on aggregate inflight). Thin `OutboundGateway` models per replica forward calls and releases to the shared balancers. `lb --lb-policy cl` is rejected at startup.

### CL-LR shared least-request outbound

With `--lb-policy cl-lr`, outbound routing uses the same shared topology as `cl`, but each `DownstreamBalancer` routes with least-request on aggregate inflight. Ingress stays push P2C on `EdgeBalancer`. `lb --lb-policy cl-lr` is rejected at startup.

### CL-R shared random outbound

With `--lb-policy cl-r`, outbound routing uses the same shared topology as `cl`, but each `DownstreamBalancer` routes with random on aggregate inflight. Ingress uses random on `EdgeBalancer`. `lb --lb-policy cl-r` is rejected at startup.

### CL-RR shared round-robin outbound

With `--lb-policy cl-rr`, outbound routing uses the same shared topology as `cl`, but each `DownstreamBalancer` routes with round-robin on aggregate inflight. Ingress stays push P2C on `EdgeBalancer`. `lb --lb-policy cl-rr` is rejected at startup.

### CL-Prequal shared Prequal outbound

With `--lb-policy cl-prequal`, outbound routing uses the same shared topology as `cl`, but each `DownstreamBalancer` routes with the Prequal async RIF probe pool (one candidate pool per downstream target). Ingress stays push P2C on `EdgeBalancer`. `lb --lb-policy cl-prequal` is rejected at startup.

### Centralized pull-based outbound (ms)

With `--lb-policy centralized`, outbound routing uses the same shared topology as `cl`, but each `DownstreamBalancer` is pull-based (queue order via `--centralized-sched`, default FCFS; replicas pull on spare capacity). Inflight is released after local service complete at the assigned replica. Ingress stays push P2C on `EdgeBalancer`. With `--lb-subset-size k > 0`, each downstream target is partitioned into `S` shared pull balancers under the same constraints as lb centralized subsetting.

### Corr outbound (experimental)

With `--lb-policy corr`, outbound routing uses the same shared topology as `cl`. Ingress stays push P2C on `EdgeBalancer`. Routing algorithm is experimental. `lb --lb-policy corr` is rejected at startup.

### Direct returns

Downstream completions return directly to the **specific caller replica** via `CallerRef`, bypassing load balancers. Continuations may queue at the caller while waiting (`DownstreamReturn` queue items).

### Tracing and scaling

- `--trace` / `--trace-limit`: human-readable per-request timeline on stderr.
- `--scale N`: add N CPU cores and N replicas to every microservice node (grows processing capacity).
- `--eq-scale N` / `--eq-scale NAME=N`: add N CPU cores and N replicas (all services, or one named microservice) and stretch that tier's endpoint means by `(cpu+N)/cpu` so max throughput stays equivalent. Named deltas add on top of a bare `N`. Applied after `--scale`.

### Metrics shape

- Latencies in **milliseconds** (`e2e_ms`, `processing_time_ms`).
- Per-microservice `microservice_utilization_pct` and per-server `server_utilization_pct`.
- Per-microservice visit samples under `by_microservice`; top-level `total_processing_p99_ms`.
- Per-API stats under `by_api` including always-present SLO fields from `load.json`.

## Metrics and output

| | lb | ms |
|---|----|----|
| Time units | seconds | milliseconds |
| Primary latency fields | `e2e`, `queueing_delays` | `e2e_ms`, `processing_time_ms` |
| Utilization | pool `utilization_pct` + per-server map under `server_utilization_pct.server` | per-microservice + per-server maps |
| Visit-level metrics | `by_hop` (`client` / `server`; no slack-d) | `by_microservice` (inter-arrival, response time, queueing, slack-d, …) |
| SLO | optional (`--slo`) | required per API in `load.json`; overridable via `--slo-ms` |
| Express split metrics | when `--expresslane` | not available |

## Plot tooling

| Script | Simulator | Purpose |
|--------|-----------|---------|
| [`plot_cdfs.py`](../plot_cdfs.py) | lb, ms | E2E latency CDF (`--simulator lb\|ms`) |
| [`plot_lb_sweep.py`](../plot_lb_sweep.py) | lb | Parameter sweep vs load, clients, servers, etc. (one line per policy at fixed topology) |
| [`plot_lb_centralized_compare.py`](../plot_lb_centralized_compare.py) | lb | Centralized vs power-of-two at equal task/s (lb flat pool; ms `centralized` is per-downstream-target outbound) |
| [`plot_lb_express_heatmap.py`](../plot_lb_express_heatmap.py) | lb | Express lane heatmap (express-size × express-del-th) |
| [`plot_ms_chain_slo_heatmap.py`](../plot_ms_chain_slo_heatmap.py) | ms | SLO violation heatmap for chain topologies |
| [`analyze/ms_service_distributions.py`](../analyze/ms_service_distributions.py) | ms | Per-microservice visit distribution CDFs (see [analyze.md](analyze.md)) |
| [`analyze/lb_service_distributions.py`](../analyze/lb_service_distributions.py) | lb | Client/server hop distributions (see [analyze.md](analyze.md)) |
| [`compare_lb_ms.py`](../compare_lb_ms.py) | both | Overlay CDFs on equivalent single-hop topologies |

## When results should match

A single-hop callgraph (`USER → server:handle`) is equivalent to the flat `lb` simulator when capacity, service-time mean, arrival rate, and LB policy match:

| Concept | ms | lb |
|---------|----|----|
| Total capacity | `cpu` | `servers × concurrency` |
| Per-replica concurrency | `cpu / replicas` | `concurrency` |
| Server count | `replicas` | `servers` |
| Service mean | `avg_rt` in ms (exponential) | default 1.0 s |
| Arrival rate | `load.json` `rps` | derived from `--load` |

Load equivalence (service mean 1 s):

```
rps = load × cpu / service_mean_seconds
```

Fixtures: `tests/client_server/single_replica/` and `tests/client_server/multi_replica/`.

```bash
cargo build --release
python compare_lb_ms.py --scenario all --n 200000
```

Automated check: `cargo test lb_ms_equivalence`.

Multi-hop ms topologies (fan-in, chains, caller queue) have **no** lb equivalent. Express lane and work shedding have **no** ms equivalent.

## See also

- [lb-simulation.md](lb-simulation.md) — flat simulator design
- [microservice-simulation.md](microservice-simulation.md) — callgraph simulator design
- [expresslane.md](expresslane.md) — express lane mode (lb only)
- [work-shedding.md](work-shedding.md) — work shedding mode (lb only)

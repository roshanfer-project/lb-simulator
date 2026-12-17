# lb-simulator

`lb-simulator` is a discrete-event simulator for load balancing in microservice applications. It accompanies the AmphiQueue paper (NSDI '27) and lets you compare AmphiQueue with push-based balancers (power-of-two, least-request, round-robin, random, Prequal) and centralized pull queues, without a cluster.

The repository builds two binaries:

| Binary | Models | Main use |
|--------|--------|----------|
| `ms` | A microservice application: a call graph of services, each with replicas, nested synchronous RPCs, and one load balancer per caller replica | AmphiQueue and baseline policies on chains and fan-in graphs |
| `lb` | A flat client → load balancer → server pool | Policy studies on a single tier (subsetting, express lanes, work shedding) |

Most of this README covers `ms`.

```text
lb-simulator/
├── src/
│   ├── bin/ms.rs              ms command line
│   ├── microservice/          ms model: call graph, replicas, balancers, sidecars, stats
│   ├── main.rs                lb command line
│   ├── policy.rs              load-balancing policies shared by both binaries
│   └── amphiqueue.rs, prequal.rs, scheduling.rs, subset.rs, ...
├── tests/                     Rust integration tests and call-graph fixtures (chain, fanin, ...)
├── plot_ms_*.py               ms plots (load sweeps, heatmaps, queue occupancy)
├── plot_lb_*.py, plot_cdfs.py lb plots and latency CDFs
├── analyze/                   per-microservice distribution plots
└── docs/                      design notes for each simulator and policy
```

## Quickstart

### 1. Install

You need:
- Rust stable, 1.89 or newer (the locked dependencies need it). Install it with [rustup](https://rustup.rs).
- Python 3 for the plots. We test with Python 3.12.

```bash
git clone git@github.com:roshanfer-project/lb-simulator.git
cd lb-simulator
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

### 2. Build and test

```bash
cargo build --release      # ~20 s; writes target/release/ms and target/release/lb
cargo test --release       # ~15 s after the build
```

**Expected:** every `test result:` line reports `ok` and `0 failed`. The suite has about 300 tests in 30 binaries.

### 3. Run one simulation

The `tests/chain/3` fixture chains three services (`frontend → backend1 → backend2`). Each has 10 replicas with one core each and a 1 ms mean service time. At 8,000 requests/s the chain runs at 80% utilization:

```bash
./target/release/ms --callgraph tests/chain/3/callgraph.json \
  --load-file tests/chain/3/load.json --rps 8000 --n 200000 --seed 1 \
  --lb-policy power-of-two

./target/release/ms --callgraph tests/chain/3/callgraph.json \
  --load-file tests/chain/3/load.json --rps 8000 --n 200000 --seed 1 \
  --lb-policy amphiqueue --pull-policy least-request
```

Each run takes a few seconds. It prints per-service and per-replica utilization, then each API's SLO and latency percentiles. Compare the `P(latency > SLO)` lines:

| Policy | `P(latency > SLO)` (SLO = 16 ms) |
|--------|----------------------------------|
| power-of-two | 0.309 |
| amphiqueue | 0.162 |

### 4. Plot a load sweep

```bash
.venv/bin/python plot_ms_chain_load_compare.py --chain 3 --seed 1 \
  --n 50000 --load-min 0.5 --load-max 0.9 --load-step 0.2
```

The script takes about 90 s. It runs each config at loads 0.5, 0.7 and 0.9 and writes `output/ms_chain3_load_compare_slo.pdf`, which plots SLO violations (%) against load:
- P2C
- RR
- R
- CPull
- AmphiQueue
- AmphiQueue-EDF

Drop the range flags and `--n` to sweep the default 0.1–0.9 in steps of 0.1 at n = 100,000.

## Microservice simulator (`ms`)

### Model

Each API receives Poisson arrivals at its `rps`. A request enters through a per-API edge balancer and then traverses the call graph as nested synchronous RPCs:
- A replica does its local work.
- It calls its children one after another, in edge order, through its own outbound balancer.
- It waits for each child to return, then returns to its caller.

Every replica keeps its own queue and runs `cpu / replicas` requests at once.

```mermaid
flowchart LR
  U["Poisson source<br/>(per API)"] --> E["Edge balancer<br/>(per API)"]
  E --> F["frontend replicas"]
  F -->|"outbound balancer<br/>per replica"| B1["backend1 replicas"]
  B1 -->|"outbound balancer<br/>per replica"| B2["backend2 replicas"]
  B2 -.->|return| B1 -.->|return| F -.->|done| S["Stats"]
```

[docs/microservice-simulation.md](docs/microservice-simulation.md) covers the full design: entities, wiring, request flow and metrics.

### Inputs

`callgraph.json` lists services and the calls between their endpoints:

```json
{
  "nodes": [
    { "id": "USER", "interfaces": [{ "name": "USER" }] },
    { "id": "frontend", "interfaces": [{ "name": "handle", "avg_rt": 1 }], "cpu": 10, "replicas": 10 },
    { "id": "backend1", "interfaces": [{ "name": "f1", "avg_rt": 1 }], "cpu": 10, "replicas": 10 }
  ],
  "edges": [
    { "source": "USER", "target": "frontend:handle" },
    { "source": "frontend:handle", "target": "backend1:f1", "api": "handle" }
  ]
}
```

- `avg_rt` is the endpoint's mean service time in ms. `--service-dist` turns the mean into samples.
- `cpu` sets the total concurrency of a service, and `replicas` splits it into servers.
- Each `USER → service:endpoint` edge defines an API named after the endpoint. The `api` field tags the edges that API follows.

`load.json` sets each API's rate and SLO:

```json
{ "handle": { "rps": 5000, "slo_ms": 16 } }
```

`--rps` and `--slo-ms` override these values for every API.

### Policies

`--lb-policy` picks the outbound policy. The edge balancer uses power-of-two for most policies (`random` for `cl-r`); the push policies `random`, `power-of-two`, `least-request` and `round-robin` use the same policy at the edge.

| `--lb-policy` | Kind | Description |
|---------------|------|-------------|
| `power-of-two` (default) | push, per caller replica | Sample two replicas; pick the one with fewer local in-flight requests |
| `least-request` | push, per caller replica | Fewest local in-flight requests |
| `round-robin` | push, per caller replica | Cycle through a shuffled replica order |
| `random` | push, per caller replica | Uniform random replica |
| `prequal` | push, per caller replica | Async requests-in-flight probe pool ([docs](docs/prequal-policy.md)) |
| `amphiqueue` | pull, per caller replica | Callers queue requests locally; replicas with free capacity pull. Needs `--pull-policy` ([docs](docs/amphiqueue-policy.md)) |
| `amphiqueue-share` | pull, per sidecar | One sidecar serves `--amphiqueue-share N` replicas |
| `centralized` | pull, shared | One pull queue per downstream service (CPull in the plots) |
| `jbsq` | pull, shared | Centralized queue with up to `--jbsq-n` pulled requests per replica ([docs](docs/jbsq-policy.md)) |
| `cl`, `cl-lr`, `cl-rr`, `cl-r`, `cl-prequal` | push, shared | One balancer per downstream service: power-of-two, least-request, round-robin, random, Prequal |
| `corr` | push, shared | Experimental |

Options that refine a policy:

| Flag | Values | Effect |
|------|--------|--------|
| `--pull-policy` | `random`, `power-of-two`, `least-request`, `round-robin` | Which replica a pull intent targets (`amphiqueue*` only) |
| `--amphiqueue-sched` | omit, `fcfs`, `edf`, `edf+` | Omit to bind each pull to its request; otherwise a free replica takes the oldest (`fcfs`) or earliest-deadline (`edf`) request in the caller's queue. `edf+` also orders the replica's pull-intent queue by deadline |
| `--centralized-sched` | `fcfs` (default), `edf` | Order of the shared pull queue (`centralized`, `jbsq`) |
| `--scheduling` | `fifo` (default), `edf` | Order of each replica's local queue ([docs](docs/scheduling.md)) |
| `--lb-subset-size` | `0` (all) or `k` | Each outbound balancer sees only `k` replicas; edge balancers always see all. Unsupported with `prequal`, `amphiqueue-share`, `cl*` and `corr`. With `centralized` and `jbsq`, subsets must evenly partition the callee's replicas |
| `--lb-subset-policy` | `deterministic` (default), `random` | How subsets are assigned |

### Other options

| Flag | Default | Effect |
|------|---------|--------|
| `--n` | `1000000` | Total requests, split across APIs by rate |
| `--seed` | random | RNG seed; fix it for reproducible runs |
| `--service-dist` | `exp` | `exp`, `fixed`, or `bimodal` (90% mean 0.5, 10% mean 5.5, scaled to `avg_rt`) |
| `--scale N` | `0` | Add N cores and N replicas to every service |
| `--eq-scale N` or `NAME=N` | none | Add N cores and N replicas and stretch `avg_rt` so the service's capacity stays the same. Repeatable |
| `--format` | `human` | `human` or `json` |
| `--trace`, `--trace-limit` | off, `5` | Print a per-request timeline to stderr |

### Output

The `human` format prints utilization and per-API latency percentiles. The `json` format adds per-request and per-service detail for the plot scripts:

| Field | Contents |
|-------|----------|
| `by_api.<api>` | `e2e_ms`, `processing_time_ms`, `unloaded_latency_p99_ms`, `slo_latency_ms`, `prob_latency_gt_slo` |
| `by_microservice.<svc>` | inter-arrival, inter-departure, response time, queueing delay, cumulative queueing delay (ms) |
| `microservice_utilization_pct`, `server_utilization_pct` | Utilization per service and per replica |
| `server_avg_queue`, `server_avg_queue_inflight` | Time-averaged queue length per replica, without and with in-flight requests |

### Fixtures

| Fixture | Topology |
|---------|----------|
| `tests/chain/{2,3,6,10}` | Chain of 2–10 services; 10 replicas × 1 core each; `avg_rt` 1 ms |
| `tests/chain/3_r5` | Chain of 3 with 5 replicas × 2 cores each |
| `tests/fanin/{single,multi}` | API `f1`: `frontend` calls `backend1` and `backend2`, which both call `shared`. One replica per service, or several |
| `tests/fanout/{scaleup,scaleout}` | `frontend` (one 3-core replica) calls two backends. Each backend is one 3-core replica (`scaleup`) or three 1-core replicas (`scaleout`). Only `scaleup` has a `load.json` |
| `tests/client_server/{single,multi}_replica` | One service |
| `tests/caller_queue` | One caller, one callee with 4 cores |

## Plotting

Each script builds the release binary first unless you pass a prebuilt one (`--binary`; `--ms-binary` or `--lb-binary` in `analyze/` and `compare_lb_ms.py`). Most scripts write a PDF to `output/`, and `--comment <label>` adds a suffix to the file name; `compare_lb_ms.py` writes PDFs only with `--plot`. Run any script with `--help` for its full options. Scripts that compare configs read them from the `DEFAULT_CONFIGS` list at the top of the file; select a subset with `--config-index`.

### `ms` plots

| Script | Plot |
|--------|------|
| [`plot_ms_chain_load_compare.py`](plot_ms_chain_load_compare.py) | SLO violations (%) vs load on one chain (`--chain 3\|6\|10`), one line per config |
| [`plot_ms_chain_slo_heatmap.py`](plot_ms_chain_slo_heatmap.py) | Heatmap of SLO violations: chain depth (3, 6, 10) × load, for one policy |
| [`plot_ms_occupancy_compare.py`](plot_ms_occupancy_compare.py) | Mean queue length per service tier at one load (default 0.7), one point per config |
| [`plot_ms_cumulative_queueing_std.py`](plot_ms_cumulative_queueing_std.py) | Variance of cumulative queueing delay by tier: simulation vs an independent-hops model |
| [`plot_cdfs.py --simulator ms`](plot_cdfs.py) | Per-API end-to-end latency CDF |
| [`analyze/ms_service_distributions.py`](analyze/ms_service_distributions.py) | Per-service CDFs of inter-arrival, inter-departure, response time and queueing delay ([docs](docs/analyze.md)) |

Chain scripts map load to rate through capacity: load 0.8 on `chain/3` means 8,000 requests/s. The SLO-based scripts calibrate the SLO per config, unless the config fixes `slo_ms`: twice the p99 processing time of a run at the fixture's rate. In the load-compare, occupancy and cumulative-queueing scripts, `--scale N` adds N cores and replicas to every tier and raises the rate to keep load constant. `--eq-scale` adds them too but stretches `avg_rt`, so capacity and rate stay the same.

Examples:

```bash
.venv/bin/python plot_ms_chain_slo_heatmap.py --lb-policy amphiqueue --pull-policy least-request
.venv/bin/python plot_ms_occupancy_compare.py --chain 6 --load 0.8 --seed 1
.venv/bin/python plot_cdfs.py --simulator ms --callgraph tests/fanin/multi/callgraph.json \
  --load-file tests/fanin/multi/load.json --n 100000
```

### `lb` plots

| Script | Plot |
|--------|------|
| [`plot_cdfs.py`](plot_cdfs.py) | End-to-end latency CDF of one run |
| [`plot_lb_sweep.py`](plot_lb_sweep.py) | A metric vs one swept parameter (`--sweep load\|clients\|servers\|concurrency\|lb-subset-size`), one line per policy |
| [`plot_lb_load_compare.py`](plot_lb_load_compare.py) | A metric vs load for named configs |
| [`plot_lb_subset_compare.py`](plot_lb_subset_compare.py) | A metric vs subset size at a fixed load |
| [`plot_lb_centralized_compare.py`](plot_lb_centralized_compare.py) | Centralized vs power-of-two with extra servers, at equal arrival rate |
| [`plot_lb_express_heatmap.py`](plot_lb_express_heatmap.py) | Express-lane pool size × delay threshold |
| [`optimize_express_lane.py`](optimize_express_lane.py) | Grid search over express-lane parameters (log only) |
| [`compare_lb_ms.py`](compare_lb_ms.py) | Checks that `lb` and `ms` agree on equivalent topologies |

## Flat simulator (`lb`)

`lb` simulates clients, each with its own load balancer, in front of a shared pool of servers. Load is the target utilization; with exponential service times the mean is 1 s.

```bash
./target/release/lb --servers 10 --clients 10 --load 0.8 --n 100000 --lb-policy power-of-two
./target/release/lb --servers 10 --clients 10 --load 0.8 --n 100000 \
  --lb-policy amphiqueue --pull-policy least-request
```

It shares the push, `centralized`, `amphiqueue` and `prequal` policies with `ms`. It adds options that `ms` lacks:
- configurable bimodal service times (`--service-modes`, `--service-mode-probs`);
- constant arrivals;
- express lanes ([docs](docs/expresslane.md));
- work shedding ([docs](docs/work-shedding.md)).

See [docs/lb-simulation.md](docs/lb-simulation.md) for the design, and [docs/lb-vs-ms.md](docs/lb-vs-ms.md) for a feature comparison of the two simulators.

## Related

The [AmphiQueue repository](https://github.com/roshanfer-project/amphiqueue) holds the sidecar, the benchmark generator, and the cluster experiments. It includes this simulator as the `lb-simulator` submodule.

## License

[MIT](LICENSE).

# lbsim — local four-layer load-balancer simulator

A deterministic, event-driven simulator of a transport (L4) load balancer. It
models backends, TCP connections, UDP flows, draining, staged admission and
stream reclamation, plus two interchangeable load policies so the same traffic
replay can be compared under each one.

Everything is in-process and local: no sockets, no threads, no wall clock. Time
is simulated in milliseconds and the replay is reproducible to the event.

## Quick start

```bash
python3 -m lbsim demo                          # staging + drain + sweeps
python3 -m lbsim generate --out traffic.json   # write a deterministic replay
python3 -m lbsim replay traffic.json --policy active-time
python3 -m lbsim compare traffic.json          # same replay, both policies
python3 -m unittest discover -s tests -v       # 36 tests
```

Try `--idle-gap-ms 500`, `--min-transport-samples 5`, `--no-staging` or
`--ttl 5000` to see the knobs described below change routing.

## The five behaviours the design is built around

### 1. A newly registered backend must earn its traffic

`ReadinessConfig` stages every newly registered backend. While staged it:

* may hold at most `probe_base_streams + samples // samples_per_probe_slot`
  concurrent probe flows (hard cap `max_probe_streams`);
* takes a reduced effective weight
  (`staged_traffic_share + samples * staged_share_per_sample`, capped at 1.0);
  once it sits at its probe-concurrency cap its effective weight drops to
  **0.0**, so it keeps serving its existing probes but takes no further
  arrivals until one closes. This is what stops a zero-load newcomer from
  monopolising every open;
* records two independent kinds of live sample:
  * **establishment** — a flow opened on this incarnation of the backend, and
    a confirmed handshake (`ACK open`);
  * **transport** — payload actually forwarded (`DATA`, either direction);
* graduates to `ACTIVE` only when `min_age_ms`, `min_connect_samples` and
  `min_transport_samples` are all satisfied. Graduation is checked on schedule
  ticks and immediately when a sample arrives, so a backend is not held back a
  full tick after it is provably ready.

Samples are per-incarnation: they are reset on retirement and re-admission
(`Backend.stage`). `--no-staging` uses `ReadinessConfig.disabled()` when you
want a plain least-load baseline.

### 2. Draining never loses a routed stream

`start_drain` only removes a backend from *selection*. Streams already mapped to
it keep forwarding in **both** directions (`c2b` and `b2c`) through the drain.
Each one is closed by its own lifecycle; `drain_complete` is emitted only when
the backend's stream set becomes empty. `retire_backend` is the separate, hard
operation that force-closes and records `stream_dropped` — draining never does
that.

### 3. A client half-close does not kill the read direction

`HALF_CLOSE` from the client closes `client_open` only. Backend-to-client
payload keeps flowing until the client closes for real (which ends the read
side too) or the backend closes its side. The simulator refuses, and reports, a
`c2b` byte that arrives after the client's write side closed — it never
silently re-routes or reopens a stream.

### 4. UDP flows that never emit a close are reclaimed

UDP flows get a sweep deadline (`udp_ttl_ms`) computed from their last
activity; each datagram extends it. A flow that goes quiet is reclaimed when
that deadline passes. `FLOW_CLOSE` releases a flow immediately. TCP streams use
the separate, longer `stream_ttl_ms` for the same mechanism.

### 5. A stale reclamation notice cannot touch a respawned stream

Every stream carries a `Token = (stream_id, backend_generation, incarnation)`.
A sweep seals a `PendingReclaim` with that token. Delivery re-validates it
under a per-backend critical section:

* backend retired — rejected (`backend_retired`);
* id now owned by a *different* incarnation — rejected (`stale_token`), no
  close, no economy notification, no rebalance;
* flow already closed normally — a benign no-op;
* flow kept talking past the deadline — re-armed at the new deadline.

Stream ids are never recycled within a cluster, and backend generations
increment on every re-admission, so both guards have to fail for a new stream to
be affected (they cannot).

## Load policies

Both report a **normalised** load in connection-equivalents and the selector
compares `load / effective_weight`; ties rotate by pick stamp, so no backend is
starved by alphabetical tie-breaking. A staged backend at its probe cap is
weight `0.0` and is skipped entirely; if every backend were capped the
simulator raises `BalanceError` rather than route past the sample gates.

| policy | measures | character |
| --- | --- | --- |
| `conn-count` | number of open streams | cheap, but a dormant long-lived connection weighs as much as a busy one |
| `active-time` | time-integrated activity | discounts idle connections, but must remember work to stay fair under churn |

`active-time` accrues time only while a stream is actually doing something,
caps each idle gap at `idle_activity_gap_ms`, keeps a decaying memory of the
work completed streams did (so a backend that churns short flows does not
reset to zero and look idle), and decays that memory with a half-life.

`--refresh 50` makes the economy observe load once per 50 ms instead of on every
packet, modelling a balancer that polls rather than samples continuously.

### Comparing the two on one replay

`lbsim compare file.json` feeds the **same event list** to two independent
clusters and diffs the per-stream outcomes. Only routing and lifecycle fields
may differ; the input bytes and processed-event count are identical by
construction. Each report includes:

* `admitted_per_backend`, `bytes_per_backend`;
* `fairness_deviation` — mean per-window deviation from an even split (aggregate
  shares can look even while a backend is starved mid-replay);
* `staged_admitted` — flows routed while the backend was still staged;
* `graduated` — when each backend earned traffic;
* `reclaim_fired` / `reclaim_rejected_stale`.

## Event model

| kind | meaning |
| --- | --- |
| `register_backend` | meta = weight; a retired name starts a new generation |
| `drain_backend` | stop new selection, keep live streams |
| `retire_backend` | force-close everything owned |
| `open` / `flow_open` | start a TCP connection / UDP flow (optional `target`) |
| `ack` | `target="open"` handshake confirmation, or `target="c2b"/"b2c"` payload |
| `data` | payload, `target="c2b"` or `"b2c"` |
| `half_close` | `target="client"` (FIN) or `"backend"` |
| `close` | `target="client"` (whole stream) or `"backend"` |
| `flow_close` | explicit UDP close |
| `tick` / `sample_interval` | graduation checks / economy snapshots |
| `reclaim_ttl` / `reclaim_deliver` | deliver a sealed reclamation notice |

Only `open`/`flow_open` can create a stream. `data` against a closed or
unknown stream is refused and logged, never implicitly re-opened.

## Layout

```
lbsim/
  events.py    event kinds and the Event record
  cluster.py   backends, streams, selection, draining, stale-safe reclamation
  economy.py   conn-count and active-time policies, readiness config
  sim.py       deterministic replay driver, reports, file loading
  traffic.py   seeded scenario generator / replay writer
  recorder.py  append-only structured log of everything the balancer did
  cli.py       generate / replay / compare / demo
tests/
  test_lbsim.py
```

The `Recorder` is the audit surface: every admission, sample, half-close,
drain completion, withdrawal, seal and rejection is a record. Inspect it in a
test with `rec.filter(kind=...)`, or replay a run and diff two record streams.

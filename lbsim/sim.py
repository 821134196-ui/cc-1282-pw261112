"""Deterministic event-driven simulator and experiment reports.

The :class:`Simulator` owns the cluster, a priority queue ordered by
``(time, sequence)`` and the reclamation clock.  All randomness in the traffic
generator is seeded, so a replay is byte-for-byte reproducible: comparing two
load policies over "the same traffic" means feeding both the exact same event
list.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .cluster import (
    BACKEND,
    B2C,
    DRAINING,
    RETIRED,
    STAGED,
    TCP,
    UDP,
    Backend,
    BalanceError,
    Cluster,
    PendingReclaim,
    Stream,
)
from .economy import LoadSnapshot, ReadinessConfig, make_economy
from .events import (
    ACK,
    CLOSE,
    DATA,
    FLOW_CLOSE,
    FLOW_OPEN,
    HALF_CLOSE,
    HALF_OPEN,
    OPEN,
    RECLAIM_DELIVER,
    RECLAIM_TTL,
    SAMPLE_INTERVAL,
    TICK,
    Event,
)
from .recorder import Recorder


# ----------------------------------------------------------------------------
# Reports
# ----------------------------------------------------------------------------
@dataclass
class StreamReport:
    stream_id: str
    kind: str = TCP
    backend: Optional[str] = None
    opened_t: Optional[float] = None
    closed_t: Optional[float] = None
    client_bytes: int = 0
    backend_bytes: int = 0
    refused_bytes: int = 0
    acked: bool = False

    @property
    def forwarded_bytes(self) -> int:
        return self.client_bytes + self.backend_bytes

    def as_dict(self) -> dict:
        return {
            "stream_id": self.stream_id,
            "kind": self.kind,
            "backend": self.backend,
            "opened_t": self.opened_t,
            "closed_t": self.closed_t,
            "client_bytes": self.client_bytes,
            "backend_bytes": self.backend_bytes,
            "refused_bytes": self.refused_bytes,
            "acked": self.acked,
        }


@dataclass
class BalanceReport:
    """Outcome of one replay under one policy."""

    policy: str
    scenario: str
    events_processed: int = 0
    streams: Dict[str, StreamReport] = field(default_factory=dict)
    admitted_per_backend: Dict[str, int] = field(default_factory=dict)
    bytes_per_backend: Dict[str, int] = field(default_factory=dict)
    refused_events: int = 0
    refused_bytes: int = 0
    errors: List[str] = field(default_factory=list)
    snapshots: List[dict] = field(default_factory=list)
    reclaim_rejected_stale: int = 0
    reclaim_fired: int = 0
    drain_dropped_streams: int = 0
    drains_completed: int = 0
    graduated: List[dict] = field(default_factory=list)
    opens_by_backend: Dict[str, List[float]] = field(default_factory=dict)
    staged_admitted: Dict[str, int] = field(default_factory=dict)
    max_share: float = 0.0
    min_share: float = 0.0
    share_spread: float = 0.0
    finished_t: float = 0.0
    #: mean absolute deviation of a backend's traffic share from an even
    #: split, per sampling window (lower is fairer)
    fairness_deviation: float = 0.0

    @property
    def total_bytes(self) -> int:
        return sum(r.forwarded_bytes for r in self.streams.values())

    def bytes_per_backend_total(self) -> int:
        return sum(self.bytes_per_backend.values())

    @property
    def forwarded_bytes(self) -> int:
        return self.total_bytes

    def to_dict(self) -> dict:
        return {
            "policy": self.policy,
            "scenario": self.scenario,
            "events_processed": self.events_processed,
            "admitted_per_backend": dict(sorted(self.admitted_per_backend.items())),
            "bytes_per_backend": dict(sorted(self.bytes_per_backend.items())),
            "refused_events": self.refused_events,
            "refused_bytes": self.refused_bytes,
            "errors": list(self.errors),
            "reclaim_rejected_stale": self.reclaim_rejected_stale,
            "reclaim_fired": self.reclaim_fired,
            "drain_dropped_streams": self.drain_dropped_streams,
            "drains_completed": self.drains_completed,
            "graduated": list(self.graduated),
            "staged_admitted": dict(sorted(self.staged_admitted.items())),
            "share_spread": round(self.share_spread, 4),
            "fairness_deviation": round(self.fairness_deviation, 4),
            "max_share": round(self.max_share, 4),
            "min_share": round(self.min_share, 4),
            "finished_t": round(self.finished_t, 3),
            "snapshots": self.snapshots,
            "streams": {k: v.as_dict() for k, v in sorted(self.streams.items())},
        }


@dataclass
class ComparisonReport:
    """Side-by-side replay of the same event list under two policies."""

    scenario: str
    left: BalanceReport
    right: BalanceReport
    stream_diffs: List[dict] = field(default_factory=list)
    #: Both runs were fed the same event list by construction.
    event_list_identical: bool = True

    @property
    def identical_routing(self) -> bool:
        """Did both policies route every stream the same way?"""
        return not self.stream_diffs

    def summary(self) -> dict:
        return {
            "scenario": self.scenario,
            "left_policy": self.left.policy,
            "right_policy": self.right.policy,
            "left": {
                "admitted": self.left.admitted_per_backend,
                "refused_events": self.left.refused_events,
                "share_spread": round(self.left.share_spread, 4),
                "fairness_deviation": round(self.left.fairness_deviation, 4),
                "bytes": self.left.total_bytes,
                "errors": len(self.left.errors),
            },
            "right": {
                "admitted": self.right.admitted_per_backend,
                "refused_events": self.right.refused_events,
                "share_spread": round(self.right.share_spread, 4),
                "fairness_deviation": round(self.right.fairness_deviation, 4),
                "bytes": self.right.total_bytes,
                "errors": len(self.right.errors),
            },
            "differing_streams": len(self.stream_diffs),
        }

    def to_dict(self) -> dict:
        return {
            "scenario": self.scenario,
            "event_list_identical": self.event_list_identical,
            "identical_routing": self.identical_routing,
            "summary": self.summary(),
            "left": self.left.to_dict(),
            "right": self.right.to_dict(),
            "stream_diffs": self.stream_diffs,
        }


# ----------------------------------------------------------------------------
# Simulator
# ----------------------------------------------------------------------------
class Simulator:
    """Drives a replay end to end.

    Parameters map directly onto the cluster/policy configuration; the
    ``policy`` string selects which load estimator the balancer uses.
    """

    def __init__(
        self,
        *,
        policy: str = "conn-count",
        readiness: Optional[ReadinessConfig] = None,
        stream_ttl_ms: float = 60_000.0,
        udp_ttl_ms: Optional[float] = None,
        refresh_ms: float = 0.0,
        scenario_name: str = "unnamed",
        recorder: Optional[Recorder] = None,
    ) -> None:
        self.recorder = recorder or Recorder()
        self.readiness = readiness or ReadinessConfig()
        self.policy = policy
        self.scenario_name = scenario_name
        self.cluster = Cluster(
            economy=make_economy(
                policy,
                refresh_ms=refresh_ms,
                idle_gap_ms=self.readiness.idle_activity_gap_ms,
            ),
            recorder=self.recorder,
            readiness=self.readiness,
            stream_ttl_ms=stream_ttl_ms,
            udp_ttl_ms=udp_ttl_ms,
        )
        self._queue: List[Tuple[float, int, Event]] = []
        self._seq = 0
        self._now = 0.0
        self._stream_reports: Dict[str, StreamReport] = {}
        self._errors: List[str] = []
        self.report = BalanceReport(
            policy=self.cluster.economy.name, scenario=scenario_name
        )

    # ---- helpers ----------------------------------------------------------
    @property
    def now(self) -> float:
        return self._now

    @property
    def effective_policy_name(self) -> str:
        return self.cluster.economy.name if self.cluster.economy else self.policy

    def push(self, event: Event) -> Event:
        self._seq += 1
        event = event.with_seq(self._seq)
        heapq_push(self._queue, (event.t, event.seq, event))
        return event

    def push_all(self, events: Iterable[Event]) -> None:
        for ev in events:
            self.push(ev)

    def _report_for(self, sid: str) -> StreamReport:
        rep = self._stream_reports.get(sid)
        if rep is None:
            rep = StreamReport(stream_id=sid)
            self._stream_reports[sid] = rep
        return rep

    def _record_refusal(self, ev: Event, why: str) -> None:
        self.report.refused_events += 1
        self.report.refused_bytes += ev.size
        if ev.stream_id:
            self._report_for(ev.stream_id).refused_bytes += ev.size
        self._errors.append(f"t={ev.t}: {ev.kind} {ev.stream_id}: {why}")
        self.recorder.add(kind="refused", t=ev.t, stream_id=ev.stream_id,
                          reason=why, event_kind=ev.kind)

    # ---- scheduling ------------------------------------------------------
    def _schedule_ttl(self, backend: Backend, stream: Stream, now: float) -> None:
        notice = self.cluster.seal_reclaim(
            backend.name, stream.id, stream.token, now,
            fire_at=stream.ttl_at, reason="ttl",
        )
        self._push_reclaim(notice)

    def _push_reclaim(self, notice: PendingReclaim) -> None:
        self._seq += 1
        ev = Event(
            t=notice.fire_at, kind=RECLAIM_TTL, stream_id=notice.stream_id,
            target=notice.backend, flow_type="any", meta=notice, seq=self._seq,
        )
        heapq_push(self._queue, (notice.fire_at, self._seq, ev))

    def _ensure_open(self, ev: Event) -> Optional[Stream]:
        """Attach to an open stream.  Only OPEN/FLOW_OPEN may create one.

        DATA or ACK that references a closed or never-opened stream is
        refused: silently re-routing it would violate half-close and drain
        semantics (a stale byte could spawn a brand-new flow).
        """
        sid = ev.stream_id
        if sid is None:
            raise BalanceError(f"{ev.kind} event has no stream id")
        stream = self.cluster.streams.get(sid)
        if stream is not None and not stream.closed:
            return stream
        if ev.kind not in (OPEN, FLOW_OPEN):
            why = "already closed" if stream is not None else "never opened"
            self._record_refusal(ev, f"stream {sid!r} is {why}; {ev.kind} not forwarded")
            return None
        flow_type = ev.flow_type if ev.flow_type in (TCP, UDP) else TCP
        try:
            stream = self.cluster.open_stream(
                sid, ev.t, flow_type=flow_type,
                backend=ev.target if flow_type == TCP else None,
            )
        except BalanceError as exc:
            self._record_refusal(ev, str(exc))
            return None
        self._on_admitted(ev, stream)
        return stream

    def _on_admitted(self, ev: Event, stream: Stream) -> None:
        rep = self._report_for(stream.id)
        rep.kind = stream.kind
        rep.backend = stream.backend
        rep.opened_t = stream.open_t
        self.report.admitted_per_backend[stream.backend] = (
            self.report.admitted_per_backend.get(stream.backend, 0) + 1
        )
        self.report.opens_by_backend.setdefault(stream.backend, []).append(stream.open_t)
        if stream.generation == self.cluster.backends[stream.backend].generation and (
            self.cluster.backends[stream.backend].state == STAGED
        ):
            self.report.staged_admitted[stream.backend] = (
                self.report.staged_admitted.get(stream.backend, 0) + 1
            )
        self._schedule_ttl(self.cluster.backends[stream.backend], stream, ev.t)

    # ---- main loop -------------------------------------------------------
    def run(self, events: Sequence[Event], *, max_events: int = 100_000_000,
            horizon: Optional[float] = None) -> BalanceReport:
        self.push_all(events)
        processed = 0
        while self._queue and processed < max_events:
            t, seq, ev = self._queue[0]
            if horizon is not None and t > horizon:
                break
            heapq_pop(self._queue)
            self._now = max(self._now, t)
            self.cluster.now = t
            self._dispatch(ev)
            processed += 1
        self.report.events_processed += processed
        self._finalize_report()
        return self.report

    def _dispatch(self, ev: Event) -> None:
        kind = ev.kind
        try:
            if kind == OPEN:
                self._on_open(ev)
            elif kind == ACK:
                self._on_ack(ev)
            elif kind == DATA:
                self._on_data(ev)
            elif kind == HALF_CLOSE:
                self._on_half_close(ev, BACKEND if ev.target == BACKEND else "client")
            elif kind == HALF_OPEN:
                self._on_half_close(ev, BACKEND)
            elif kind == CLOSE:
                self._on_close(ev)
            elif kind == FLOW_OPEN:
                self._on_flow_open(ev)
            elif kind == FLOW_CLOSE:
                self._on_flow_close(ev)
            elif kind == TICK:
                self.cluster.tick(ev.t)
            elif kind == SAMPLE_INTERVAL:
                self._on_sample_interval(ev)
            elif kind == RECLAIM_TTL:
                self._on_reclaim_ttl(ev)
            elif kind == "register_backend":
                weight = float(ev.meta) if ev.meta is not None else 1.0
                self.cluster.register_backend(ev.target, weight=weight, now=ev.t)
            elif kind == "drain_backend":
                self.cluster.start_drain(ev.target, ev.t)
            elif kind == "retire_backend":
                self.cluster.retire_backend(ev.target, ev.t)
            elif kind == RECLAIM_DELIVER:
                notice = ev.meta
                if not isinstance(notice, PendingReclaim):
                    raise BalanceError("reclaim_deliver event needs a sealed notice")
                self._deliver_notice(notice, ev.t)
            else:
                raise BalanceError(f"unknown event kind {kind!r}")
        except BalanceError as exc:
            self._record_refusal(ev, str(exc))

    # ---- handlers -------------------------------------------------------
    def _on_open(self, ev: Event) -> None:
        self._ensure_open(ev)

    def _on_flow_open(self, ev: Event) -> None:
        self._ensure_open(ev)

    def _on_ack(self, ev: Event) -> None:
        stream = self._ensure_open(ev)
        if stream is None:
            return
        if ev.target == "open":
            self.cluster.ack(stream.id, ev.t)
            self._report_for(stream.id).acked = True
        elif ev.target in ("c2b", "b2c"):
            self._forward(ev, stream, ev.target)
        else:
            raise BalanceError(f"ACK event needs target 'open', 'c2b' or 'b2c'")

    def _on_data(self, ev: Event) -> None:
        stream = self._ensure_open(ev)
        if stream is None:
            return
        direction = ev.target if ev.target in ("c2b", "b2c") else None
        if direction is None:
            raise BalanceError(f"DATA event needs direction 'c2b'/'b2c', got {ev.target!r}")
        self._forward(ev, stream, direction)

    def _forward(self, ev: Event, stream: Stream, direction: str) -> None:
        self.cluster.data(stream.id, direction, ev.size, ev.t)
        rep = self._report_for(stream.id)
        if ev.target == B2C or direction == B2C:
            rep.backend_bytes += ev.size
        else:
            rep.client_bytes += ev.size
        self.report.bytes_per_backend[stream.backend] = (
            self.report.bytes_per_backend.get(stream.backend, 0) + ev.size
        )

    def _on_half_close(self, ev: Event, side: str) -> None:
        stream = self.cluster.streams.get(ev.stream_id or "")
        if stream is None or stream.closed:
            self._record_refusal(ev, f"half-close on unknown stream {ev.stream_id!r}")
            return
        if side == BACKEND:
            self.cluster.half_close_backend(stream.id, ev.t)
        else:
            self.cluster.half_close_client(stream.id, ev.t)
        if stream.closed:
            self._report_for(stream.id).closed_t = stream.closed_t

    def _on_close(self, ev: Event) -> None:
        stream = self.cluster.streams.get(ev.stream_id or "")
        if stream is None or stream.closed:
            # Idempotent: a duplicated close after a sweep is not an error.
            return
        if ev.target == BACKEND:
            self.cluster.close_backend(stream.id, ev.t)
        else:
            self.cluster.close_client(stream.id, ev.t)
        if stream.closed:
            self._report_for(stream.id).closed_t = stream.closed_t

    def _on_flow_close(self, ev: Event) -> None:
        stream = self.cluster.streams.get(ev.stream_id or "")
        if stream is None or stream.closed:
            return
        self.cluster.close_stream(stream.id, ev.t, why="flow_close")
        self._report_for(stream.id).closed_t = stream.closed_t

    def _on_reclaim_ttl(self, ev: Event) -> None:
        notice: Optional[PendingReclaim] = ev.meta
        if notice is None:
            return
        self._deliver_notice(notice, ev.t)

    def _deliver_notice(self, notice: PendingReclaim, now: float) -> None:
        result = self.cluster.deliver_reclaim(notice, now)
        if result.rejected_reason == "stale_token":
            self.report.reclaim_rejected_stale += 1
        elif result.applied:
            self.report.reclaim_fired += 1
            if result.stream is not None and result.stream.closed_t is not None:
                self._report_for(result.stream.id).closed_t = result.stream.closed_t
        elif result.reschedule_at is not None:
            # The flow spoke after the notice was sealed; re-arm at its new
            # deadline instead of rescheduling at the old (already past) time.
            notice.fire_at = result.reschedule_at
            notice.rejected_reason = None
            self._push_reclaim(notice)

    def _on_sample_interval(self, ev: Event) -> None:
        for bk in self.cluster.backends.values():
            if bk.state in (DRAINING, RETIRED):
                continue
            if self.cluster.economy is None:
                break
            snap = self.cluster.economy.fresh_snapshot(bk, ev.t)
            self.report.snapshots.append(snap.as_dict())
        self.cluster.tick(ev.t)

    # ---- finalisation ---------------------------------------------------
    def _finalize_report(self) -> None:
        for sid, stream in self.cluster.streams.items():
            rep = self._report_for(sid)
            if rep.opened_t is None:
                rep.opened_t = stream.open_t
            if rep.backend is None:
                rep.backend = stream.backend
        for rec in self.recorder.filter(kind="stream_close"):
            rep = self._stream_reports.get(rec.fields.get("stream_id", ""))
            if rep is not None and rep.closed_t is None:
                rep.closed_t = rec.t
        self.report.streams = dict(self._stream_reports)
        self.report.errors = list(self._errors)
        self.report.drain_dropped_streams = len(self.recorder.filter(kind="stream_dropped"))
        self.report.drains_completed = len(self.recorder.filter(kind="drain_complete"))
        self.report.graduated = [
            {
                "backend": r.fields["backend"],
                "t": r.t,
                "generation": r.fields.get("generation"),
                "samples": r.fields.get("samples"),
            }
            for r in self.recorder.filter(kind="backend_graduated")
        ]
        self.report.finished_t = self._now
        admitted = self.report.admitted_per_backend
        total = sum(admitted.values())
        if admitted and total:
            shares = [v / total for v in admitted.values()]
            self.report.max_share = max(shares)
            self.report.min_share = min(shares)
            self.report.share_spread = self.report.max_share - self.report.min_share
        self.report.fairness_deviation = self._fairness_deviation()

    def _fairness_deviation(self, bucket_ms: float = 500.0) -> float:
        """Mean per-window deviation from an even split of opens.

        Aggregate shares can look even while one backend is starved for most
        of the replay and only catches up at the end.  This measures the
        distribution window by window instead.
        """
        opens = self.report.opens_by_backend
        active = [b for b, times in opens.items() if times]
        if len(active) < 2:
            return 0.0
        buckets: Dict[int, Dict[str, int]] = {}
        for backend, times in opens.items():
            for t in times:
                bucket = int(t // bucket_ms)
                counts = buckets.setdefault(bucket, {})
                counts[backend] = counts.get(backend, 0) + 1
        deviations = []
        ideal = 1.0 / len(active)
        for counts in buckets.values():
            window_total = sum(counts.values())
            if window_total < len(active):
                continue
            for backend in active:
                deviations.append(abs(counts.get(backend, 0) / window_total - ideal))
        return sum(deviations) / len(deviations) if deviations else 0.0


# ----------------------------------------------------------------------------
# Traffic loading / running
# ----------------------------------------------------------------------------
def load_traffic(path: str) -> List[Event]:
    """Load a replay from a JSON document.

    Two shapes are accepted: a list of event objects, or an object with an
    ``events`` list.  Fields map 1:1 onto :class:`~lbsim.events.Event`.
    """
    with open(path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
    raw = doc.get("events", []) if isinstance(doc, dict) else doc
    if not isinstance(raw, list):
        raise ValueError(f"{path}: expected an event list or an object with 'events'")
    events = []
    for i, item in enumerate(raw):
        if not isinstance(item, dict):
            raise ValueError(f"{path}: event #{i} is not an object")
        kind = item.get("kind") or item.get("type")
        if not kind:
            raise ValueError(f"{path}: event #{i} has no kind")
        t = float(item.get("t", item.get("time", 0.0)))
        events.append(
            Event(
                t=t,
                kind=kind,
                stream_id=item.get("stream_id") or item.get("stream"),
                target=item.get("target"),
                size=int(item.get("size", 0)),
                flow_type=item.get("flow_type", "tcp"),
                meta=item.get("meta", item.get("weight")),
            )
        )
    events.sort(key=lambda e: e.t)
    return events


def run_traffic(
    events: Sequence[Event],
    *,
    policy: str = "conn-count",
    scenario_name: str = "replay",
    readiness: Optional[ReadinessConfig] = None,
    stream_ttl_ms: float = 60_000.0,
    udp_ttl_ms: Optional[float] = None,
    refresh_ms: float = 0.0,
) -> BalanceReport:
    sim = Simulator(
        policy=policy,
        readiness=readiness,
        stream_ttl_ms=stream_ttl_ms,
        udp_ttl_ms=udp_ttl_ms,
        refresh_ms=refresh_ms,
        scenario_name=scenario_name,
    )
    return sim.run(events)


def compare_economies(
    events: Sequence[Event],
    *,
    scenario_name: str = "replay",
    readiness: Optional[ReadinessConfig] = None,
    stream_ttl_ms: float = 60_000.0,
    udp_ttl_ms: Optional[float] = None,
    refresh_ms: float = 0.0,
) -> ComparisonReport:
    """Replay the *same* event list under both policies and diff them.

    The event list is fed to two independent clusters; because every
    identifier and timestamp is identical, the per-stream differences are
    attributable to the load policy, not to the traffic.
    """
    left = run_traffic(
        events, policy="conn-count", scenario_name=scenario_name,
        readiness=readiness, stream_ttl_ms=stream_ttl_ms,
        udp_ttl_ms=udp_ttl_ms, refresh_ms=refresh_ms,
    )
    right = run_traffic(
        events, policy="active-time", scenario_name=scenario_name,
        readiness=readiness, stream_ttl_ms=stream_ttl_ms,
        udp_ttl_ms=udp_ttl_ms, refresh_ms=refresh_ms,
    )
    diffs: List[dict] = []
    for sid in sorted(set(left.streams) | set(right.streams)):
        a = left.streams.get(sid)
        b = right.streams.get(sid)
        changes = {}
        for attr in ("backend", "opened_t", "closed_t", "forwarded_bytes", "refused_bytes"):
            va = getattr(a, attr, None) if a is not None else None
            vb = getattr(b, attr, None) if b is not None else None
            if va != vb:
                changes[attr] = {"left": va, "right": vb}
        if changes:
            diffs.append({"stream_id": sid, "differences": changes})
    return ComparisonReport(
        scenario=scenario_name, left=left, right=right, stream_diffs=diffs
    )


def flow_duration(events: Sequence[Event]) -> float:
    if not events:
        return 0.0
    return max(e.t for e in events) - min(e.t for e in events)


# heapq indirection keeps the priority tuple small and obvious.
def heapq_push(queue, item):
    import heapq
    heapq.heappush(queue, item)


def heapq_pop(queue):
    import heapq
    heapq.heappop(queue)

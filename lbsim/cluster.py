"""Cluster state: backends, streams, lifecycle, balancing and reclamation.

Everything here is deterministic.  The cluster has no clock of its own -- every
public method takes ``now`` and events are delivered strictly in order by the
simulator.

Invariants maintained here
==========================

* **Draining never loses an already-routed stream.**  A draining backend
  accepts no *new* flows, but every stream already mapped to it keeps flowing
  in both directions (``c2b`` and ``b2c``) until the client and backend
  directions have both closed (or the flow is individually reclaimed).  Nothing
  is torn down at drain start.
* **Client half-close means "no more input", not "dead".**  After
  ``HALF_CLOSE`` the ``c2b`` direction is closed, but ``b2c`` traffic is still
  forwarded until the backend closes or the client closes for real.
* **UDP flows without a close event are still reclaimed.**  They carry a
  sweep deadline computed from their last activity; when it expires the flow is
  released.
* **Stale reclamation cannot touch a respawned stream.**  Every stream carries
  a :class:`Token` sealing its backend *generation* and an incarnation nonce.
  Reclamation validates the token under a per-backend lock before doing
  anything.  Stream ids are never reused at the cluster level, and even if an
  id were resolved to some other stream, the token mismatch means the stale
  notice performs no release, no load-policy notification and no rebalance.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple, TYPE_CHECKING

from .economy import Economy, ReadinessConfig

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .recorder import Recorder

# Backend states --------------------------------------------------------------
STAGED = "staged"
ACTIVE = "active"
DRAINING = "draining"
RETIRED = "retired"

# Flow kinds ------------------------------------------------------------------
TCP = "tcp"
UDP = "udp"

# Stream sides ----------------------------------------------------------------
CLIENT = "client"
BACKEND = "backend"

# Data directions -------------------------------------------------------------
C2B = "c2b"
B2C = "b2c"

#: How long an idle stream may stay open before it is swept as abandoned.
DEFAULT_STREAM_TTL_MS = 60_000.0
#: Extra slack before an expired stream is reclaimed.
DEFAULT_GRACE_MS = 1_000.0


class BalanceError(RuntimeError):
    """Raised when traffic arrives that cannot be routed safely."""


def _is_disabled(cfg: ReadinessConfig) -> bool:
    return (
        cfg.min_age_ms == 0
        and cfg.min_connect_samples == 0
        and cfg.min_transport_samples == 0
        and cfg.probe_base_streams > 1024
        and cfg.max_probe_streams is None
        and cfg.staged_traffic_share >= 1.0
    )


@dataclass(frozen=True)
class Token:
    """Opaque identity of one incarnation of a stream on a backend.

    ``generation`` is the backend generation that admitted the stream and
    ``nonce`` a per-cluster monotonic incarnation number.  Re-deriving the same
    tuple after a backend re-admission is impossible, so a notice sealed before
    the re-admission can never validate against the new incarnation.
    """

    stream_id: str
    generation: int
    nonce: int

    def __str__(self) -> str:
        return f"{self.stream_id}@{self.generation}#{self.nonce}"


@dataclass
class Stream:
    """One routed flow (TCP connection or UDP flow)."""

    id: str
    kind: str                    # TCP | UDP
    backend: str
    generation: int
    token: Token
    open_t: float
    acked: bool = False
    #: client direction still accepting ``c2b`` data
    client_open: bool = True
    #: backend direction still accepting ``b2c`` data
    backend_open: bool = True
    last_activity: float = 0.0
    ttl_at: Optional[float] = None
    closed_t: Optional[float] = None
    half_closed_t: Optional[float] = None
    #: a reclamation notice for this incarnation is outstanding
    reclaim_pending: bool = False

    # ---- convenience views -------------------------------------------------
    @property
    def is_tcp(self) -> bool:
        return self.kind == TCP

    @property
    def is_udp(self) -> bool:
        return self.kind == UDP

    @property
    def closed(self) -> bool:
        return self.closed_t is not None

    @property
    def client_direction_open(self) -> bool:
        """Is data still flowing from the client into the backend?"""
        return self.client_open

    @property
    def backend_direction_open(self) -> bool:
        """Is data still flowing from the backend back to the client?"""
        return self.backend_open

    @property
    def live(self) -> bool:
        return not self.closed and (self.client_open or self.backend_open)

    def accepts_direction(self, direction: str) -> bool:
        if direction == C2B:
            return self.client_open
        if direction == B2C:
            return self.backend_open
        return False

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": self.kind,
            "backend": self.backend,
            "generation": self.generation,
            "token": str(self.token),
            "open_t": round(self.open_t, 3),
            "acked": self.acked,
            "client_open": self.client_open,
            "backend_open": self.backend_open,
            "closed_t": self.closed_t,
            "half_closed_t": self.half_closed_t,
            "last_activity": round(self.last_activity, 3),
            "ttl_at": self.ttl_at,
            "reclaim_pending": self.reclaim_pending,
        }


@dataclass
class Backend:
    """A backend that can own streams."""

    name: str
    weight: float = 1.0
    generation: int = 0
    state: str = STAGED
    registered_t: float = 0.0
    admitted_at: Optional[float] = None
    streams: Dict[str, Stream] = field(default_factory=dict)
    #: every token this backend has *ever* admitted, used for stale-token audit
    seen_tokens: List[str] = field(default_factory=list)
    connect_samples: int = 0
    transport_samples: int = 0
    #: sealed reclamation notices waiting for their fire time
    reclaim_queue: List["PendingReclaim"] = field(default_factory=list)
    drain_started_t: Optional[float] = None
    #: pick-order stamp used to rotate ties deterministically
    last_pick: int = 0

    def __post_init__(self) -> None:
        self.weight = float(self.weight)
        if self.weight <= 0:
            raise ValueError(f"backend {self.name!r}: weight must be positive")

    @property
    def staged(self) -> bool:
        return self.state == STAGED

    @property
    def draining(self) -> bool:
        return self.state == DRAINING

    @property
    def retired(self) -> bool:
        return self.state == RETIRED

    @property
    def samples(self) -> int:
        return self.connect_samples + self.transport_samples

    def stage(self, now: float) -> None:
        """Start (or restart) the staged admission period at ``now``."""
        self.state = STAGED
        self.registered_t = now
        self.admitted_at = None
        self.connect_samples = 0
        self.transport_samples = 0
        self.reclaim_queue.clear()

    def ready(self, now: float, cfg: ReadinessConfig) -> bool:
        """Has this staged backend collected enough real samples?"""
        if not self.staged:
            return self.state == ACTIVE
        return (
            now - self.registered_t >= cfg.min_age_ms
            and self.connect_samples >= cfg.min_connect_samples
            and self.transport_samples >= cfg.min_transport_samples
        )
        """Has this staged backend collected enough real samples?"""
        if not self.staged:
            return self.state == ACTIVE
        return (
            now - self.registered_t >= cfg.min_age_ms
            and self.connect_samples >= cfg.min_connect_samples
            and self.transport_samples >= cfg.min_transport_samples
        )

    def credential_cap(self, cfg: ReadinessConfig) -> int:
        """Concurrent probe streams allowed while staged."""
        cap = cfg.probe_base_streams + self.samples // max(1, cfg.samples_per_probe_slot)
        if cfg.max_probe_streams is not None:
            cap = min(cap, cfg.max_probe_streams)
        return max(1, cap)

    def at_probe_cap(self, cfg: ReadinessConfig) -> bool:
        return self.staged and len(self.streams) >= self.credential_cap(cfg)

    def staged_share(self, cfg: ReadinessConfig) -> float:
        """Fraction of the full weight this staged backend may use."""
        share = cfg.staged_traffic_share + self.samples * cfg.staged_share_per_sample
        return max(0.0, min(1.0, share))

    def effective_weight(self, cfg: ReadinessConfig) -> float:
        """Share of total *new* traffic this backend may take right now.

        Returns ``0.0`` when a staged backend has filled its probe-concurrency
        budget: it must keep serving those probes (which is how it collects the
        samples that will unlock graduation) but may not take another arrival.
        """
        if self.staged:
            if self.at_probe_cap(cfg):
                return 0.0
            return self.weight * self.staged_share(cfg)
        return self.weight

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "weight": self.weight,
            "generation": self.generation,
            "state": self.state,
            "registered_t": round(self.registered_t, 3),
            "admitted_at": self.admitted_at,
            "open_streams": len(self.streams),
            "connect_samples": self.connect_samples,
            "transport_samples": self.transport_samples,
            "reclaim_pending": len(self.reclaim_queue),
            "stream_ids": sorted(self.streams),
        }


@dataclass
class PendingReclaim:
    """A reclamation notice sealed at scheduling time.

    ``token`` captures the incarnation that was scheduled at the time.  It is
    validated again when the notice is delivered, so a backend that drained,
    retired and was re-admitted -- or that reused the stream id -- cannot be
    mutated by a notice sealed against the previous incarnation.
    """

    backend: str
    stream_id: str
    token: Token
    schedule_id: str
    fire_at: float
    scheduled_t: float = 0.0
    reason: str = "ttl"
    applied: bool = False
    emitted: bool = False
    rejected_reason: Optional[str] = None

    def as_dict(self) -> dict:
        return {
            "backend": self.backend,
            "stream_id": self.stream_id,
            "token": str(self.token),
            "schedule_id": self.schedule_id,
            "fire_at": round(self.fire_at, 3),
            "reason": self.reason,
            "applied": self.applied,
            "emitted": self.emitted,
            "rejected_reason": self.rejected_reason,
        }


@dataclass
class ReclaimResult:
    applied: bool
    rejected_reason: Optional[str] = None
    reschedule_at: Optional[float] = None
    stream: Optional[Stream] = None


class _ReclaimGuard:
    """A tiny per-backend critical section.

    The real hazard is a reclamation callback running after the backend was
    re-admitted and has already routed a stream with the *same id*.  Taking
    this lock while validating the token closes that window, so the stale
    notice can never release the new stream.  Re-entering it raises instead of
    deadlocking, which makes accidental nested transitions loud in tests.
    """

    def __init__(self) -> None:
        self._held = False
        self.depth = 0

    @contextlib.contextmanager
    def acquire(self, name: str):
        if self._held:
            raise RuntimeError(
                f"backend {name!r}: reclamation lock re-entered inside a "
                "reclamation callback; state transitions must not run there"
            )
        self._held = True
        self.depth += 1
        try:
            yield self
        finally:
            self._held = False
            self.depth -= 1

    def release(self, name: str) -> None:
        if not self._held:
            raise RuntimeError(f"backend {name!r}: released lock that was not held")
        self._held = False

    @property
    def held(self) -> bool:
        return self._held


class Cluster:
    """Balancer state: backends, streams, selection and release."""

    def __init__(
        self,
        economy: Optional[Economy] = None,
        recorder: Optional["Recorder"] = None,
        readiness: Optional[ReadinessConfig] = None,
        stream_ttl_ms: float = DEFAULT_STREAM_TTL_MS,
        grace_ms: float = DEFAULT_GRACE_MS,
        udp_ttl_ms: Optional[float] = None,
        max_attempts_per_open: int = 64,
    ) -> None:
        self.backends: Dict[str, Backend] = {}
        self.streams: Dict[str, Stream] = {}
        self.economy = economy
        self.recorder = recorder
        self.readiness = readiness or ReadinessConfig()
        self.stream_ttl_ms = float(stream_ttl_ms)
        self.grace_ms = float(grace_ms)
        self.udp_ttl_ms = (
            float(udp_ttl_ms) if udp_ttl_ms is not None else self.stream_ttl_ms
        )
        self.max_attempts_per_open = int(max_attempts_per_open)
        self._guard = _ReclaimGuard()
        self.now: float = 0.0
        self._next_incarnation = 0
        self._next_schedule = 0
        self._next_pick = 0

    # ==================================================================
    # helpers
    # ==================================================================
    def _record(self, **fields) -> None:
        if self.recorder is not None:
            self.recorder.add(**fields)

    def _emit_economy(self, kind: str, t: float, stream, backend) -> None:
        if self.economy is not None:
            self.economy.on_event(self, _EconomyEvent(t, kind), stream=stream,
                                  backend=backend)

    def _require(self, name: str) -> Backend:
        bk = self.backends.get(name)
        if bk is None:
            raise BalanceError(f"unknown backend {name!r}")
        return bk

    def _live_backend(self, name: str) -> Backend:
        bk = self._require(name)
        if bk.state == RETIRED:
            raise BalanceError(f"backend {name!r} is retired")
        return bk

    # ==================================================================
    # backend lifecycle
    # ==================================================================
    def register_backend(
        self,
        name: str,
        weight: float = 1.0,
        now: float = 0.0,
        staged: bool = True,
    ) -> Backend:
        """Register a backend, or re-admit a retired one.

        Re-admission bumps ``generation`` and starts a fresh staged period: the
        new incarnation must collect its own establishment and transport samples
        before it may take more than probe traffic.  Streams/tokens from the
        previous incarnation stay in the audit trail but can never validate.
        """
        existing = self.backends.get(name)
        if existing is not None and existing.state != RETIRED:
            raise BalanceError(
                f"backend {name!r} is already {existing.state}; retire it before re-admitting"
            )
        if existing is None:
            bk = Backend(name=name, weight=weight, generation=0, state=STAGED)
            bk.last_pick = self._next_pick
            self._next_pick += 1
            self.backends[name] = bk
        else:
            bk = existing
            bk.generation += 1
            bk.weight = float(weight)
        if _is_disabled(self.readiness) or not staged:
            bk.state = ACTIVE
            bk.admitted_at = now
            bk.connect_samples = 0
            bk.transport_samples = 0
            bk.reclaim_queue.clear()
        else:
            bk.stage(now)
        self._record(
            kind="backend_registered",
            t=now,
            backend=name,
            generation=bk.generation,
            state=bk.state,
            weight=bk.weight,
        )
        return bk

    def start_drain(self, name: str, now: float) -> None:
        """Stop sending new flows to a backend without touching live streams."""
        bk = self._live_backend(name)
        if bk.state == DRAINING:
            return
        if bk.state == STAGED:
            raise BalanceError(
                f"cannot drain staged backend {name!r}; it has not taken traffic yet"
            )
        bk.state = DRAINING
        bk.drain_started_t = now
        bk.reclaim_queue.clear()
        self._record(kind="backend_drained", t=now, backend=name,
                     open_streams=len(bk.streams))
        if not bk.streams:
            self._record(kind="drain_complete", t=now, backend=name)

    def retire_backend(self, name: str, now: float) -> None:
        """Force-remove a backend; whatever it still owns is hard-closed."""
        bk = self._require(name)
        if bk.state == RETIRED:
            return
        bk.state = RETIRED
        for stream in list(bk.streams.values()):
            self._hard_close(stream, now, why="backend_retired")
        bk.streams.clear()
        bk.reclaim_queue.clear()
        if self.economy is not None:
            self.economy.forget_backend(bk)
        self._record(kind="backend_retired", t=now, backend=name)

    def tick(self, now: float) -> None:
        """Advance periodic backend work: graduate eligible staged backends."""
        for bk in self.backends.values():
            if bk.state == STAGED and bk.ready(now, self.readiness):
                self._graduate(bk, now)

    def _graduate(self, bk: Backend, now: float) -> None:
        bk.state = ACTIVE
        bk.admitted_at = now
        self._record(kind="backend_graduated", t=now, backend=bk.name,
                     generation=bk.generation, samples=bk.samples)

    def drain_complete(self, name: str) -> bool:
        bk = self.backends.get(name)
        return bk is not None and bk.state in (DRAINING, RETIRED) and not bk.streams

    # ==================================================================
    # selection
    # ==================================================================
    def _eligible(self, now: float) -> Dict[str, float]:
        """Backends currently allowed to take *new* traffic, with weights.

        ``DRAINING`` and ``RETIRED`` backends are excluded (no new work).
        Staged backends are always eligible but carry a reduced share; a
        staged backend at its probe-concurrency cap reports weight ``0.0``, so
        it keeps its existing probes but takes no further arrivals until one
        closes.  That spreads probes across the incumbent pool instead of
        letting a zero-load newcomer monopolise every open.
        """
        eligible: Dict[str, float] = {}
        for bk in self.backends.values():
            if bk.state in (DRAINING, RETIRED):
                continue
            if bk.staged and bk.ready(now, self.readiness):
                self._graduate(bk, now)
            if bk.staged:
                eligible[bk.name] = bk.effective_weight(self.readiness)
            else:
                eligible[bk.name] = bk.weight
        return eligible

    def _load_of(self, bk: Backend, now: float) -> float:
        if self.economy is None:
            return float(len(bk.streams))
        return self.economy.load(bk, now)

    def choose(self, now: float) -> str:
        """Pick a backend for a new flow.

        Backends are compared on ``load / weight`` -- the load each backend
        carries per unit of entitled share.  Ties rotate deterministically.

        A staged backend at its probe-concurrency cap has weight ``0.0`` and
        is skipped, so its probes keep serving but it takes no further
        arrivals until one closes.  If *every* backend is capped there is no
        way to collect more samples without overrunning the gates; a staged
        backend never reaches that state without graduating (``_eligible``
        graduates the moment its thresholds are met), so refuse rather than
        blow the probe budget.
        """
        candidates = self._eligible(now)
        uncapped = {n: w for n, w in candidates.items() if w > 0.0}
        if uncapped:
            candidates = uncapped
        elif candidates:
            raise BalanceError(
                "every backend is staged with a full probe budget; "
                "refusing to take traffic past the sample gates"
            )
        else:
            raise BalanceError(
                "no backend can take new traffic: every backend is draining, "
                "retired, or none are registered"
            )

        best: Optional[Tuple[float, int, str]] = None
        for name, weight in candidates.items():
            bk = self.backends[name]
            score = self._load_of(bk, now) / max(weight, 1e-9)
            key = (round(score, 9), bk.last_pick, name)
            if best is None or key < best:
                best = key
        assert best is not None
        chosen = best[2]
        bk = self.backends[chosen]
        bk.last_pick = self._next_pick
        self._next_pick += 1
        return chosen

    def select_backend(
        self,
        now: float,
        *,
        stream_id: Optional[str] = None,
        forced: Optional[str] = None,
        flow_type: str = TCP,
    ) -> str:
        """Pick a backend for a new flow using the least-load policy.

        Load is normalised to connection-equivalents and divided by the
        backend's effective weight, so ``load2 / weight = 1.0`` on a weight-2
        backend ranks level with ``load1 / weight = 0.5`` on a weight-1
        backend.
        """
        if forced is not None:
            bk = self._live_backend(forced)
            if bk.state == DRAINING:
                raise BalanceError(f"backend {forced!r} is draining and takes no new flows")
            return forced

        chosen = self.choose(now)
        if self.backends[chosen].staged:
            self._record(kind="probe_assigned", t=now, backend=chosen,
                         stream_id=stream_id, samples=self.backends[chosen].samples)
        return chosen

    # ==================================================================
    # stream admission and traffic
    # ==================================================================
    def open_stream(
        self,
        stream_id: str,
        now: float,
        *,
        flow_type: str = TCP,
        backend: Optional[str] = None,
        ttl_ms: Optional[float] = None,
    ) -> Stream:
        """Route a new flow to a backend."""
        prior = self.streams.get(stream_id)
        if prior is not None and not prior.closed:
            raise BalanceError(f"stream {stream_id!r} is already open")
        bk_name = self.select_backend(
            now, stream_id=stream_id, forced=backend, flow_type=flow_type
        )
        bk = self.backends[bk_name]
        self._next_incarnation += 1
        token = Token(stream_id, bk.generation, self._next_incarnation)
        # Negotiating a probe is an establishment sample for a staged backend:
        # the backend demonstrably accepted a connection on this incarnation.
        if bk.staged:
            bk.connect_samples += 1
            self._record(kind="sample", t=now, backend=bk.name, stream_id=stream_id,
                         sample="connect", value=bk.connect_samples)
            # A fresh sample may be the one that made the backend ready; the
            # graduation is honoured right away so it is not held back until
            # the next tick.
            if bk.ready(now, self.readiness):
                self._graduate(bk, now)
        default_ttl = self.udp_ttl_ms if flow_type == UDP else self.stream_ttl_ms
        stream = Stream(
            id=stream_id,
            kind=flow_type,
            backend=bk_name,
            generation=bk.generation,
            token=token,
            open_t=now,
            last_activity=now,
            ttl_at=now + (ttl_ms if ttl_ms is not None else default_ttl),
        )
        self.streams[stream_id] = stream
        bk.streams[stream_id] = stream
        bk.seen_tokens.append(str(token))
        self._record(kind="stream_open", t=now, stream_id=stream_id, backend=bk_name,
                     flow_type=flow_type, generation=bk.generation, token=str(token))
        self._emit_economy("admitted", now, stream, bk)
        return stream

    def _bound(self, stream_id: str) -> Stream:
        """Resolve a stream id and verify it still belongs to a live backend."""
        stream = self.streams.get(stream_id)
        if stream is None:
            raise BalanceError(f"unknown stream {stream_id!r}")
        if stream.closed:
            raise BalanceError(f"stream {stream_id!r} is already closed")
        bk = self.backends.get(stream.backend)
        if bk is None or bk.state == RETIRED:
            raise BalanceError(
                f"stream {stream_id!r} was routed to a backend that no longer exists"
            )
        if bk.streams.get(stream_id) is not stream:
            raise BalanceError(f"stream {stream_id!r} is not owned by {bk.name!r}")
        return stream

    def _touch(self, stream: Stream, now: float) -> None:
        stream.last_activity = now
        base = self.udp_ttl_ms if stream.is_udp else self.stream_ttl_ms
        stream.ttl_at = now + base

    def ack(self, stream_id: str, now: float) -> Stream:
        """Handshake confirmation from the backend."""
        stream = self._bound(stream_id)
        bk = self.backends[stream.backend]
        if not stream.acked:
            stream.acked = True
            if bk.staged:
                # A confirmed handshake counts once; the open-time probe
                # sample above already recorded the attempt.
                self._record(kind="sample_ack", t=now, backend=bk.name,
                             stream_id=stream.id, value=bk.connect_samples)
        self._touch(stream, now)
        self._emit_economy("activity", now, stream, bk)
        return stream

    def data(self, stream_id: str, direction: str, size: int, now: float) -> Stream:
        """Forward payload after verifying the direction is still live."""
        stream = self._bound(stream_id)
        if direction not in (C2B, B2C):
            raise BalanceError(f"unknown data direction {direction!r}")
        if not stream.accepts_direction(direction):
            side = CLIENT if direction == C2B else BACKEND
            raise BalanceError(
                f"stream {stream_id!r}: {side} direction is closed; "
                f"refusing to forward {direction} data"
            )
        bk = self.backends[stream.backend]
        if size > 0 and bk.staged:
            bk.transport_samples += 1
            self._record(kind="sample", t=now, backend=bk.name, stream_id=stream.id,
                         sample="transport", value=bk.transport_samples)
            if bk.ready(now, self.readiness):
                self._graduate(bk, now)
        self._touch(stream, now)
        self._record(kind="bytes", t=now, stream_id=stream_id, backend=bk.name,
                     direction=direction, size=size)
        self._emit_economy("data", now, stream, bk)
        return stream

    def half_close_client(self, stream_id: str, now: float) -> Stream:
        """Client shuts down its sending direction (TCP FIN)."""
        stream = self._bound(stream_id)
        if stream.is_udp:
            raise BalanceError(f"stream {stream_id!r}: UDP flows have no half-close")
        stream.client_open = False
        if stream.half_closed_t is None:
            stream.half_closed_t = now
        self._touch(stream, now)
        self._record(kind="half_close", t=now, stream_id=stream_id,
                     backend=stream.backend, side=CLIENT, direction=C2B)
        self._maybe_finalize(stream, now, why="client_half_close")
        return stream

    def half_close_backend(self, stream_id: str, now: float) -> Stream:
        """Backend shuts down its sending direction (FIN from the other side)."""
        stream = self._bound(stream_id)
        if stream.is_udp:
            raise BalanceError(f"stream {stream_id!r}: UDP flows have no half-close")
        stream.backend_open = False
        self._touch(stream, now)
        self._record(kind="half_close", t=now, stream_id=stream_id,
                     backend=stream.backend, side=BACKEND, direction=B2C)
        self._maybe_finalize(stream, now, why="backend_half_close")
        return stream

    def close_client(self, stream_id: str, now: float) -> Stream:
        """The client closes the whole stream."""
        stream = self._bound(stream_id)
        stream.client_open = False
        if stream.is_udp:
            # UDP has no ordered teardown; the flow stays addressable for
            # backend replies until it is explicitly closed or swept.
            stream.backend_open = True
            self._touch(stream, now)
            self._record(kind="close", t=now, stream_id=stream_id,
                         backend=stream.backend, side=CLIENT)
            return stream
        # A full client close ends the client's read side as well; data still in
        # flight from the backend is discarded by the client, so forwarding
        # stops here.
        stream.backend_open = False
        self._touch(stream, now)
        self._record(kind="close", t=now, stream_id=stream_id,
                     backend=stream.backend, side=CLIENT)
        self._maybe_finalize(stream, now, why="client_close")
        return stream

    def close_backend(self, stream_id: str, now: float) -> Stream:
        """The backend closes its side of the flow."""
        stream = self._bound(stream_id)
        stream.backend_open = False
        stream.client_open = False
        self._touch(stream, now)
        self._record(kind="close", t=now, stream_id=stream_id,
                     backend=stream.backend, side=BACKEND)
        self._maybe_finalize(stream, now, why="backend_close")
        return stream

    def close_stream(self, stream_id: str, now: float, *, why: str = "explicit") -> Stream:
        """Explicitly close both directions (used for UDP FLOW_CLOSE)."""
        stream = self._bound(stream_id)
        stream.client_open = False
        stream.backend_open = False
        self._touch(stream, now)
        self._close_stream(stream, now, why=why)
        return stream

    def _maybe_finalize(self, stream: Stream, now: float, why: str) -> None:
        if stream.closed:
            return
        if not stream.client_open and not stream.backend_open:
            self._close_stream(stream, now, why=why)

    def _close_stream(self, stream: Stream, now: float, *, why: str) -> None:
        if stream.closed:
            return
        stream.closed_t = now
        stream.client_open = False
        stream.backend_open = False
        bk = self.backends.get(stream.backend)
        if bk is not None:
            if bk.streams.get(stream.id) is stream:
                bk.streams.pop(stream.id, None)
            self._record(kind="stream_close", t=now, stream_id=stream.id,
                         backend=bk.name, reason=why)
            self._emit_economy("closed", now, stream, bk)
            if bk.state == DRAINING and not bk.streams:
                self._record(kind="drain_complete", t=now, backend=bk.name)
        else:
            self._record(kind="stream_close", t=now, stream_id=stream.id,
                         backend=stream.backend, reason=why)

    def _hard_close(self, stream: Stream, now: float, *, why: str) -> None:
        if not stream.closed:
            self._close_stream(stream, now, why=why)
            self._record(kind="stream_dropped", t=now, stream_id=stream.id,
                         backend=stream.backend, reason=why)

    # ==================================================================
    # reclamation (stale-safe)
    # ==================================================================
    def seal_reclaim(
        self,
        backend: str,
        stream_id: str,
        token: Token,
        now: float,
        *,
        fire_at: Optional[float] = None,
        reason: str = "ttl",
        schedule_id: Optional[str] = None,
    ) -> PendingReclaim:
        """Seal a reclamation notice without validating the incarnation.

        This is what a TTL sweep does *before* the (possibly delayed) callback
        runs.  Tests can use it directly to forge a notice against an old
        token.  Delivery is what validates.
        """
        if schedule_id is None:
            self._next_schedule += 1
            schedule_id = f"rc-{self._next_schedule}"
        if fire_at is None:
            stream = self.streams.get(stream_id)
            base = self.udp_ttl_ms if (stream is not None and stream.is_udp) else self.stream_ttl_ms
            fire_at = (stream.ttl_at if stream is not None and stream.ttl_at is not None
                       else now + base)
        notice = PendingReclaim(
            backend=backend,
            stream_id=stream_id,
            token=token,
            schedule_id=schedule_id,
            fire_at=fire_at,
            scheduled_t=now,
            reason=reason,
        )
        bk = self.backends.get(backend)
        if bk is not None and bk.state != RETIRED:
            bk.reclaim_queue.append(notice)
            stream = self.streams.get(stream_id)
            if stream is not None and stream.token == token:
                stream.reclaim_pending = True
        self._record(kind="reclaim_scheduled", t=now, backend=backend,
                     stream_id=stream_id, token=str(token), fire_at=fire_at,
                     reason=reason, schedule_id=schedule_id)
        return notice

    def deliver_reclaim(self, notice: PendingReclaim, now: float) -> ReclaimResult:
        """Deliver one sealed notice, validating the token under the lock."""
        notice.emitted = True
        bk = self.backends.get(notice.backend)
        if bk is None or bk.state == RETIRED:
            return self._reject(notice, now, "backend_retired")

        with self._guard.acquire(bk.name):
            result = self._apply_reclaim_locked(bk, notice, now)
        if result.applied:
            notice.applied = True
            stream = result.stream
            if stream is not None and stream.closed_t is not None:
                stream.reclaim_pending = False
            if notice in bk.reclaim_queue:
                bk.reclaim_queue.remove(notice)
        return result

    def _reject(self, notice: PendingReclaim, now: float, reason: str) -> ReclaimResult:
        notice.rejected_reason = reason
        self._record(kind="reclaim_rejected", t=now, backend=notice.backend,
                     stream_id=notice.stream_id, token=str(notice.token),
                     reason=reason, schedule_id=notice.schedule_id)
        return ReclaimResult(applied=False, rejected_reason=reason)

    def _apply_reclaim_locked(
        self, bk: Backend, notice: PendingReclaim, now: float
    ) -> ReclaimResult:
        stream = bk.streams.get(notice.stream_id)
        # An incarnation mismatch is a no-op: no release, no rebalance and no
        # economy notification for whatever stream currently holds this id.
        if stream is None:
            current = self.streams.get(notice.stream_id)
            if current is not None and current.token == notice.token:
                # The flow was already torn down (normal close or earlier
                # sweep) before this notice ran.  Nothing to do, and this is
                # not a staleness event.
                notice.applied = True
                return ReclaimResult(applied=True, stream=current)
            return self._reject(notice, now, "stale_token")
        if stream.token != notice.token:
            return self._reject(notice, now, "stale_token")

        if stream.closed or (not stream.client_open and not stream.backend_open):
            notice.applied = True
            return ReclaimResult(applied=True, stream=stream)

        if notice.reason == "ttl" and now < (stream.ttl_at or 0.0) - 1e-9:
            # The stream kept talking after the notice was sealed; re-arm at
            # its current deadline instead of closing live traffic.
            notice.emitted = True
            notice.rejected_reason = "early"
            self._record(kind="reclaim_early", t=now, backend=bk.name,
                         stream_id=notice.stream_id, fire_at=stream.ttl_at,
                         schedule_id=notice.schedule_id)
            stream.reclaim_pending = False
            return ReclaimResult(applied=False, rejected_reason="early",
                                 reschedule_at=stream.ttl_at, stream=stream)

        notice.applied = True
        stream.reclaim_pending = False
        self._record(kind="reclaim_fired", t=now, backend=bk.name,
                     stream_id=notice.stream_id, reason=notice.reason,
                     schedule_id=notice.schedule_id)
        self._close_stream(stream, now, why=f"reclaim:{notice.reason}")
        return ReclaimResult(applied=True, stream=stream)


class _EconomyEvent:
    """Minimal event object handed to load policies."""

    __slots__ = ("t", "kind", "stream_id", "target", "size")

    def __init__(self, t: float, kind: str) -> None:
        self.t = t
        self.kind = kind
        self.stream_id = None
        self.target = None
        self.size = 0

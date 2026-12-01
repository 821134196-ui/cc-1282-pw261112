"""Load estimation policies ("economies") and readiness gates.

Two policies estimate how busy a backend is:

``conn-count``
    Instantaneous number of open streams routed to the backend.  Every open
    stream weighs exactly one, no matter how long it has been alive.  A
    long-lived but idle connection keeps looking expensive.

``active-time``
    Time-integrated activity.  Each open stream contributes the time it spent
    actually exchanging data (or being established), with idle gaps capped at
    ``ReadinessConfig.idle_activity_gap_ms``.  A connection that has been open
    for an hour but silent for most of it barely registers.

Both policies report a *normalised* load in connection-equivalents so the
selector can rank backends with different weights.  For ``active-time`` this
means ``active_ms / unit_ms`` where ``unit_ms`` (default 1s) is one
connection-equivalent of activity.

Snapshots are cached for ``refresh_ms`` to model a balancer that observes load
at an interval instead of on every packet; set ``refresh_ms=0`` for exact,
event-by-event estimation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Tuple, TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .cluster import Backend, Cluster, Stream


#: Policy aliases accepted on the command line / by :func:`make_economy`.
SAMPLERS = ("conn-count", "active-time")


@dataclass(frozen=True)
class ReadinessConfig:
    """Gates applied while a newly registered backend is *staged*.

    A staged backend only receives a small probe share of traffic until it has
    produced both establishment samples (confirmed handshakes) and transport
    samples (payload events).  Only then does it become ``ACTIVE`` and take
    traffic with its full weight.
    """

    #: Minimum age before graduation, even when enough samples exist.
    min_age_ms: float = 500.0
    #: Confirmed establishment samples required before graduation.
    min_connect_samples: int = 3
    #: Payload/transport samples required before graduation.
    min_transport_samples: int = 3
    #: Concurrent probe streams granted at admission.
    probe_base_streams: int = 2
    #: Each N collected samples unlocks one more concurrent probe stream.
    samples_per_probe_slot: int = 2
    #: Upper bound on concurrent probe streams while staged.
    max_probe_streams: Optional[int] = 16
    #: Fraction of a backend's weight a staged backend starts with.
    staged_traffic_share: float = 0.25
    #: Fraction of weight gained per collected sample while staged.
    staged_share_per_sample: float = 0.05
    #: Idle gap beyond which the active-time policy stops accumulating time.
    idle_activity_gap_ms: float = 1_000.0

    @classmethod
    def disabled(cls) -> "ReadinessConfig":
        """Graduate immediately: no staging, no probes."""
        return cls(min_age_ms=0.0, min_connect_samples=0, min_transport_samples=0,
                   probe_base_streams=1 << 20, max_probe_streams=None,
                   staged_traffic_share=1.0)


@dataclass(frozen=True)
class LoadSnapshot:
    policy: str
    backend: str
    generation: int
    t: float
    load: float            # normalised, connection-equivalents
    raw: float             # policy native units (streams or milliseconds)
    open_streams: int
    active_ms: float
    staged: bool = False

    def as_dict(self) -> dict:
        return {
            "policy": self.policy,
            "backend": self.backend,
            "generation": self.generation,
            "t": round(self.t, 3),
            "load": round(self.load, 4),
            "raw": round(self.raw, 2),
            "open_streams": self.open_streams,
            "active_ms": round(self.active_ms, 2),
            "staged": self.staged,
        }


#: Historical name kept for readability in older scripts.
LoadSample = LoadSnapshot


class Economy:
    """Base class for load estimators."""

    name = "base"

    def __init__(self, refresh_ms: float = 50.0) -> None:
        self.refresh_ms = float(refresh_ms)
        self._cache: Dict[str, LoadSnapshot] = {}

    # -- lifecycle hooks ----------------------------------------------------
    def reset(self) -> None:
        self._cache.clear()

    def on_event(self, cluster: "Cluster", event, stream=None, backend=None) -> None:
        """Observe a cluster event.  ``event`` may be a synthetic event."""

    def forget_backend(self, backend: "Backend") -> None:
        self._cache.pop(backend.name, None)

    # -- measurement --------------------------------------------------------
    def _measure(self, backend: "Backend", now: float) -> Tuple[float, int, float]:
        raise NotImplementedError

    def snapshot(self, backend: "Backend", now: float) -> LoadSnapshot:
        raw, open_streams, active_ms = self._measure(backend, now)
        load = self.raw_to_load(raw)
        return LoadSnapshot(
            policy=self.name,
            backend=backend.name,
            generation=backend.generation,
            t=now,
            load=load,
            raw=raw,
            open_streams=open_streams,
            active_ms=active_ms,
            staged=backend.state == "staged",
        )

    def raw_to_load(self, raw: float) -> float:
        return raw

    def load(self, backend: "Backend", now: float) -> float:
        """Cached normalised load, refreshed at most every ``refresh_ms``."""
        cached = self._cache.get(backend.name)
        if (
            cached is not None
            and cached.generation == backend.generation
            and now - cached.t < self.refresh_ms
        ):
            return cached.load
        snap = self.snapshot(backend, now)
        self._cache[backend.name] = snap
        return snap.load

    def fresh_snapshot(self, backend: "Backend", now: float) -> LoadSnapshot:
        snap = self.snapshot(backend, now)
        self._cache[backend.name] = snap
        return snap


class ConnectionCountEconomy(Economy):
    """Least-connections style estimate."""

    name = "conn-count"

    def _measure(self, backend: "Backend", now: float):
        count = len(backend.streams)
        return float(count), count, 0.0


@dataclass
class _Activity:
    started: float
    last_activity: float
    accumulated_ms: float = 0.0


@dataclass
class _History:
    """Decaying memory of the work completed streams performed."""

    value: float = 0.0
    last: Optional[float] = None


class ActiveTimeEconomy(Economy):
    """Least-active-time style estimate.

    Activity is time-integrated per backend:

    * **Open streams** contribute the time they spent actually doing
      something (handshake, payload, shutdown signalling).  Each idle gap is
      capped at ``idle_gap_ms`` and not banked, so a connection that has been
      open for an hour but silent for most of it barely registers.
    * **Completed work** is credited to the backend when a stream closes,
      because otherwise a backend churning through many short flows would
      reset to zero after every close and look idle -- exactly the workload
      that should look busy.
    * **Decay** halves that remembered total every ``history_half_life_ms``
      so a backend that was hammered minutes ago is not penalised forever.

    The result is expressed in connection-equivalents:
    ``activity_ms / unit_ms``.  Raise ``unit_ms`` to make one
    connection-equivalent require more sustained activity.
    """

    name = "active-time"

    def __init__(self, refresh_ms: float = 50.0, idle_gap_ms: float = 1_000.0,
                 unit_ms: float = 1_000.0, history_half_life_ms: float = 30_000.0,
                 history_weight: float = 1.0) -> None:
        super().__init__(refresh_ms=refresh_ms)
        self.idle_gap_ms = float(idle_gap_ms)
        self.unit_ms = float(unit_ms)
        # History decays slowly relative to the replay horizon: churned work
        # should still count for several seconds, not vanish in one window.
        self.history_half_life_ms = float(history_half_life_ms)
        self.history_weight = float(history_weight)
        # (backend name, generation, stream id) -> live activity accounting
        self._active: Dict[Tuple[str, int, str], "_Activity"] = {}
        # (backend name, generation) -> _History
        self._history: Dict[Tuple[str, int], "_History"] = {}

    # -- compatibility aliases ---------------------------------------------
    @property
    def idle_gap(self) -> float:
        return self.idle_gap_ms

    def raw_to_load(self, raw: float) -> float:
        return raw / self.unit_ms if self.unit_ms else raw

    def reset(self) -> None:
        super().reset()
        self._active.clear()
        self._history.clear()

    def _key(self, backend: "Backend", stream) -> Tuple[str, int, str]:
        return (backend.name, backend.generation, stream.id)

    def _history_slot(self, backend: "Backend") -> "_History":
        return self._history.setdefault(
            (backend.name, backend.generation), _History()
        )

    def _decayed_history(self, backend: "Backend", now: float) -> float:
        hist = self._history_slot(backend)
        if hist.last is None:
            hist.last = now
            return 0.0
        if now > hist.last and self.history_half_life_ms > 0:
            hist.value *= 0.5 ** ((now - hist.last) / self.history_half_life_ms)
        hist.last = now
        return hist.value

    def _credit_history(self, backend: "Backend", amount: float, now: float) -> None:
        hist = self._history_slot(backend)
        hist.value = self._decayed_history(backend, now) + amount * self.history_weight
        hist.last = now

    def _accrue(self, act: "_Activity", now: float) -> None:
        gap = now - act.last_activity
        if gap <= 0:
            return
        act.accumulated_ms += min(gap, self.idle_gap_ms)
        # Excess idle time beyond the cap is forgotten, not banked.
        act.last_activity = now

    def on_event(self, cluster: "Cluster", event, stream=None, backend=None) -> None:
        if backend is None or stream is None:
            return
        if event.kind == "admitted":
            self._active[self._key(backend, stream)] = _Activity(
                started=event.t, last_activity=event.t
            )
            return
        key = self._key(backend, stream)
        act = self._active.get(key)
        if act is None:
            if event.kind == "closed":
                return
            act = _Activity(started=stream.open_t, last_activity=event.t)
            self._active[key] = act
        if event.kind == "closed":
            # The trailing idle stretch up to the close is forgotten; only the
            # work that happened before it is credited to history.
            self._credit_history(backend, act.accumulated_ms, event.t)
            del self._active[key]
        elif event.kind in ("data", "activity"):
            self._accrue(act, event.t)

    def forget_backend(self, backend: "Backend") -> None:
        super().forget_backend(backend)
        for key in [k for k in self._active if k[0] == backend.name]:
            del self._active[key]
        for key in [k for k in self._history if k[0] == backend.name]:
            del self._history[key]

    def _measure(self, backend: "Backend", now: float):
        total = self._decayed_history(backend, now)
        open_streams = len(backend.streams)
        for (name, generation, _sid), act in self._active.items():
            if name != backend.name or generation != backend.generation:
                continue
            total += act.accumulated_ms
            idle = now - act.last_activity
            if idle > 0:
                total += min(idle, self.idle_gap_ms)
        return total, open_streams, total


def make_economy(name: str, refresh_ms: float = 50.0, **kwargs) -> Economy:
    """Construct a policy by CLI name."""
    key = name.lower()
    if key in ("conn", "conns", "connection-count", "conn-count", "least-conn"):
        return ConnectionCountEconomy(refresh_ms=refresh_ms)
    if key in ("active", "active-time", "least-time", "least_active", "least-active"):
        gap = kwargs.pop("idle_gap_ms", 1_000.0)
        unit = kwargs.pop("unit_ms", 1_000.0)
        return ActiveTimeEconomy(refresh_ms=refresh_ms, idle_gap_ms=gap, unit_ms=unit)
    raise ValueError(f"unknown load policy {name!r}; expected one of {SAMPLERS}")


def economy_name(policy: Economy) -> str:
    return getattr(policy, "name", "unknown")

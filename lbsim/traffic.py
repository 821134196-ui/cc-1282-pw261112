"""Seeded traffic generation and replay files.

The replay format is deliberately plain JSON so a run can be inspected by hand
and replayed under either load policy.  All generation is seeded, which is what
makes "same traffic under both policies" a meaningful experiment.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence

from .events import (
    ACK,
    CLOSE,
    DATA,
    FLOW_CLOSE,
    FLOW_OPEN,
    HALF_CLOSE,
    OPEN,
    RECLAIM_TTL,
    SAMPLE_INTERVAL,
    TICK,
    Event,
)
from .cluster import BACKEND, B2C, C2B, TCP, UDP


@dataclass
class Scenario:
    name: str = "mixed"
    seed: int = 7
    tcp_flows: int = 30
    udp_flows: int = 10
    duration_ms: float = 2_000.0
    data_events_per_flow: int = 6
    payload_min: int = 64
    payload_max: int = 1_024
    half_close_ratio: float = 0.5
    udp_close_ratio: float = 0.4
    idle_flow_ratio: float = 0.2
    idle_ms: float = 900.0
    silent_udp_ratio: float = 0.4
    #: Proportion of TCP flows that are long-lived and chatty for the whole
    #: replay.  They are what makes the two load policies disagree.
    heavy_flow_ratio: float = 0.2
    heavy_events: int = 40
    #: delay before the first client open, so backends can be registered first
    warmup_ms: float = 100.0
    #: gaps between sample ticks
    sample_interval_ms: float = 250.0
    #: include backend handshake confirmations
    confirm_handshake: bool = True
    #: fraction of flows pinned to a specific backend (tests only)
    pin_backend: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "seed": self.seed,
            "tcp_flows": self.tcp_flows,
            "udp_flows": self.udp_flows,
            "duration_ms": self.duration_ms,
            "data_events_per_flow": self.data_events_per_flow,
            "payload_min": self.payload_min,
            "payload_max": self.payload_max,
            "half_close_ratio": self.half_close_ratio,
            "udp_close_ratio": self.udp_close_ratio,
            "idle_flow_ratio": self.idle_flow_ratio,
            "idle_ms": self.idle_ms,
            "silent_udp": self.silent_udp_ratio,
            "silent_udp_ratio": self.silent_udp_ratio,
            "warmup_ms": self.warmup_ms,
            "sample_interval_ms": self.sample_interval_ms,
            "heavy_flow_ratio": self.heavy_flow_ratio,
            "heavy_events": self.heavy_events,
        }

    def event_count(self, events: Sequence[Event]) -> int:
        return len(events)

def generate_events(scenario: Scenario) -> List[Event]:
    """Produce a deterministic list of events for a scenario."""
    rng = random.Random(scenario.seed)
    events: List[Event] = []
    t = 0.0
    events.append(Event(t=t, kind=TICK))

    t += scenario.sample_interval_ms
    step = scenario.sample_interval_ms
    while t <= scenario.duration_ms:
        events.append(Event(t=t, kind=SAMPLE_INTERVAL))
        t += step

    total = scenario.tcp_flows + scenario.udp_flows
    for n in range(total):
        kind = TCP if n < scenario.tcp_flows else UDP
        sid = f"{'tcp' if kind == TCP else 'udp'}-{n:03d}"
        opened = scenario.warmup_ms + rng.uniform(0, scenario.duration_ms * 0.35)
        if kind == UDP:
            # UDP flows are spread across the whole replay: datagram traffic
            # keeps arriving, and several flows never emit a close at all.
            opened = scenario.warmup_ms + rng.uniform(
                scenario.duration_ms * 0.3, scenario.duration_ms * 0.95
            )
        events.append(Event(t=opened, kind=OPEN if kind == TCP else FLOW_OPEN,
                            stream_id=sid, flow_type=kind,
                            target=scenario.pin_backend if kind == TCP else None))

        if scenario.confirm_handshake:
            events.append(Event(t=opened + rng.uniform(0.5, 2.0), kind=ACK,
                                stream_id=sid, target="open", flow_type=kind))

        idle = rng.random() < scenario.idle_flow_ratio
        heavy = (kind == TCP and not idle
                 and rng.random() < scenario.heavy_flow_ratio)
        if heavy:
            payload_events = scenario.heavy_events
        else:
            payload_events = scenario.data_events_per_flow
        cursor = opened + 3.0
        # TCP flows finish their payload quickly so things like the mix of
        # short and long-lived traffic is composed at the flow level, not by
        # dribbling many small events for minutes.
        gap_min, gap_max = (6.0, 30.0) if not heavy else (40.0, 80.0)
        for i in range(payload_events):
            size = rng.randint(scenario.payload_min, scenario.payload_max)
            direction = C2B if i % 2 == 0 else B2C
            if idle and i >= max(1, payload_events // 4):
                # A long-lived but mostly silent flow: a few bytes up front,
                # then nothing for idle_ms.  Exactly the shape that
                # connection-count over-charges for.
                break
            events.append(Event(t=cursor, kind=DATA, stream_id=sid,
                                target=direction, size=size, flow_type=kind))
            if direction == C2B:
                # Backend responds; also counts as a transport sample.
                events.append(Event(t=cursor + rng.uniform(0.5, 3.0), kind=ACK,
                                    stream_id=sid, target=B2C,
                                    size=size // 2, flow_type=kind))
            cursor += rng.uniform(gap_min, gap_max)
        if kind == UDP:
            # UDP has no ordering guarantee: datagrams keep arriving on the
            # flow after the client stopped.  A late datagram that races the
            # sweeper deadline is legitimate traffic that the sweeper then
            # refuses; that is reported, not silently re-routed.
            for _ in range(rng.randint(1, 3)):
                events.append(Event(t=cursor + rng.uniform(1.0, 30.0), kind=DATA,
                                    stream_id=sid, target=B2C,
                                    size=rng.randint(scenario.payload_min,
                                                     scenario.payload_max),
                                    flow_type=kind))
                cursor += rng.uniform(10.0, 40.0)
            flow_close_t = cursor + rng.uniform(2.0, 8.0)

        if kind == TCP:
            close_t = max(cursor, opened + 50.0) + rng.uniform(4.0, 12.0)
            if heavy:
                # Heavy flows stay open for most of the replay so the two
                # policies actually disagree about who is busy.
                close_t = max(close_t, scenario.duration_ms - rng.uniform(0, 200))
            half = rng.random() < scenario.half_close_ratio
            if half and not heavy:
                half_t = close_t
                events.append(Event(t=half_t, kind=HALF_CLOSE, stream_id=sid,
                                    target="client", flow_type=kind))
                # Byte(s) arriving on the still-open backend direction after
                # the half close.
                events.append(Event(t=half_t + rng.uniform(1.0, 4.0), kind=DATA,
                                    stream_id=sid, target=B2C,
                                    size=rng.randint(scenario.payload_min,
                                                     scenario.payload_max),
                                    flow_type=kind))
                events.append(Event(t=half_t + rng.uniform(6.0, 12.0), kind=CLOSE,
                                    stream_id=sid, target=BACKEND, flow_type=kind))
            else:
                events.append(Event(t=close_t, kind=CLOSE,
                                    stream_id=sid, target="client", flow_type=kind))
        else:
            if rng.random() < scenario.silent_udp_ratio:
                # Never emits a close event: only the sweeper can reclaim it.
                pass
            elif rng.random() < scenario.udp_close_ratio:
                events.append(Event(t=flow_close_t, kind=FLOW_CLOSE,
                                    stream_id=sid, flow_type=kind))
            # else: the UDP client just stops talking, same as silent.

    events = list(events)
    events.sort(key=lambda e: e.t)
    return events


def write_traffic_file(path: str, events: Sequence[Event]) -> None:
    """Write a replay file (loadable with :func:`lbsim.sim.load_traffic`)."""
    payload = {
        "events": [
            {
                "t": round(e.t, 4),
                "kind": e.kind,
                "stream_id": e.stream_id,
                "target": e.target,
                "size": e.size,
                "flow_type": e.flow_type,
            }
            for e in events
        ]
    }
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=1, sort_keys=False)
        fh.write("\n")


def flow_duration(events: Sequence[Event]) -> float:
    if not events:
        return 0.0
    return max(e.t for e in events) - min(e.t for e in events)

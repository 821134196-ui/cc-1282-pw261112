"""Event definitions shared by the cluster, traffic generator and simulator.

Events are small immutable records.  ``t`` is the simulation time in
milliseconds; ``seq`` is assigned by the simulator when an event is queued and
guarantees a total order for events that happen at the same instant (never
compare floats for ordering).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional


# TCP-like stream lifecycle -----------------------------------------------------
OPEN = "open"          # client starts a new (TCP) stream; carries a target backend
CLOSE = "close"        # client closes the whole stream
HALF_CLOSE = "half_close"  # client shuts down its sending direction (FIN)
HALF_OPEN = "half_open"    # explicit client read shutdown (rare, but legal)
DATA = "data"          # payload; direction "c2b" or "b2c", size in bytes
ACK = "ack"            # backend confirmations; "open" confirms the handshake
# (``OPEN_ACK``/``ACK`` are just aliases kept for readability)

# UDP-like datagram flow lifecycle --------------------------------------------
FLOW_OPEN = "flow_open"
FLOW_CLOSE = "flow_close"  # explicit close; UDP clients usually never send this

# Clock / housekeeping --------------------------------------------------------
TICK = "tick"            # process the delayed-backend admission queue
SAMPLE_INTERVAL = "sample_interval"  # cadence at which the economy observes
RECLAIM_TTL = "reclaim_ttl"          # fire stream reclamation for a backend

# Backend lifecycle -----------------------------------------------------------
REGISTER_BACKEND = "register_backend"  # meta carries the weight
DRAIN_BACKEND = "drain_backend"
RETIRE_BACKEND = "retire_backend"      # force-remove; hard-closes what it owns
#: Deliver a pre-sealed reclamation notice (meta is the PendingReclaim).
RECLAIM_DELIVER = "reclaim_deliver"

TCP_KINDS = frozenset({OPEN, CLOSE, HALF_CLOSE, HALF_OPEN, DATA, ACK})
UDP_KINDS = frozenset({FLOW_OPEN, FLOW_CLOSE})
LIFECYCLE_KINDS = frozenset({REGISTER_BACKEND, DRAIN_BACKEND, RETIRE_BACKEND})


@dataclass(frozen=True)
class Event:
    """One thing that happens in the simulation."""

    t: float
    kind: str
    stream_id: Optional[str] = None
    #: backend name for OPEN, direction ("c2b"/"b2c") for DATA,
    #: bytes for DATA payload size
    target: Optional[str] = None
    size: int = 0
    flow_type: str = "tcp"
    meta: Any = None
    seq: int = field(default=-1, compare=False)

    def with_seq(self, seq: int) -> "Event":
        return Event(
            t=self.t,
            kind=self.kind,
            stream_id=self.stream_id,
            target=self.target,
            size=self.size,
            flow_type=self.flow_type,
            meta=self.meta,
            seq=seq,
        )

    def __str__(self) -> str:
        extra = ""
        if self.stream_id:
            extra += f" stream={self.stream_id}"
        if self.target:
            extra += f" target={self.target}"
        if self.size:
            extra += f" size={self.size}"
        return f"t={self.t:<10.1f} {self.kind:<15}{extra}{extra and ''}"

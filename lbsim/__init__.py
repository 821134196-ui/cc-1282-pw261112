"""Local four-layer (transport) load-balancer simulator.

The simulator is fully event driven: callers inject :class:`~lbsim.events.Event`
objects through a :class:`~lbsim.sim.Simulator` and observe everything the
balancer does through :class:`~lbsim.recorder.Recorder`.  A deterministic
replay makes experiments repeatable down to the last event.

The four behaviours the design is built around:

* **Staged admission.**  A newly registered backend only gets a small probe
  share of traffic until it has collected real establishment *and* transport
  samples; only then does it graduate to full weight (see
  :class:`~lbsim.economy.ReadinessConfig`).
* **Loss-free draining.**  A draining backend takes no new flows, but streams
  already routed to it keep flowing in both directions until each one closes
  on its own.
* **Half-close semantics.**  A client half-close ends only the client-to-
  backend direction; backend-to-client data keeps flowing.
* **UDP flows without close events.**  A per-flow sweep deadline reclaims
  flows that never emit a close.
* **Stale-safe reclamation.**  Reclamation notices seal the stream token
  (backend generation + incarnation) and are validated under a per-backend
  lock, so a notice surviving a drain/retire/re-admit cycle can never release
  a newly routed stream.
"""

from .cluster import (
    ACTIVE,
    BACKEND,
    B2C,
    C2B,
    CLIENT,
    DRAINING,
    RETIRED,
    STAGED,
    TCP,
    UDP,
    Backend,
    BalanceError,
    Cluster,
    PendingReclaim,
    ReclaimResult,
    Stream,
    Token,
)
from .economy import (
    SAMPLERS,
    ActiveTimeEconomy,
    ConnectionCountEconomy,
    Economy,
    LoadSnapshot,
    ReadinessConfig,
    make_economy,
)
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
from .sim import (
    BalanceReport,
    ComparisonReport,
    Simulator,
    StreamReport,
    compare_economies,
    load_traffic,
    run_traffic,
)
from .traffic import Scenario, generate_events, write_traffic_file

__all__ = [
    "ACK",
    "ACTIVE",
    "ActiveTimeEconomy",
    "BACKEND",
    "B2C",
    "BalanceError",
    "BalanceReport",
    "Backend",
    "C2B",
    "CLIENT",
    "CLOSE",
    "Cluster",
    "ComparisonReport",
    "ConnectionCountEconomy",
    "DATA",
    "DRAINING",
    "Economy",
    "Event",
    "FLOW_CLOSE",
    "FLOW_OPEN",
    "HALF_CLOSE",
    "HALF_OPEN",
    "LoadSnapshot",
    "OPEN",
    "PendingReclaim",
    "RECLAIM_DELIVER",
    "RECLAIM_TTL",
    "RETIRED",
    "ReadinessConfig",
    "ReclaimResult",
    "Recorder",
    "SAMPLERS",
    "SAMPLE_INTERVAL",
    "STAGED",
    "Scenario",
    "Simulator",
    "Stream",
    "StreamReport",
    "TCP",
    "TICK",
    "Token",
    "UDP",
    "compare_economies",
    "generate_events",
    "load_traffic",
    "make_economy",
    "run_traffic",
    "write_traffic_file",
]

"""Command-line entry point for the load-balancer simulator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .cluster import BalanceError
from .economy import ReadinessConfig
from .events import Event
from .sim import compare_economies, load_traffic, run_traffic
from .traffic import Scenario, generate_events, write_traffic_file

DEMO_BACKENDS = ("edge-a", "edge-b", "edge-c")


def _readiness_from_args(args) -> ReadinessConfig:
    if args.no_staging:
        return ReadinessConfig.disabled()
    return ReadinessConfig(
        min_age_ms=args.min_age_ms,
        min_connect_samples=args.min_connect_samples,
        min_transport_samples=args.min_transport_samples,
        probe_base_streams=args.probe_base_streams,
        staged_traffic_share=args.staged_share,
        idle_activity_gap_ms=args.idle_gap_ms,
    )


def _print_summary(report) -> None:
    print(f"scenario : {report.scenario}")
    print(f"policy   : {report.policy}")
    print(f"events   : {report.events_processed} processed, finished at t={report.finished_t:.1f}ms")
    print(f"refused  : {report.refused_events} events / {report.refused_bytes} bytes")
    print("admitted per backend :", dict(sorted(report.admitted_per_backend.items())))
    print("bytes per backend    :", dict(sorted(report.bytes_per_backend.items())))
    print(f"reclaim fired={report.reclaim_fired} stale_rejected={report.reclaim_rejected_stale}")
    print(f"drains completed={report.drains_completed} forced drops={report.drain_dropped_streams}")
    print(f"share spread={report.share_spread:.3f}")
    for g in report.graduated:
        print(f"  graduated {g['backend']} at t={g['t']:.1f} (gen {g['generation']})")
    if report.errors:
        print(f"errors ({len(report.errors)}):")
        for line in report.errors[:10]:
            print("  ", line)


def _print_comparison(cmp) -> None:
    print(f"scenario: {cmp.scenario}  (identical event list under both policies)")
    for side in (cmp.left, cmp.right):
        print(f"\n--- {side.policy} ---")
        print("admitted:", dict(sorted(side.admitted_per_backend.items())))
        print("share spread:", round(side.share_spread, 3),
              "fairness dev:", round(side.fairness_deviation, 3),
              "refused:", side.refused_events)
        print("graduations:", [(g["backend"], round(g["t"], 1)) for g in side.graduated])
        if side.errors:
            print("errors:", side.errors[:3])
    print(f"\nstreams routed differently: {len(cmp.stream_diffs)}")
    print(f"staged admissions: {cmp.left.staged_admitted} vs {cmp.right.staged_admitted}")


def cmd_generate(args) -> int:
    scenario = Scenario(
        name=args.name, seed=args.seed, tcp_flows=args.tcp_flows,
        udp_flows=args.udp_flows, duration_ms=args.duration,
        half_close_ratio=args.half_close_ratio,
        silent_udp_ratio=args.silent_udp,
    )
    events = generate_events(scenario)
    write_traffic_file(args.out, events)
    print(f"wrote {len(events)} events to {args.out}")
    return 0


def cmd_replay(args) -> int:
    events = load_traffic(args.file)
    seed_events = [
        Event(t=0.0, kind="register_backend", target=name, meta=1.0)
        for name in args.backend
    ]
    report = run_traffic(
        seed_events + events,
        policy=args.policy,
        scenario_name=Path(args.file).stem,
        readiness=_readiness_from_args(args),
        stream_ttl_ms=args.ttl,
        udp_ttl_ms=args.udp_ttl,
        refresh_ms=args.refresh,
    )
    _print_summary(report)
    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    return 0


def cmd_compare(args) -> int:
    events = load_traffic(args.file)
    seed_events = [
        Event(t=0.0, kind="register_backend", target=name, meta=1.0)
        for name in args.backend
    ]
    cmp = compare_economies(
        seed_events + events,
        scenario_name=Path(args.file).stem,
        readiness=_readiness_from_args(args),
        stream_ttl_ms=args.ttl,
        udp_ttl_ms=args.udp_ttl,
        refresh_ms=args.refresh,
    )
    _print_comparison(cmp)
    if args.json:
        print(json.dumps(cmp.to_dict(), indent=2))
    return 0


def cmd_demo(args) -> int:
    scenario = Scenario(
        name="demo", seed=args.seed, tcp_flows=40, udp_flows=16,
        duration_ms=3_000.0,
    )
    events = generate_events(scenario)
    seed = [Event(t=0.0, kind="register_backend", target=n, meta=1.0) for n in DEMO_BACKENDS[:2]]
    # A third backend joins late: staging must protect it from a traffic spike.
    seed.append(Event(t=900.0, kind="register_backend", target=DEMO_BACKENDS[2], meta=1.0))
    # One backend is drained near the end; live streams on it must survive.
    seed.append(Event(t=2_400.0, kind="drain_backend", target=DEMO_BACKENDS[1]))
    report = run_traffic(
        seed + events, policy=args.policy, scenario_name="demo",
        readiness=_readiness_from_args(args), stream_ttl_ms=args.ttl,
        udp_ttl_ms=args.udp_ttl, refresh_ms=args.refresh,
    )
    _print_summary(report)
    return 0


def add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--policy", choices=("conn-count", "active-time"), default="conn-count")
    p.add_argument("--ttl", type=float, default=20_000.0, help="idle stream TTL (ms)")
    p.add_argument("--udp-ttl", type=float, default=8_000.0, help="UDP sweep deadline (ms)")
    p.add_argument("--refresh", type=float, default=0.0,
                   help="load observation cache in ms (0 = exact)")
    p.add_argument("--idle-gap-ms", type=float, default=1_000.0)
    p.add_argument("--no-staging", action="store_true")
    p.add_argument("--min-age-ms", type=float, default=500.0)
    p.add_argument("--min-connect-samples", type=int, default=3)
    p.add_argument("--min-transport-samples", type=int, default=3)
    p.add_argument("--probe-base-streams", type=int, default=2)
    p.add_argument("--staged-share", type=float, default=0.25)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lbsim", description="Local four-layer load-balancer simulator"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="generate a deterministic replay file")
    gen.add_argument("--out", default="traffic.json")
    gen.add_argument("--name", default="mixed")
    gen.add_argument("--seed", type=int, default=7)
    gen.add_argument("--tcp-flows", type=int, default=40)
    gen.add_argument("--udp-flows", type=int, default=16)
    gen.add_argument("--duration", type=float, default=3_000.0)
    gen.add_argument("--half-close-ratio", type=float, default=0.5)
    gen.add_argument("--silent-udp", type=float, default=0.4)
    gen.set_defaults(func=cmd_generate)

    replay = sub.add_parser("replay", help="replay a traffic file under one policy")
    replay.add_argument("file")
    replay.add_argument("--backend", action="append", default=list(DEMO_BACKENDS))
    replay.add_argument("--json", action="store_true")
    add_common(replay)
    replay.set_defaults(func=cmd_replay)

    compare = sub.add_parser(
        "compare", help="replay the same file under conn-count and active-time"
    )
    compare.add_argument("file")
    compare.add_argument("--backend", action="append", default=list(DEMO_BACKENDS))
    compare.add_argument("--json", action="store_true")
    add_common(compare)
    compare.set_defaults(func=cmd_compare)

    demo = sub.add_parser("demo", help="end-to-end scenario with staging and a drain")
    demo.add_argument("--seed", type=int, default=11)
    demo.add_argument("--json", action="store_true")
    add_common(demo)
    demo.set_defaults(func=cmd_demo)
    return parser


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except BalanceError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

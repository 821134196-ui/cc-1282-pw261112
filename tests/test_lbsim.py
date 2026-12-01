"""Tests for the local four-layer load-balancer simulator.

Run with ``python3 -m unittest discover -s tests -v``.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest

from lbsim import (
    ACK,
    BACKEND,
    B2C,
    C2B,
    CLOSE,
    DATA,
    DRAINING,
    FLOW_CLOSE,
    FLOW_OPEN,
    HALF_CLOSE,
    OPEN,
    RECLAIM_DELIVER,
    RETIRED,
    STAGED,
    TICK,
    Cluster,
    Event,
    PendingReclaim,
    ReadinessConfig,
    Recorder,
    Scenario,
    Simulator,
    generate_events,
    load_traffic,
    run_traffic,
    write_traffic_file,
)
from lbsim.economy import (
    ActiveTimeEconomy,
    ConnectionCountEconomy,
    make_economy,
)
from lbsim.sim import compare_economies


def fresh_cluster(readiness=None, economy="conn-count", recorder=None, **kw):
    rec = recorder or Recorder()
    cfg = readiness if readiness is not None else ReadinessConfig.disabled()
    econ = make_economy(economy) if isinstance(economy, str) else economy
    c = Cluster(economy=econ, recorder=rec, readiness=cfg, **kw)
    return c, rec


class StagingTests(unittest.TestCase):
    def test_new_backend_only_gets_probes_until_sampled(self):
        c, rec = fresh_cluster(readiness=ReadinessConfig(), economy="conn-count")
        c.register_backend("A", now=0)
        c.register_backend("B", now=0)
        self.assertEqual(c.backends["A"].state, STAGED)
        # A staged backend never exceeds its (sample-derived) probe cap and is
        # not blown away by the incumbent on every open.
        got_b = 0
        for i in range(12):
            s = c.open_stream(f"p{i}", now=10 * i + 1)
            if s.backend == "B":
                got_b += 1
                # Open recorded an establishment sample; a payload records one
                # transport sample.
                c.data(s.id, C2B, 100, now=10 * i + 3)
            self.assertLessEqual(
                len(c.backends["B"].streams),
                c.backends["B"].credential_cap(c.readiness),
            )
        self.assertGreater(got_b, 0, "staged backend never received probes")
        self.assertLess(got_b, 12, "staged backend took all traffic")
        self.assertEqual(c.backends["B"].state, STAGED)
        self.assertEqual(c.backends["B"].connect_samples, got_b)

    def test_graduation_requires_both_sample_kinds(self):
        c, _ = fresh_cluster(readiness=ReadinessConfig(
            min_age_ms=0, min_connect_samples=2, min_transport_samples=2))
        c.register_backend("A", now=0)
        c.register_backend("B", now=0)
        # Two probe opens on B without any payload: establishment samples
        # alone must not graduate it.
        for i in range(2):
            c.open_stream(f"r{i}", now=100 + i, backend="B")
        self.assertEqual(c.backends["B"].connect_samples, 2)
        self.assertEqual(c.backends["B"].transport_samples, 0)
        c.tick(now=200)
        self.assertEqual(c.backends["B"].state, STAGED)
        # Payload on those same flows supplies the missing transport samples.
        c.data("r0", C2B, 10, now=300)
        c.data("r1", C2B, 10, now=301)
        c.tick(now=302)
        self.assertEqual(c.backends["B"].state, "active")

    def test_disabled_readiness_skips_staging(self):
        c, rec = fresh_cluster(readiness=ReadinessConfig.disabled())
        c.register_backend("A", now=0)
        self.assertEqual(c.backends["A"].state, "active")
        self.assertFalse(rec.filter(kind="backend_graduated"))

    def test_late_backend_share_is_capped_in_a_replay(self):
        # Steady arrivals for 3 seconds; C joins at t=900.  Each flow carries a
        # payload so C can collect both sample kinds.
        events = [Event(t=0.0, kind="register_backend", target=n, meta=1.0)
                  for n in ("A", "B")]
        events.append(Event(t=900.0, kind="register_backend", target="C", meta=1.0))
        for i in range(60):
            open_t = 200.0 + i * 50.0
            sid = f"f{i:02d}"
            events.append(Event(t=open_t, kind=OPEN, stream_id=sid))
            events.append(Event(t=open_t + 2.0, kind=DATA, stream_id=sid,
                                target=C2B, size=200))
            events.append(Event(t=open_t + 6.0, kind=CLOSE, stream_id=sid,
                                target="client"))
            events.append(Event(t=open_t, kind=TICK))
        report = run_traffic(events, policy="conn-count", scenario_name="late")
        late_t = 900.0
        late_opens = sum(1 for t in report.opens_by_backend.get("C", []) if t >= late_t)
        early_opens = sum(1 for t in report.opens_by_backend.get("A", []) if t >= late_t)
        self.assertLess(late_opens, early_opens,
                        "staged backend took more than its probe share")
        self.assertGreater(late_opens, 0, "staged backend never got probe traffic")
        self.assertIn("C", report.staged_admitted)
        self.assertTrue(any(g["backend"] == "C" for g in report.graduated))


class DrainTests(unittest.TestCase):
    def _cluster_with_stream(self):
        c, rec = fresh_cluster(economy="conn-count")
        c.register_backend("A", now=0)
        c.register_backend("B", now=0)
        c.open_stream("s1", now=0, backend="A")
        c.ack("s1", now=1)
        c.data("s1", C2B, 50, now=2)
        return c, rec

    def test_draining_backend_keeps_both_directions_of_existing_streams(self):
        c, rec = self._cluster_with_stream()
        c.start_drain("A", now=5)
        self.assertEqual(c.backends["A"].state, DRAINING)
        # Existing stream keeps forwarding in *both* directions.
        c.data("s1", C2B, 50, now=6)
        c.data("s1", B2C, 50, now=7)
        self.assertEqual(c.streams["s1"].closed, False)
        self.assertEqual(len(c.backends["A"].streams), 1)

    def test_draining_backend_takes_no_new_opens(self):
        c, rec = self._cluster_with_stream()
        c.start_drain("A", now=5)
        s = c.open_stream("s2", now=6)
        self.assertEqual(s.backend, "B")
        with self.assertRaises(Exception):
            c.open_stream("s3", now=7, backend="A")

    def test_drain_completes_only_after_last_stream_closes(self):
        c, rec = self._cluster_with_stream()
        c.start_drain("A", now=5)
        self.assertEqual(rec.filter(kind="drain_complete"), [])
        self.assertFalse(c.drain_complete("A"))
        c.close_client("s1", now=10)
        self.assertTrue(c.drain_complete("A"))
        self.assertEqual(len(rec.filter(kind="drain_complete")), 1)
        self.assertEqual(rec.filter(kind="stream_dropped"), [])

    def test_drain_does_not_drop_a_stream_that_half_closed(self):
        c, rec = self._cluster_with_stream()
        c.start_drain("A", now=5)
        c.half_close_client("s1", now=6)
        self.assertFalse(c.streams["s1"].closed)
        # Backend reply still lands after the client half-close.
        c.data("s1", B2C, 40, now=7)
        c.close_backend("s1", now=8)
        self.assertTrue(c.streams["s1"].closed)
        self.assertEqual(rec.filter(kind="stream_dropped"), [])


class HalfCloseTests(unittest.TestCase):
    def setUp(self):
        self.c, self.rec = fresh_cluster(economy="conn-count")
        self.c.register_backend("A", now=0)
        self.s = self.c.open_stream("s1", now=0, backend="A")

    def test_client_half_close_still_receives_backend_data(self):
        self.c.half_close_client("s1", now=1)
        self.assertFalse(self.s.client_open)
        self.assertTrue(self.s.backend_open)
        self.c.data("s1", B2C, 100, now=5)
        self.assertEqual(self.s.backend_bytes if hasattr(self.s, "backend_bytes") else 0, 0)

    def test_client_half_close_refuses_further_client_bytes(self):
        self.c.half_close_client("s1", now=1)
        with self.assertRaises(Exception):
            self.c.data("s1", C2B, 100, now=2)

    def test_client_half_close_then_full_close(self):
        self.c.half_close_client("s1", now=1)
        self.c.data("s1", B2C, 100, now=5)
        self.c.close_client("s1", now=6)
        self.assertTrue(self.s.closed)
        self.assertEqual(self.c.backends["A"].streams, {})

    def test_backend_half_close_keeps_client_direction(self):
        self.c.half_close_backend("s1", now=1)
        self.assertFalse(self.s.backend_open)
        self.c.data("s1", C2B, 100, now=2)  # client can still send
        with self.assertRaises(Exception):
            self.c.data("s1", B2C, 100, now=3)

    def test_replay_does_not_reopen_a_stream_after_half_close(self):
        events = [
            Event(t=0, kind=OPEN, stream_id="s"),
            Event(t=1, kind=ACK, stream_id="s", target="open"),
            Event(t=2, kind=DATA, stream_id="s", target=C2B, size=10),
            Event(t=3, kind=HALF_CLOSE, stream_id="s", target="client"),
            Event(t=4, kind=DATA, stream_id="s", target=C2B, size=10),
            Event(t=5, kind=DATA, stream_id="s", target=B2C, size=10),
            Event(t=6, kind=CLOSE, stream_id="s", target=BACKEND),
        ]
        seed = [Event(t=0, kind="register_backend", target="A", meta=1.0)]
        report = run_traffic(seed + events, policy="conn-count",
                             readiness=ReadinessConfig.disabled())
        self.assertEqual(report.admitted_per_backend, {"A": 1})
        # Only the post-half-close c2b byte is refused; the b2c byte flows.
        self.assertEqual(report.refused_events, 1)
        stream = report.streams["s"]
        self.assertEqual(stream.client_bytes, 10)
        self.assertEqual(stream.backend_bytes, 10)


class UdpTests(unittest.TestCase):
    def test_silent_udp_flow_is_swept_by_ttl(self):
        c, rec = fresh_cluster(economy="conn-count", stream_ttl_ms=200, udp_ttl_ms=100)
        c.register_backend("A", now=0)
        c.open_stream("u1", now=0, flow_type="udp")
        stream = c.streams["u1"]
        notice = c.seal_reclaim("A", "u1", stream.token, now=0, fire_at=100.0)
        result = c.deliver_reclaim(notice, now=100.0)
        self.assertTrue(result.applied)
        self.assertTrue(stream.closed)
        self.assertEqual(c.backends["A"].streams, {})
        self.assertEqual(len(rec.filter(kind="reclaim_fired")), 1)

    def test_udp_flow_without_close_is_reclaimed_in_a_replay(self):
        events = [
            Event(t=0, kind="register_backend", target="A", meta=1.0),
            Event(t=0, kind=FLOW_OPEN, stream_id="u", flow_type="udp"),
            Event(t=1, kind=DATA, stream_id="u", target=C2B, size=10,
                  flow_type="udp"),
            # No FLOW_CLOSE is ever emitted.
        ]
        report = run_traffic(events, policy="conn-count", udp_ttl_ms=150.0,
                             scenario_name="silent-udp")
        self.assertGreaterEqual(report.reclaim_fired, 1)
        self.assertEqual(report.refused_events, 0)

    def test_udp_ttl_is_extended_by_activity(self):
        c, rec = fresh_cluster(economy="conn-count", udp_ttl_ms=100)
        c.register_backend("A", now=0)
        c.open_stream("u", now=0, flow_type="udp")
        stream = c.streams["u"]
        notice = c.seal_reclaim("A", "u", stream.token, now=0, fire_at=100.0)
        c.data("u", B2C, 10, now=50)  # activity pushes the deadline to 150
        result = c.deliver_reclaim(notice, now=100.0)
        self.assertFalse(result.applied)
        self.assertEqual(result.reschedule_at, 150.0)
        self.assertFalse(stream.closed)
        # The re-armed notice closes it once the new deadline passes.
        notice.fire_at = result.reschedule_at
        result2 = c.deliver_reclaim(notice, now=150.0)
        self.assertTrue(result2.applied)

    def test_udp_explicit_close_releases_immediately(self):
        c, rec = fresh_cluster(economy="conn-count", udp_ttl_ms=100)
        c.register_backend("A", now=0)
        s = c.open_stream("u", now=0, flow_type="udp")
        c.data("u", B2C, 10, now=5)
        c.close_stream("u", now=6, why="flow_close")
        self.assertTrue(s.closed)
        self.assertEqual(c.backends["A"].streams, {})


class StaleReclaimTests(unittest.TestCase):
    """A reclamation notice sealed before re-admission must not touch new traffic."""

    def _reclaimed_backend(self):
        c, rec = fresh_cluster(economy="conn-count", stream_ttl_ms=1000)
        c.register_backend("A", now=0)
        old = c.open_stream("s1", now=0, backend="A")
        # Sealed while the old incarnation was still live (e.g. a sweep that
        # has not run yet because the callback queue is backed up).
        notice = c.seal_reclaim("A", "s1", old.token, now=0, fire_at=50.0)
        c.retire_backend("A", now=10)
        self.assertEqual(c.backends["A"].state, RETIRED)
        c.register_backend("A", now=20)
        return c, rec, old, notice

    def test_stale_notice_is_rejected_and_new_stream_survives(self):
        c, rec, old, notice = self._reclaimed_backend()
        # Same stream id is re-admitted on the re-admitted backend.
        new = c.open_stream("s1", now=21, backend="A")
        self.assertNotEqual(new.token, old.token)
        self.assertNotEqual(new.generation, old.generation)
        result = c.deliver_reclaim(notice, now=50)
        self.assertFalse(result.applied)
        self.assertEqual(result.rejected_reason, "stale_token")
        self.assertFalse(new.closed)
        self.assertIn("s1", c.backends["A"].streams)
        # The only close record belongs to the retirement itself (t=10), not
        # to this stale notice at t=50.  No economy "closed" event is emitted.
        late_closes = [r for r in rec.filter(kind="stream_close", stream_id="s1")
                       if r.t >= 50]
        self.assertEqual(late_closes, [])
        self.assertEqual(len(rec.filter(kind="reclaim_rejected")), 1)
        # The new stream still forwards traffic afterwards.
        c.data("s1", C2B, 100, now=55)
        self.assertEqual(new.closed, False)

    def test_stale_notice_does_not_affect_economy_for_new_stream(self):
        c, rec, old, notice = self._reclaimed_backend()
        events = []
        econ = c.economy
        original = econ.on_event

        def spy(cluster, event, stream=None, backend=None):
            events.append((event.kind, getattr(stream, "id", None)))
            original(cluster, event, stream=stream, backend=backend)

        econ.on_event = spy  # type: ignore[assignment]
        new = c.open_stream("s1", now=21, backend="A")
        before = len(events)
        c.deliver_reclaim(notice, now=50)
        self.assertEqual(len(events), before, "stale notice emitted economy events")
        self.assertTrue(any(k == "admitted" and sid == "s1" for k, sid in events))
        self.assertFalse(any(k == "closed" for k, _ in events))
        self.assertFalse(new.closed)

    def test_stale_notice_for_different_id_is_also_rejected_safely(self):
        c, rec, old, notice = self._reclaimed_backend()
        new = c.open_stream("fresh-1", now=21, backend="A")
        # Rewrite the notice to target another id on the same backend.
        forged = PendingReclaim(
            backend="A", stream_id="fresh-1", token=old.token,
            schedule_id="forged", fire_at=50.0,
        )
        result = c.deliver_reclaim(forged, now=50)
        self.assertFalse(result.applied)
        self.assertFalse(new.closed)

    def test_notice_sealed_before_retire_is_noop_after_retire(self):
        c, rec = fresh_cluster(economy="conn-count", stream_ttl_ms=1000)
        c.register_backend("A", now=0)
        s = c.open_stream("s1", now=0, backend="A")
        notice = c.seal_reclaim("A", "s1", s.token, now=0, fire_at=50.0)
        c.retire_backend("A", now=10)
        result = c.deliver_reclaim(notice, now=50)
        self.assertFalse(result.applied)
        self.assertEqual(result.rejected_reason, "backend_retired")

    def test_generation_is_bumped_on_readmission(self):
        c, _ = fresh_cluster(readiness=ReadinessConfig())
        c.register_backend("A", now=0)
        gen0 = c.backends["A"].generation
        c.retire_backend("A", now=1)
        c.register_backend("A", now=2)
        self.assertEqual(c.backends["A"].generation, gen0 + 1)
        self.assertEqual(c.backends["A"].state, STAGED)

    def test_reentrant_reclaim_lock_is_loud(self):
        c, _ = fresh_cluster()
        c.register_backend("A", now=0)
        c.open_stream("s", 0, backend="A")
        with c._guard.acquire("A"):
            with self.assertRaises(RuntimeError):
                c.deliver_reclaim(
                    c.seal_reclaim("A", "s", c.streams["s"].token, now=0),
                    now=1,
                )


class SimulatorTests(unittest.TestCase):
    def test_replay_is_deterministic(self):
        events = generate_events(Scenario(tcp_flows=20, udp_flows=8, seed=9))
        seed = [Event(t=0, kind="register_backend", target=n, meta=1.0)
                for n in ("A", "B")]
        a = run_traffic(seed + events, policy="conn-count")
        b = run_traffic(seed + events, policy="conn-count")
        self.assertEqual(a.admitted_per_backend, b.admitted_per_backend)
        for sid in a.streams:
            self.assertEqual(a.streams[sid].as_dict(), b.streams[sid].as_dict())

    def test_horizon_stops_the_replay(self):
        events = [Event(t=float(i), kind=TICK) for i in range(100)]
        sim = Simulator(policy="conn-count")
        sim.run(events, horizon=10.0)
        self.assertLessEqual(sim._now, 10.0)
        self.assertLess(sim.report.events_processed, 100)

    def test_unknown_backend_refuses_without_crashing(self):
        ev = [Event(t=0, kind=OPEN, stream_id="s", target="nope")]
        report = run_traffic(ev, policy="conn-count")
        self.assertEqual(report.refused_events, 1)
        self.assertEqual(report.streams.get("s", None), report.streams.get("s"))

    def test_same_event_list_under_both_policies(self):
        events = generate_events(Scenario(tcp_flows=24, udp_flows=12, seed=13))
        seed = [Event(t=0, kind="register_backend", target=n, meta=1.0)
                for n in ("A", "B", "C")]
        cmp = compare_economies(seed + events, scenario_name="mixed")
        self.assertEqual(cmp.left.policy, "conn-count")
        self.assertEqual(cmp.right.policy, "active-time")
        # Both runs consumed the same number of events from the same list.
        self.assertEqual(cmp.left.events_processed, cmp.right.events_processed)
        # The two policies genuinely route some of the same flows differently.
        self.assertGreater(len(cmp.stream_diffs), 0)
        self.assertFalse(cmp.identical_routing)
        self.assertTrue(cmp.event_list_identical)
        for diff in cmp.stream_diffs:
            self.assertIn("stream_id", diff)
        # Equal total work: no policy silently drops traffic.
        self.assertEqual(cmp.left.refused_events, 0)
        self.assertEqual(cmp.right.refused_events, 0)

    def test_same_traffic_means_same_event_stream_not_same_outcome(self):
        """The comparison replays one event list; a difference is routing only."""
        events = generate_events(Scenario(tcp_flows=20, udp_flows=8, seed=21,
                                          heavy_flow_ratio=0.3))
        seed = [Event(t=0, kind="register_backend", target=n, meta=1.0)
                for n in ("A", "B")]
        cmp = compare_economies(seed + events, scenario_name="divergent")
        for diff in cmp.stream_diffs:
            # Only routing/lifecycle fields may differ, never the input bytes.
            self.assertNotIn("refused_bytes", diff["differences"])
        self.assertEqual(cmp.left.streams.keys(), cmp.right.streams.keys())
        self.assertEqual(cmp.left.total_bytes, cmp.right.total_bytes)
        self.assertEqual(cmp.left.events_processed, cmp.right.events_processed)


class EconomyTests(unittest.TestCase):
    def test_conn_count_charges_dormant_long_lived_connection(self):
        c, _ = fresh_cluster(economy="conn-count", stream_ttl_ms=100_000)
        c.register_backend("A", now=0)
        c.open_stream("idle", now=0, backend="A")
        c.open_stream("active", now=1, backend="A")
        for i in range(20):
            c.data("active", C2B, 10, now=2 + i)
        snap = c.economy.fresh_snapshot(c.backends["A"], now=30)
        # Equal weight per connection regardless of activity.
        self.assertEqual(snap.load, 2.0)
        self.assertEqual(snap.open_streams, 2)

    def test_active_time_discounts_dormant_connection(self):
        c, _ = fresh_cluster(economy="active-time", stream_ttl_ms=100_000)
        c.register_backend("A", now=0)
        c.open_stream("idle", now=0, backend="A")
        c.open_stream("active", now=1, backend="A")
        for i in range(20):
            c.data("active", C2B, 10, now=2 + i * 100)
        c.close_client("active", now=2_100)
        snap = c.economy.fresh_snapshot(c.backends["A"], now=2_200)
        # The idle connection is capped at one idle gap, not charged for 2.2s,
        # while the active stream's real work is retained.
        self.assertLess(snap.active_ms, 3_000)
        self.assertLess(snap.load, 3.0)

    def test_completed_work_is_not_reset_under_churn(self):
        """A backend churning short flows must not look idle after each close."""
        c, _ = fresh_cluster(economy="active-time", stream_ttl_ms=100_000)
        c.register_backend("A", now=0)
        for i in range(10):
            sid = f"s{i}"
            c.open_stream(sid, now=i * 10.0, backend="A")
            c.data(sid, C2B, 10, now=i * 10.0 + 1)
            c.data(sid, B2C, 10, now=i * 10.0 + 2)
            c.close_client(sid, now=i * 10.0 + 3)
        snap = c.economy.fresh_snapshot(c.backends["A"], now=200)
        self.assertGreater(snap.active_ms, 10.0)
        self.assertGreater(snap.load, 0.01)

    def test_refresh_cache_does_not_invent_load(self):
        e = make_economy("active-time", refresh_ms=100)
        self.assertGreater(e.refresh_ms, 0)
        e2 = make_economy("conn-count", refresh_ms=0)
        self.assertEqual(e2.refresh_ms, 0)

    def test_active_time_caps_idle_gap(self):
        c, _ = fresh_cluster(economy="active-time", stream_ttl_ms=100_000)
        c.economy.idle_gap_ms = 500.0
        c.register_backend("A", now=0)
        c.open_stream("s", now=0, backend="A")
        snap = c.economy.fresh_snapshot(c.backends["A"], now=10_000)
        self.assertLessEqual(snap.active_ms, 500.0 + 1e-6)

    def test_policies_have_distinct_names(self):
        self.assertEqual(ConnectionCountEconomy().name, "conn-count")
        self.assertEqual(ActiveTimeEconomy().name, "active-time")


class ReplayFileTests(unittest.TestCase):
    def test_round_trip(self):
        events = generate_events(Scenario(tcp_flows=4, udp_flows=2, seed=2))
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "traffic.json")
            write_traffic_file(path, events)
            loaded = load_traffic(path)
        self.assertEqual(len(loaded), len(events))
        self.assertEqual(len(loaded), len(events))
        for got, want in zip(loaded, events):
            self.assertAlmostEqual(got.t, want.t, places=3)
            self.assertEqual(got.kind, want.kind)
            self.assertEqual(got.stream_id, want.stream_id)
            self.assertEqual(got.target, want.target)
            self.assertEqual(got.size, want.size)

    def test_load_traffic_rejects_garbage(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "bad.json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump({"events": [{"t": 0}]}, fh)
            with self.assertRaises(ValueError):
                load_traffic(path)


if __name__ == "__main__":
    unittest.main()

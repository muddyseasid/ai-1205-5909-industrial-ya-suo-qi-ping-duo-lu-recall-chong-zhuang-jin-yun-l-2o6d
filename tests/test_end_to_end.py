"""End-to-end tests covering full 7-module pipeline, CLI, config_hash propagation, and HTTP server."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from gas_cylinder_recall.cli import (
    GasCylinderPipeline,
    run_degraded_command,
    run_demo_command,
)
from gas_cylinder_recall.server import create_server


def _http_json(url: str, method: str = "GET", body: dict[str, object] | None = None) -> tuple[int, dict[str, object]]:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndGasCylinderRecall(unittest.TestCase):
    """Full workflow, CLI, cross-module  propagation, and live HTTP API tests."""

    def test_cli_demo_outputs_valid_deliverable_and_blocked_pools(self) -> None:
        """Verify CLI demo executes all sample queries with WAL mode and conservation."""
        report = run_demo_command()
        self.assertEqual(report["mode"], "demo")
        self.assertEqual(report["wal_mode"], "wal")
        self.assertEqual(report["query_count"], 5)

        by_qid = {r["query_id"]: r for r in report["results"]}
        # Q-PROC-001: 6N N2 at SUZ-FAB1 -> deliverable
        self.assertEqual(by_qid["Q-PROC-001"]["status_code"], "DELIVERABLE_POOL_READY")
        self.assertGreater(by_qid["Q-PROC-001"]["deliverable_count"], 0)
        # Q-PROC-003: H2 at SHA-CHEM is under EMB-SHA-H2-2026Q4 embargo -> blocked
        self.assertEqual(by_qid["Q-PROC-003"]["status_code"], "ALL_BLOCKED_BY_HAZMAT")
        self.assertEqual(by_qid["Q-PROC-003"]["deliverable_count"], 0)
        self.assertGreater(by_qid["Q-PROC-003"]["blocked_count"], 0)
        for res in report["results"]:
            self.assertTrue(res["conservation_ok"])

    def test_cli_degraded_handles_boundary_overlap_and_ood(self) -> None:
        """Verify CLI degraded exercises , , , , and ."""
        report = run_degraded_command()
        self.assertEqual(report["mode"], "degraded")
        self.assertTrue(report["alias_order_invariant"])
        self.assertEqual(
            set(report["propagated_modules"]),
            {"hydrotest_hazmat_gate", "cylinder_rrf_merger", "gas_supply_journal"},
        )
        self.assertFalse(report["boundary_hydrotest"]["deliverable"])
        self.assertIn("HYDROTEST_EXPIRED", report["boundary_hydrotest"]["reason_codes"])

        by_qid = {r["query_id"]: r for r in report["degraded_queries"]}
        self.assertEqual(by_qid["DIRTY-OOD-01"]["status_code"], "OOD_QUERY_REJECTED")
        self.assertTrue(by_qid["DIRTY-OOD-01"]["ood_rejected"])
        self.assertEqual(by_qid["DIRTY-ALL-BLOCKED-01"]["status_code"], "ALL_BLOCKED_BY_HAZMAT")
        self.assertEqual(by_qid["DIRTY-EMPTY-POOL-01"]["status_code"], "EMPTY_CANDIDATE_POOL")

    def test_cross_module_version_propagation_on_publish_and_rollback(self) -> None:
        """Rule publish & rollback synchronize config_hash across 3 downstream modules."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "e2e_prop.db"
            pipeline = GasCylinderPipeline(db_path=db_path)
            v1_snap = pipeline.rule_vault.get_active_policy()

            # Before publish: SUZ-FAB1 N2 is deliverable
            out_v1, _ = pipeline.execute_recall(
                {
                    "query_id": "Q-E2E-1",
                    "raw_query": "6N 氮气 47L CGA-580 15MPa",
                    "target_depot": "SUZ-FAB1",
                    "query_ts": "2026-12-05T10:00:00Z",
                }
            )
            self.assertEqual(out_v1.status_code, "DELIVERABLE_POOL_READY")

            # Publish new embargo on SUZ-FAB1 N2
            new_policy = v1_snap.to_payload_dict()
            new_policy["embargo_rules"] = list(new_policy["embargo_rules"]) + [
                {
                    "rule_id": "EMB-SUZ-N2-TEMP",
                    "depot_code": "SUZ-FAB1",
                    "species_code": "N2",
                    "hazard_class": "inert",
                    "effective_from_ts": "2026-12-01T00:00:00Z",
                    "effective_to_ts": "2026-12-31T00:00:00Z",
                    "reason_code": "SUZ_PURGE_HOLD",
                    "priority": 150,
                }
            ]
            pub = pipeline.publish_hazmat_policy(
                expected_version=v1_snap.version,
                new_policy=new_policy,
                change_note="e2e embargo publish",
            )
            v2_hash = pub.snapshot.config_hash
            self.assertEqual(pipeline.hazmat_gate.active_config_hash, v2_hash)
            self.assertEqual(pipeline.rrf_merger.active_config_hash, v2_hash)
            self.assertEqual(pipeline.supply_journal.active_config_hash, v2_hash)

            out_v2, _ = pipeline.execute_recall(
                {
                    "query_id": "Q-E2E-2",
                    "raw_query": "6N 氮气 47L CGA-580 15MPa",
                    "target_depot": "SUZ-FAB1",
                    "query_ts": "2026-12-05T10:00:00Z",
                }
            )
            self.assertEqual(out_v2.status_code, "ALL_BLOCKED_BY_HAZMAT")
            self.assertEqual(out_v2.config_hash, v2_hash)

            # Roll back to v1 -> all 3 downstream modules revert to v1_snap.config_hash
            rb = pipeline.rollback_hazmat_policy(expected_version=2, target_version=1)
            self.assertEqual(rb.snapshot.config_hash, v1_snap.config_hash)
            self.assertEqual(pipeline.hazmat_gate.active_config_hash, v1_snap.config_hash)
            self.assertEqual(pipeline.rrf_merger.active_config_hash, v1_snap.config_hash)
            self.assertEqual(pipeline.supply_journal.active_config_hash, v1_snap.config_hash)

    def test_live_http_server_health_routes_and_recall_api(self) -> None:
        """Verify ThreadingHTTPServer on ephemeral port 0 serves /healthz, /routes, and /api/v1/gas/recall."""
        with tempfile.TemporaryDirectory() as tmpdir:
            srv = create_server(host="127.0.0.1", port=0, db_path=Path(tmpdir) / "http.db")
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                st_h, health = _http_json(f"{base}/healthz")
                self.assertEqual(st_h, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["wal_mode"], "wal")

                st_r, routes = _http_json(f"{base}/routes")
                self.assertEqual(st_r, 200)
                self.assertGreaterEqual(len(routes["routes"]), 6)

                st_q, rec = _http_json(
                    f"{base}/api/v1/gas/recall",
                    method="POST",
                    body={
                        "query_id": "Q-HTTP-1",
                        "raw_query": "6N 高纯氮气 47L CGA-580 15MPa",
                        "target_depot": "SUZ-FAB1",
                        "query_ts": "2026-12-05T10:00:00Z",
                    },
                )
                self.assertEqual(st_q, 200)
                self.assertEqual(rec["status_code"], "DELIVERABLE_POOL_READY")
                self.assertGreater(rec["deliverable_count"], 0)

                st_j, jrn = _http_json(f"{base}/api/v1/gas/journal/recent?limit=5")
                self.assertEqual(st_j, 200)
                self.assertEqual(jrn["count"], 1)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_live_http_server_optimistic_lock_publish_conflict_and_rollback(self) -> None:
        """Verify live HTTP publish returns 409 on stale version and 200 on valid publish + rollback."""
        with tempfile.TemporaryDirectory() as tmpdir:
            srv = create_server(host="127.0.0.1", port=0, db_path=Path(tmpdir) / "http_pub.db")
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                _, health = _http_json(f"{base}/healthz")
                v1_hash = health["config_hash"]

                st_ok, pub = _http_json(
                    f"{base}/api/v1/gas/hazmat/publish",
                    method="POST",
                    body={
                        "expected_version": 1,
                        "change_note": "http publish v2",
                        "policy": {
                            "circuit_breaker_open": True,
                            "default_hydrotest_cycle_years": {"inert": 5},
                            "embargo_rules": [],
                            "calibration_override": {"rrf_k": 55},
                        },
                    },
                )
                self.assertEqual(st_ok, 200)
                self.assertEqual(pub["version"], 2)
                self.assertNotEqual(pub["config_hash"], v1_hash)

                # Stale publish with expected_version=1 must return 409 Conflict
                st_conflict, err_body = _http_json(
                    f"{base}/api/v1/gas/hazmat/publish",
                    method="POST",
                    body={
                        "expected_version": 1,
                        "policy": {"circuit_breaker_open": False, "embargo_rules": []},
                    },
                )
                self.assertEqual(st_conflict, 409)
                self.assertEqual(err_body["error"], "STALE_VERSION")

                # Rollback to v1
                st_rb, rb_body = _http_json(
                    f"{base}/api/v1/gas/hazmat/rollback",
                    method="POST",
                    body={"expected_version": 2, "target_version": 1},
                )
                self.assertEqual(st_rb, 200)
                self.assertEqual(rb_body["config_hash"], v1_hash)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_journal_atomic_snapshot_export_after_end_to_end_run(self) -> None:
        """Verify end-to-end pipeline exports atomic JSON ledger matching WAL count."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pipeline = GasCylinderPipeline(db_path=Path(tmpdir) / "e2e_export.db")
            pipeline.execute_recall(
                {
                    "query_id": "Q-EXP-A",
                    "raw_query": "Ar 6.0 47L CGA580 20MPa",
                    "target_depot": "WUX-SPEC",
                    "query_ts": "2026-12-05T10:00:00Z",
                }
            )
            export_file = Path(tmpdir) / "snapshot.json"
            exp = pipeline.supply_journal.export_snapshot(export_file)
            self.assertEqual(exp.entry_count, 1)
            self.assertTrue(export_file.exists())

    def test_peak_hour_single_item_requests_and_atomic_weight_switch(self) -> None:
        """Peak top_k=1 requests defer overflow into depot rollups; weight publish switches fingerprint."""
        with tempfile.TemporaryDirectory() as tmpdir:
            pipeline = GasCylinderPipeline(db_path=Path(tmpdir) / "e2e_peak.db")
            v1_snap = pipeline.rule_vault.get_active_policy()

            # Same depot receives 3 consecutive single-item procurement requests at peak
            for idx in range(3):
                outcome, entry = pipeline.execute_recall(
                    {
                        "query_id": f"Q-PEAK-{idx}",
                        "raw_query": "5N 氮气 40L QF-2A 15MPa",
                        "target_depot": "SUZ-FAB1",
                        "requested_pressure_mpa": 15.0,
                        "query_ts": "2026-12-05T10:00:00Z",
                        "top_k": 1,
                    }
                )
                # Interface returns exactly the requested single cylinder
                self.assertEqual(len(outcome.deliverable_pool), 1)
                self.assertEqual(outcome.status_code, "DELIVERABLE_POOL_READY")
                # Remaining compliant cylinders are deferred overflow, not embargoed
                self.assertEqual(len(outcome.overflow_deferred), 2)
                self.assertEqual(len(outcome.blocked_intercepts), 0)
                self.assertTrue(outcome.conservation_valid())
                self.assertTrue(entry.conservation_ok)
                self.assertEqual(entry.overflow_count, 2)
                for cand in outcome.overflow_deferred:
                    self.assertTrue(cand.deliverable)
                    self.assertIn("TOP_K_OVERFLOW_DEFERRED", cand.reason_codes)

            # Audit surface: one aggregated rollup row absorbs all 3 peak requests
            rollups = pipeline.supply_journal.get_overflow_rollup(depot_code="SUZ-FAB1")
            self.assertEqual(len(rollups), 1)
            roll = rollups[0]
            self.assertEqual(roll["event_count"], 3)
            self.assertEqual(roll["deferred_total"], 6)
            self.assertEqual(roll["cylinder_ids"], ["CYL-SUZ-001", "CYL-SUZ-002"])
            self.assertEqual(roll["config_hash"], v1_snap.config_hash)

            # Policy publish updates sparse/dense fusion weights under a new config_hash
            new_policy = v1_snap.to_payload_dict()
            new_policy["calibration_override"] = dict(
                v1_snap.calibration_override,
                sparse_weight=2.0,
                dense_weight=0.0,
            )
            pub = pipeline.publish_hazmat_policy(
                expected_version=v1_snap.version,
                new_policy=new_policy,
                change_note="peak reweight publish",
            )
            v2_hash = pub.snapshot.config_hash
            self.assertNotEqual(v2_hash, v1_snap.config_hash)
            # Fusion weights recomputed; interface and ledger bound to the same fingerprint
            self.assertEqual(pipeline.rrf_merger.active_config.sparse_weight, 2.0)
            self.assertEqual(pipeline.rrf_merger.active_config.dense_weight, 0.0)
            self.assertEqual(pipeline.rrf_merger.active_config_hash, v2_hash)
            self.assertEqual(pipeline.supply_journal.active_config_hash, v2_hash)
            self.assertEqual(pipeline.hazmat_gate.active_config_hash, v2_hash)

            # First recall after publish: fusion scores recomputed under new weights and
            # the journal strict-checks the identical config_hash (atomic switch).
            out_v2, entry_v2 = pipeline.execute_recall(
                {
                    "query_id": "Q-PEAK-3",
                    "raw_query": "5N 氮气 40L QF-2A 15MPa",
                    "target_depot": "SUZ-FAB1",
                    "requested_pressure_mpa": 15.0,
                    "query_ts": "2026-12-05T10:00:00Z",
                    "top_k": 1,
                }
            )
            self.assertEqual(out_v2.config_hash, v2_hash)
            self.assertEqual(entry_v2.config_hash, v2_hash)
            self.assertTrue(entry_v2.conservation_ok)
            self.assertEqual(len(out_v2.deliverable_pool), 1)
            self.assertEqual(len(out_v2.overflow_deferred), 2)
            # Recomputed fusion scores differ from the pre-publish weighting
            pre_scores = {c.cylinder_id: c.rrf_base_score for c in outcome.deliverable_pool}
            post_scores = {c.cylinder_id: c.rrf_base_score for c in out_v2.deliverable_pool}
            self.assertNotEqual(pre_scores, post_scores)

            # Rollups are versioned by config_hash: the v2 deferral opens a new bucket
            rollups_v2 = pipeline.supply_journal.get_overflow_rollup(
                depot_code="SUZ-FAB1", config_hash=v2_hash
            )
            self.assertEqual(len(rollups_v2), 1)
            self.assertEqual(rollups_v2[0]["event_count"], 1)
            rollups_all = pipeline.supply_journal.get_overflow_rollup(depot_code="SUZ-FAB1")
            self.assertEqual(len(rollups_all), 2)

    def test_live_http_server_overflow_rollup_endpoint(self) -> None:
        """Verify GET /api/v1/gas/journal/overflow exposes aggregated deferral buckets."""
        with tempfile.TemporaryDirectory() as tmpdir:
            srv = create_server(host="127.0.0.1", port=0, db_path=Path(tmpdir) / "http_ovr.db")
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                for idx in range(2):
                    st_q, rec = _http_json(
                        f"{base}/api/v1/gas/recall",
                        method="POST",
                        body={
                            "query_id": f"Q-HTTP-OVR-{idx}",
                            "raw_query": "5N 氮气 40L QF-2A 15MPa",
                            "target_depot": "SUZ-FAB1",
                            "requested_pressure_mpa": 15.0,
                            "query_ts": "2026-12-05T10:00:00Z",
                            "top_k": 1,
                        },
                    )
                    self.assertEqual(st_q, 200)
                    self.assertEqual(rec["deliverable_count"], 1)
                    self.assertEqual(rec["overflow_count"], 2)
                    self.assertTrue(rec["conservation_ok"])

                st_o, ovr = _http_json(f"{base}/api/v1/gas/journal/overflow?depot_code=SUZ-FAB1")
                self.assertEqual(st_o, 200)
                self.assertEqual(ovr["count"], 1)
                bucket = ovr["overflow_rollups"][0]
                self.assertEqual(bucket["event_count"], 2)
                self.assertEqual(bucket["deferred_total"], 4)
                self.assertEqual(bucket["cylinder_ids"], ["CYL-SUZ-001", "CYL-SUZ-002"])
                self.assertEqual(bucket["config_hash"], ovr["config_hash"])
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()

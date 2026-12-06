"""Audit ledger builder, conservation verifier, and atomic JSON exporter."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from gas_cylinder_recall.core.gas_wal_store import (
    GasWalStore,
    atomic_write_json,
    compute_canonical_hash,
)
from gas_cylinder_recall.cylinder_rrf_merger.contracts import (
    MergedCylinderCandidate,
    MergedRecallOutcome,
)
from gas_cylinder_recall.gas_supply_journal.contracts import (
    JournalExportResult,
    SupplyJournalEntry,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _candidate_to_audit_dict(cand: MergedCylinderCandidate) -> dict[str, object]:
    return {
        "cylinder_id": cand.cylinder_id,
        "depot_code": cand.depot_code,
        "species_code": cand.species_code,
        "purity_code": cand.purity_code,
        "volume_code": cand.volume_code,
        "valve_code": cand.valve_code,
        "sparse_rank": cand.sparse_rank,
        "dense_rank": cand.dense_rank,
        "rrf_base_score": cand.rrf_base_score,
        "ips_debiased_score": cand.ips_debiased_score,
        "calibrated_prob": cand.calibrated_prob,
        "deliverable": cand.deliverable,
        "reason_codes": list(cand.reason_codes),
        "overlap_flags": list(cand.overlap_flags),
    }


def build_journal_entry(outcome: MergedRecallOutcome, recorded_at: str | None = None) -> SupplyJournalEntry:
    """Transform MergedRecallOutcome into SupplyJournalEntry with conservation verification."""
    deliverable_dicts = tuple(_candidate_to_audit_dict(c) for c in outcome.deliverable_pool)
    blocked_dicts = tuple(_candidate_to_audit_dict(c) for c in outcome.blocked_intercepts)
    deliverable_cnt = len(deliverable_dicts)
    blocked_cnt = len(blocked_dicts)
    # Deferred overflow cylinders stay compliant (never hazmat-blocked); the ledger
    # reconciles them as a compact sorted ID set plus digest instead of per-bottle rows.
    overflow_ids = tuple(sorted(c.cylinder_id for c in outcome.overflow_deferred))
    overflow_cnt = len(overflow_ids)
    conservation_ok = outcome.total_candidates_evaluated == (
        deliverable_cnt + blocked_cnt + overflow_cnt
    )
    entry_id = f"JRN-{outcome.query_id}-{uuid.uuid4().hex[:10]}"

    return SupplyJournalEntry(
        entry_id=entry_id,
        query_id=outcome.query_id,
        config_hash=outcome.config_hash,
        rule_version=outcome.rule_version,
        status_code=outcome.status_code,
        total_evaluated=outcome.total_candidates_evaluated,
        deliverable_count=deliverable_cnt,
        blocked_count=blocked_cnt,
        ood_rejected=outcome.ood_rejected,
        free_energy=outcome.free_energy,
        ndcg_at_k=outcome.ndcg_at_k,
        deliverable_cylinders=deliverable_dicts,
        blocked_cylinders=blocked_dicts,
        conservation_ok=conservation_ok,
        recorded_at=recorded_at or _utc_now_iso(),
        overflow_count=overflow_cnt,
        overflow_cylinder_ids=overflow_ids,
        overflow_digest=compute_canonical_hash(list(overflow_ids)),
    )


def build_overflow_segments(outcome: MergedRecallOutcome, recorded_at: str) -> tuple[dict[str, object], ...]:
    """Group deferred overflow cylinder IDs by depot for rollup aggregation."""
    by_depot: dict[str, set[str]] = {}
    for cand in outcome.overflow_deferred:
        by_depot.setdefault(cand.depot_code, set()).add(cand.cylinder_id)
    return tuple(
        {
            "depot_code": depot,
            "config_hash": outcome.config_hash,
            "bucket_day": recorded_at[:10],
            "cylinder_ids": sorted(ids),
            "query_id": outcome.query_id,
            "recorded_at": recorded_at,
        }
        for depot, ids in sorted(by_depot.items())
    )


class SupplyJournalLedger:
    """WAL-backed supply ledger and atomic JSON snapshot exporter."""

    def __init__(self, store: GasWalStore) -> None:
        self._store = store

    def record(self, outcome: MergedRecallOutcome) -> SupplyJournalEntry:
        """Persist journal entry and depot overflow rollups to SQLite WAL atomically."""
        recorded_at = _utc_now_iso()
        entry = build_journal_entry(outcome, recorded_at=recorded_at)
        segments = build_overflow_segments(outcome, recorded_at)
        self._store.append_journal_entry(entry.to_dict(), overflow_segments=segments)
        return entry

    def recent_entries(self, limit: int = 20) -> list[dict[str, object]]:
        """Query recent journal entries from SQLite WAL."""
        return self._store.fetch_recent_journal(limit=limit)

    def overflow_rollups(
        self,
        depot_code: str | None = None,
        config_hash: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, object]]:
        """Query aggregated per-depot overflow rollup buckets for audits."""
        return self._store.fetch_overflow_rollup(
            depot_code=depot_code,
            config_hash=config_hash,
            limit=limit,
        )

    def export_atomic_snapshot(
        self,
        output_path: Path | str,
        entries: Iterable[dict[str, object]],
        active_config_hash: str,
        active_rule_version: int,
        overflow_rollups: Iterable[dict[str, object]] = (),
    ) -> JournalExportResult:
        """Write consolidated supply & embargo intercept ledger atomically to JSON."""
        entry_list = list(entries)
        rollup_list = list(overflow_rollups)
        total_deliverable = sum(int(e.get("deliverable_count", 0)) for e in entry_list)
        total_blocked = sum(int(e.get("blocked_count", 0)) for e in entry_list)
        total_overflow = sum(int(e.get("overflow_count", 0)) for e in entry_list)
        total_ood = sum(1 for e in entry_list if bool(e.get("ood_rejected", False)))

        snapshot_payload = {
            "schema_version": "1.0",
            "exported_at": _utc_now_iso(),
            "active_config_hash": active_config_hash,
            "active_rule_version": active_rule_version,
            "summary": {
                "entry_count": len(entry_list),
                "total_deliverable": total_deliverable,
                "total_blocked": total_blocked,
                "total_overflow": total_overflow,
                "total_ood_rejected": total_ood,
                "overflow_rollup_count": len(rollup_list),
            },
            "entries": entry_list,
            "overflow_rollups": rollup_list,
        }
        dest = atomic_write_json(output_path, snapshot_payload)
        digest = compute_canonical_hash(snapshot_payload)
        return JournalExportResult(
            output_path=str(dest),
            entry_count=len(entry_list),
            active_config_hash=active_config_hash,
            active_rule_version=active_rule_version,
            export_sha256=digest,
            summary_stats={
                "entry_count": len(entry_list),
                "total_deliverable": total_deliverable,
                "total_blocked": total_blocked,
                "total_overflow": total_overflow,
                "total_ood_rejected": total_ood,
                "overflow_rollup_count": len(rollup_list),
            },
        )

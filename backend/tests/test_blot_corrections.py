"""End-to-end domain checks for optical-reading corrections and grouping invalidation.

Runs against tests.fakedb.FakeConn because the offline environment has no PostgreSQL
server. The domain modules themselves are the production code, unchanged for tests.
"""
import os

os.environ.setdefault("DATABASE_URL", "postgresql://test")
os.environ.setdefault("REDIS_URL", "redis://test")
os.environ.setdefault("PROJECT_ID", "wangxu-test")
os.environ.setdefault("JWT_SECRET", "x" * 48)

import pytest
from psycopg.types.json import Jsonb
from pydantic import ValidationError

from core import jobs as jobs_api
from core.errors import DomainError
from domain import bench_batches, bench_handoffs, bench_jobs, blot_corrections, clearance_cards
from domain.contracts import BatchInput, BlotCorrectionInput, HandoffInput, SpecimenInput
from domain.seed import PENS
from domain.tasks import run as run_task
from tests.fakedb import FakeConn


def correction(**over):
    body = dict(density=.30, tint_angle=30.0, spread_mm=2.0, edge_mm=9.0)
    body.update(over)
    return BlotCorrectionInput(**body)


def seed_world(conn):
    conn.tables["users"] = [
        {"id": 1, "username": "admin", "password": "x", "role": "admin", "active": True},
        {"id": 2, "username": "operator", "password": "x", "role": "operator", "active": True},
        {"id": 3, "username": "viewer", "password": "x", "role": "viewer", "active": True},
    ]
    conn.tables["rinse_benches"] = [
        {"code": "BENCH-V", "sac_era": "vintage", "rack_capacity": 3},
        {"code": "BENCH-M", "sac_era": "modern", "rack_capacity": 4},
    ]
    for idx, (era, ink, density, angle, spread, edge) in enumerate(PENS, 1):
        code = f"PEN-{idx:02}"
        conn.tables["repair_pens"].append(
            {"code": code, "owner_lot": "INKBANK-B4", "sac_era": era, "ink_family": ink}
        )
        conn.tables["ink_speckles"].append(
            {"code": f"SPOT-{idx:02}", "pen": code, "scan_ref": f"INKLOG-{idx:02}.csv",
             "density": density, "tint_angle": angle, "spread_mm": spread, "edge_mm": edge}
        )
        if idx != 5:
            conn.tables["residue_seals"].append(
                {"pen": code, "bag_ref": f"BAG-{idx:02}", "sealed_by": "operator"}
            )


def start_and_finish_cluster(conn, k=2):
    queued = bench_jobs.submit(conn, k)
    job_id = queued["id"]
    result = run_task(conn, "cluster_pen_blot_queue", {"clusters": k})
    conn.execute(
        "UPDATE jobs SET status='succeeded', result=%s, completed_at=now() WHERE id=%s",
        (Jsonb(result), job_id),
    )
    return job_id, result


def spot(conn, code):
    return next(r for r in conn.tables["ink_speckles"] if r["code"] == code)


def job(conn, job_id):
    return next(r for r in conn.tables["jobs"] if r["id"] == job_id)


def open_vintage_batch(conn, code, job_id, speckles=("SPOT-01", "SPOT-02")):
    return bench_batches.open_batch(
        conn,
        BatchInput(code=code, bench="BENCH-V", cluster_job=job_id, speckles=list(speckles)),
        "operator",
    )


def test_correction_before_any_fit_leaves_no_jobs_touched():
    conn = FakeConn()
    seed_world(conn)

    out = blot_corrections.correct(conn, "PEN-04", correction(density=.28), "operator")
    assert out["speckle"]["density"] == .28
    assert out["correction"]["old_density"] == .34
    assert conn.tables["jobs"] == []
    assert spot(conn, "SPOT-04")["density"] == .28


def test_correction_voids_every_fit_that_consumed_the_reading():
    conn = FakeConn()
    seed_world(conn)
    job1, _ = start_and_finish_cluster(conn)
    job2, _ = start_and_finish_cluster(conn)
    assert job(conn, job1)["status"] == "succeeded"

    blot_corrections.correct(conn, "PEN-04", correction(), "operator")

    for job_id in (job1, job2):
        row = job(conn, job_id)
        assert row["status"] == "invalidated"
        assert "SPOT-04" in row["error"]
        assert row["invalidated_at"] is not None

    # A rerun over the corrected readings is allowed to succeed again.
    job3, result = start_and_finish_cluster(conn)
    assert job(conn, job3)["status"] == "succeeded"
    assert result["samples"] == 9

    # The voided grouping cannot plan a rinse, even for a different pen's spot.
    with pytest.raises(DomainError) as exc:
        bench_batches.open_batch(
            conn, BatchInput(code="BATCH-X", bench="BENCH-M", cluster_job=job1,
                             speckles=["SPOT-07", "SPOT-09"]),
            "operator",
        )
    assert exc.value.status == 409
    assert "void" in exc.value.detail and "SPOT-04" in exc.value.detail


def test_racking_wins_the_race_then_correction_is_rejected_and_retest_keeps_original():
    conn = FakeConn()
    seed_world(conn)
    job1, _ = start_and_finish_cluster(conn)

    # Racking for PEN-01 lands first.
    open_vintage_batch(conn, "BATCH-1", job1)
    assert any(m["speckle"] == "SPOT-01" for m in conn.tables["rinse_members"])

    # A correction arriving afterwards is rejected; the original reading survives.
    with pytest.raises(DomainError) as exc:
        blot_corrections.correct(conn, "PEN-01", correction(), "operator")
    assert exc.value.status == 409
    assert "already holds a rack position" in exc.value.detail
    assert spot(conn, "SPOT-01")["density"] == .35
    assert not any(c["pen"] == "PEN-01" for c in conn.tables["blot_corrections"])

    # Retest thresholds still derive from the original 0.35 reading:
    # min(0.08, 0.35 * 0.25) = 0.08, so 0.08 clears and 0.081 is a redo.
    card = clearance_cards.check(
        conn, "BATCH-1", "SPOT-01", SpecimenInput(card_ref="CARD-1", residual_density=.08), "operator",
    )
    assert card["result"] == "clear"
    redo = clearance_cards.check(
        conn, "BATCH-1", "SPOT-01", SpecimenInput(card_ref="CARD-2", residual_density=.081), "operator",
    )
    assert redo["result"] == "redo"


def test_opened_rack_keeps_going_while_unaffected_groups_still_rack():
    conn = FakeConn()
    seed_world(conn)
    job1, _ = start_and_finish_cluster(conn)
    open_vintage_batch(conn, "BATCH-1", job1)

    # Correction on an unracked pen voids the fit behind the already opened rack.
    blot_corrections.correct(conn, "PEN-03", correction(), "operator")
    assert job(conn, job1)["status"] == "invalidated"

    # No new batch may be planned from the voided fit.
    with pytest.raises(DomainError):
        bench_batches.open_batch(
            conn, BatchInput(code="BATCH-BAD", bench="BENCH-M", cluster_job=job1,
                             speckles=["SPOT-07", "SPOT-09"]),
            "operator",
        )

    # The opened rack still takes witness cards and can be handed off.
    clearance_cards.check(
        conn, "BATCH-1", "SPOT-01", SpecimenInput(card_ref="CARD-1", residual_density=.02), "operator",
    )
    clearance_cards.check(
        conn, "BATCH-1", "SPOT-02", SpecimenInput(card_ref="CARD-2", residual_density=.03), "operator",
    )
    handoff = bench_handoffs.close(
        conn, "BATCH-1", HandoffInput(witness_ref="WIT-1"), "admin",
    )
    assert handoff["batch"] == "BATCH-1"
    with pytest.raises(DomainError, match="sealed"):
        clearance_cards.check(
            conn, "BATCH-1", "SPOT-01", SpecimenInput(card_ref="CARD-3", residual_density=.01), "operator",
        )

    # A rerun produces a clean fit and an unaffected modern group can still be racked.
    job2, _ = start_and_finish_cluster(conn)
    batch2 = bench_batches.open_batch(
        conn, BatchInput(code="BATCH-2", bench="BENCH-M", cluster_job=job2,
                         speckles=["SPOT-07", "SPOT-09"]),
        "operator",
    )
    assert batch2["cluster_job"] == job2


def test_queued_fit_runs_after_correction_and_uses_the_new_reading():
    conn = FakeConn()
    seed_world(conn)
    queued = bench_jobs.submit(conn, 2)
    job_id = queued["id"]

    # Correction lands before the worker picks the job up: nothing to invalidate yet.
    blot_corrections.correct(conn, "PEN-04", correction(density=.27, tint_angle=29.0), "operator")
    assert job(conn, job_id)["status"] == "queued"

    result = run_task(conn, "cluster_pen_blot_queue", {"clusters": 2})
    conn.execute(
        "UPDATE jobs SET status='succeeded', result=%s, completed_at=now() WHERE id=%s",
        (Jsonb(result), job_id),
    )
    assert job(conn, job_id)["status"] == "succeeded"
    trained = {s for group in result["groups"] for s in group["speckles"]}
    assert "SPOT-04" in trained
    # The training hash reflects the corrected value, not the original 0.34.
    assert spot(conn, "SPOT-04")["density"] == .27


def test_correction_history_and_unknown_pen():
    conn = FakeConn()
    seed_world(conn)
    blot_corrections.correct(conn, "PEN-04", correction(density=.27), "operator")
    blot_corrections.correct(conn, "PEN-04", correction(density=.26), "operator")

    rows = blot_corrections.history(conn, "PEN-04")
    assert [r["new_density"] for r in rows] == [.26, .27]
    assert {r["old_density"] for r in rows} == {.34, .27}
    assert len(blot_corrections.history(conn)) == 2
    with pytest.raises(DomainError) as exc:
        blot_corrections.history(conn, "PEN-99")
    assert exc.value.status == 404


def test_job_api_surfaces_invalidation_fields():
    assert "invalidated_at" in jobs_api.JOB_FIELDS
    conn = FakeConn()
    seed_world(conn)
    job_id, _ = start_and_finish_cluster(conn)
    blot_corrections.correct(conn, "PEN-04", correction(), "operator")
    row = conn.execute(
        f"SELECT {jobs_api.JOB_FIELDS} FROM jobs WHERE id=%s", (job_id,),
    ).fetchone()
    assert row["status"] == "invalidated" and row["error"] and row["invalidated_at"]


def test_correction_contract_bounds():
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=0, tint_angle=10, spread_mm=1, edge_mm=1)
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=4, tint_angle=10, spread_mm=1, edge_mm=1)
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=.3, tint_angle=400, spread_mm=1, edge_mm=1)
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=.3, tint_angle=10, spread_mm=0, edge_mm=1)
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=.3, tint_angle=10, spread_mm=1, edge_mm=-1)
    # Extra fields are forbidden, matching the other input contracts.
    with pytest.raises(ValidationError):
        BlotCorrectionInput(density=.3, tint_angle=10, spread_mm=1, edge_mm=1, scan_ref="X")

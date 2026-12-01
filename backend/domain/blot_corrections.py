"""Correct optical-bench misreads and void every grouping fit that consumed them."""
from core.errors import DomainError
from domain.repair_intake import pen

CLUSTER_KIND = "cluster_pen_blot_queue"


def _using_speckle(task, speckle):
    if not task.get("result"):
        return False
    return any(speckle in group["speckles"] for group in task["result"].get("groups", ()))


def invalidate_fits(conn, speckle, reason):
    """Mark every succeeded grouping whose training data contained this spot."""
    tasks = conn.execute(
        "SELECT id,status,result FROM jobs WHERE kind=%s ORDER BY id",
        (CLUSTER_KIND,),
    ).fetchall()
    for task in tasks:
        if task["status"] == "succeeded" and _using_speckle(task, speckle):
            conn.execute(
                "UPDATE jobs SET status='invalidated', error=%s, invalidated_at=now() WHERE id=%s",
                (reason, task["id"]),
            )


def correct(conn, code, body, actor):
    """Apply a corrected optical reading when the pen's spot has never reached a rack."""
    item = pen(conn, code, lock=True)
    spot = conn.execute(
        "SELECT * FROM ink_speckles WHERE pen=%s FOR UPDATE", (code,),
    ).fetchone()
    if spot is None:
        raise DomainError(404, "Optical blot scan not found for this repair pen")
    if conn.execute("SELECT 1 FROM rinse_members WHERE speckle=%s LIMIT 1", (spot["code"],)).fetchone():
        raise DomainError(
            409,
            "Correction rejected: this pen already holds a rack position; the retest keeps the original reading",
        )
    reason = (
        f"Voided by corrected optical reading for {spot['code']} (pen {code}); "
        "rerun the blot grouping before racking"
    )
    invalidate_fits(conn, spot["code"], reason)
    correction = conn.execute(
        """
        INSERT INTO blot_corrections(
            speckle,pen,old_density,old_tint_angle,old_spread_mm,old_edge_mm,
            new_density,new_tint_angle,new_spread_mm,new_edge_mm,corrected_by
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *
        """,
        (
            spot["code"], code, spot["density"], spot["tint_angle"], spot["spread_mm"], spot["edge_mm"],
            body.density, body.tint_angle, body.spread_mm, body.edge_mm, actor,
        ),
    ).fetchone()
    updated = conn.execute(
        """
        UPDATE ink_speckles SET density=%s,tint_angle=%s,spread_mm=%s,edge_mm=%s
        WHERE code=%s RETURNING *
        """,
        (body.density, body.tint_angle, body.spread_mm, body.edge_mm, spot["code"]),
    ).fetchone()
    return {"correction": correction, "speckle": updated, "pen": item["code"]}


def history(conn, code=None):
    if code:
        pen(conn, code)
        return conn.execute(
            "SELECT * FROM blot_corrections WHERE pen=%s ORDER BY id DESC LIMIT 100", (code,),
        ).fetchall()
    return conn.execute("SELECT * FROM blot_corrections ORDER BY id DESC LIMIT 100").fetchall()

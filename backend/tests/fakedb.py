"""In-memory stand-in for the psycopg connection, covering the SQL the domain emits.

No database server is available in the offline test environment. The fake dispatches on
stable SQL fragments and fails loudly on an unknown statement so a query change cannot
silently bypass the tests. Rows are plain dicts, matching psycopg's dict_row factory.
"""
from contextlib import contextmanager
from datetime import datetime, timezone

from psycopg.types.json import Jsonb


class Result:
    def __init__(self, rows):
        self._rows = rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


class Cursor:
    def __init__(self, db):
        self._db = db

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def executemany(self, sql, seq):
        norm = " ".join(sql.split())
        if "INSERT INTO rinse_members" in norm:
            for batch, speckle, position in seq:
                self._db.tables["rinse_members"].append(
                    {"batch": batch, "speckle": speckle, "rack_position": position}
                )
            return
        raise AssertionError(f"Unknown cursor.executemany SQL: {norm}")


class FakeConn:
    def __init__(self):
        self.tables = {
            "users": [], "repair_pens": [], "ink_speckles": [], "residue_seals": [],
            "rinse_benches": [], "rinse_batches": [], "rinse_members": [],
            "rinse_specimens": [], "bench_handoffs": [], "jobs": [], "blot_corrections": [],
        }
        self._ident = {name: 0 for name in self.tables}
        self._rules = self._build_rules()

    def transaction(self):
        @contextmanager
        def scope():
            yield self
        return scope()

    def cursor(self):
        return Cursor(self)

    def _next_id(self, table):
        self._ident[table] += 1
        return self._ident[table]

    def execute(self, sql, params=None):
        norm = " ".join(sql.split())
        for fragment, handler in self._rules:
            if fragment in norm:
                return handler(norm, params or ())
        raise AssertionError(f"Unknown SQL: {norm}")

    def _build_rules(self):
        t = self.tables

        def h_pen(_sql, p):
            return Result([dict(row) for row in t["repair_pens"] if row["code"] == p[0]])

        def h_spot_by_pen(_sql, p):
            return Result([dict(row) for row in t["ink_speckles"] if row["pen"] == p[0]])

        def h_member_exists(_sql, p):
            found = any(m["speckle"] == p[0] for m in t["rinse_members"])
            return Result([{"1": 1}] if found else [])

        def h_jobs_by_kind(_sql, p):
            return Result([dict(row) for row in t["jobs"] if row["kind"] == p[0]])

        def h_job_by_id(_sql, p):
            return Result([dict(row) for row in t["jobs"] if row["id"] == p[0]])

        def h_job_invalidate(_sql, p):
            error, job_id = p
            for row in t["jobs"]:
                if row["id"] == job_id:
                    row["status"] = "invalidated"
                    row["error"] = error
                    row["invalidated_at"] = datetime.now(timezone.utc)
            return Result([])

        def h_job_finish(sql, p):
            if "status='succeeded'" in sql:
                result, job_id = p
                if isinstance(result, Jsonb):
                    result = result.obj
                for row in t["jobs"]:
                    if row["id"] == job_id:
                        row["status"] = "succeeded"
                        row["result"] = result
                        row["completed_at"] = datetime.now(timezone.utc)
            else:
                error, job_id = p
                for row in t["jobs"]:
                    if row["id"] == job_id:
                        row["status"] = "failed"
                        row["error"] = error
            return Result([])

        def h_job_enqueue(_sql, p):
            job = {"id": self._next_id("jobs"), "kind": p[0], "payload": p[1],
                   "status": "queued", "result": None, "error": None, "invalidated_at": None,
                   "created_at": datetime.now(timezone.utc), "completed_at": None}
            t["jobs"].append(job)
            return Result([{"id": job["id"], "kind": job["kind"], "status": job["status"]}])

        def h_correction_insert(_sql, p):
            row = dict(zip(
                ("speckle", "pen", "old_density", "old_tint_angle", "old_spread_mm", "old_edge_mm",
                 "new_density", "new_tint_angle", "new_spread_mm", "new_edge_mm", "corrected_by"), p,
            ))
            row["id"] = self._next_id("blot_corrections")
            row["corrected_at"] = datetime.now(timezone.utc)
            t["blot_corrections"].append(row)
            return Result([dict(row)])

        def h_correction_history(sql, p):
            rows = [dict(r) for r in t["blot_corrections"]]
            if "WHERE pen=" in sql:
                rows = [r for r in rows if r["pen"] == p[0]]
            rows.sort(key=lambda r: r["id"], reverse=True)
            return Result(rows[:100])

        def h_spot_update(_sql, p):
            density, angle, spread, edge, code = p
            for row in t["ink_speckles"]:
                if row["code"] == code:
                    row.update(density=density, tint_angle=angle, spread_mm=spread, edge_mm=edge)
                    return Result([dict(row)])
            return Result([])

        def h_bench(_sql, p):
            return Result([dict(r) for r in t["rinse_benches"] if r["code"] == p[0]])

        def h_bench_busy(_sql, p):
            handed = {h["batch"] for h in t["bench_handoffs"]}
            busy = any(b["bench"] == p[0] and b["code"] not in handed for b in t["rinse_batches"])
            return Result([{"1": 1}] if busy else [])

        def h_validate(_sql, p):
            wanted = set(p[0])
            seals = {r["pen"]: r["bag_ref"] for r in t["residue_seals"]}
            rows = []
            for spot in t["ink_speckles"]:
                if spot["code"] not in wanted:
                    continue
                pen = next(r for r in t["repair_pens"] if r["code"] == spot["pen"])
                rows.append({"code": pen["code"], "sac_era": pen["sac_era"],
                             "ink_family": pen["ink_family"], "bag_ref": seals.get(pen["code"]),
                             "speckle": spot["code"]})
            rows.sort(key=lambda r: r["code"])
            return Result(rows)

        def h_batch_insert(_sql, p):
            row = dict(zip(("code", "bench", "cluster_job", "cluster_rank", "enrolled_by"), p))
            t["rinse_batches"].append(row)
            return Result([dict(row)])

        def h_batch_get(_sql, p):
            return Result([dict(r) for r in t["rinse_batches"] if r["code"] == p[0]])

        def h_handoff_exists(_sql, p):
            return Result([{"1": 1}] if any(h["batch"] == p[0] for h in t["bench_handoffs"]) else [])

        def h_specimen_member(_sql, p):
            speckle, batch = p
            if not any(m["speckle"] == speckle and m["batch"] == batch for m in t["rinse_members"]):
                return Result([])
            spot = next(r for r in t["ink_speckles"] if r["code"] == speckle)
            return Result([{"density": spot["density"]}])

        def h_specimen_insert(_sql, p):
            speckle, card_ref, density, result, checked_by = p
            row = {"id": self._next_id("rinse_specimens"), "speckle": speckle, "card_ref": card_ref,
                   "density": density, "result": result, "checked_by": checked_by}
            t["rinse_specimens"].append(row)
            return Result([dict(row)])

        def h_latest_cards(_sql, p):
            out = []
            for member in sorted((m for m in t["rinse_members"] if m["batch"] == p[0]),
                                 key=lambda m: m["rack_position"]):
                cards = [c for c in t["rinse_specimens"] if c["speckle"] == member["speckle"]]
                latest = max(cards, key=lambda c: c["id"]) if cards else None
                out.append({**member, "card_ref": latest and latest["card_ref"],
                            "density": latest and latest["density"],
                            "result": latest and latest["result"],
                            "checked_by": latest and latest["checked_by"]})
            return Result(out)

        def h_handoff_insert(_sql, p):
            batch, signed_by, witness_ref = p
            row = {"batch": batch, "signed_by": signed_by, "witness_ref": witness_ref,
                   "signed_at": datetime.now(timezone.utc)}
            t["bench_handoffs"].append(row)
            return Result([dict(row)])

        def h_handoff_for_batch(_sql, p):
            return Result([dict(h) for h in t["bench_handoffs"] if h["batch"] == p[0]])

        def h_pending(_sql, _p):
            racked = {m["speckle"] for m in t["rinse_members"]}
            rows = []
            for spot in t["ink_speckles"]:
                if spot["code"] in racked:
                    continue
                pen = next(r for r in t["repair_pens"] if r["code"] == spot["pen"])
                rows.append({**spot, "sac_era": pen["sac_era"], "ink_family": pen["ink_family"]})
            rows.sort(key=lambda r: r["code"])
            return Result(rows[:300])

        return [
            ("INSERT INTO jobs", h_job_enqueue),
            ("UPDATE jobs SET status='invalidated'", h_job_invalidate),
            ("UPDATE jobs SET status='succeeded'", h_job_finish),
            ("UPDATE jobs SET status='failed'", h_job_finish),
            ("FROM jobs WHERE kind=", h_jobs_by_kind),
            ("FROM jobs WHERE id=", h_job_by_id),
            ("INSERT INTO blot_corrections", h_correction_insert),
            ("FROM blot_corrections", h_correction_history),
            ("UPDATE ink_speckles SET", h_spot_update),
            ("WHERE NOT EXISTS(SELECT 1 FROM rinse_members", h_pending),
            ("FROM ink_speckles WHERE pen=", h_spot_by_pen),
            ("FROM rinse_members WHERE speckle=", h_member_exists),
            ("FROM rinse_benches WHERE code=", h_bench),
            ("FROM rinse_batches b LEFT JOIN bench_handoffs", h_bench_busy),
            ("WHERE s.code=ANY", h_validate),
            ("INSERT INTO rinse_batches", h_batch_insert),
            ("FROM rinse_batches WHERE code=", h_batch_get),
            ("FROM bench_handoffs WHERE batch=", h_handoff_exists),
            ("FROM rinse_members m JOIN ink_speckles s", h_specimen_member),
            ("INSERT INTO rinse_specimens", h_specimen_insert),
            ("FROM rinse_members m LEFT JOIN LATERAL", h_latest_cards),
            ("INSERT INTO bench_handoffs", h_handoff_insert),
            ("FROM bench_handoffs WHERE batch=", h_handoff_for_batch),
            ("FROM repair_pens WHERE code=", h_pen),
        ]

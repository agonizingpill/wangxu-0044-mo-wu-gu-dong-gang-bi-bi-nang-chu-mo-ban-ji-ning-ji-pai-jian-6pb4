-- 光学台抄读更正：拟合作业作废与更正留痕
ALTER TABLE jobs ADD COLUMN invalidated_at timestamptz;
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('queued', 'succeeded', 'failed', 'invalidated'));

CREATE TABLE blot_corrections (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    speckle text NOT NULL REFERENCES ink_speckles(code),
    pen text NOT NULL REFERENCES repair_pens(code),
    old_density numeric(6,4) NOT NULL,
    old_tint_angle numeric(7,3) NOT NULL,
    old_spread_mm numeric(6,3) NOT NULL,
    old_edge_mm numeric(6,3) NOT NULL,
    new_density numeric(6,4) NOT NULL CHECK(new_density BETWEEN 0.05 AND 3),
    new_tint_angle numeric(7,3) NOT NULL CHECK(new_tint_angle BETWEEN 0 AND 360),
    new_spread_mm numeric(6,3) NOT NULL CHECK(new_spread_mm > 0),
    new_edge_mm numeric(6,3) NOT NULL CHECK(new_edge_mm > 0),
    corrected_by text NOT NULL REFERENCES users(username),
    corrected_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX blot_corrections_pen_idx ON blot_corrections(pen, id);

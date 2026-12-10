-- 旧账归档/回装能力迁移（幂等，可重复执行）。
-- 新库由 01_schema.sql 直接建表；已存在的库通过本脚本补齐归档设施。

CREATE TABLE IF NOT EXISTS ledger_archive_summary (
    space_id          TEXT PRIMARY KEY,
    archived_rows     BIGINT NOT NULL DEFAULT 0 CHECK (archived_rows >= 0),
    used_amount       BIGINT NOT NULL DEFAULT 0 CHECK (used_amount >= 0),
    reserved_amount   BIGINT NOT NULL DEFAULT 0 CHECK (reserved_amount >= 0),
    max_seq           BIGINT NOT NULL DEFAULT 0,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS request_tombstone (
    seq          BIGINT PRIMARY KEY,
    request_no   TEXT NOT NULL UNIQUE,
    space_id     TEXT NOT NULL,
    session_id   TEXT NOT NULL,
    action       TEXT NOT NULL,
    amount       BIGINT NOT NULL,
    lock_amount  BIGINT,
    queue_name   TEXT NOT NULL,
    status       TEXT NOT NULL,
    reason       TEXT,
    archive_id   BIGINT,
    archived_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_tombstone_reqno ON request_tombstone (request_no);

CREATE TABLE IF NOT EXISTS archive_operations (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind           TEXT NOT NULL CHECK (kind IN ('trim', 'restore')),
    cutoff_seq     BIGINT,
    file_name      TEXT,
    rows_exported  BIGINT NOT NULL DEFAULT 0,
    rows_restored  BIGINT NOT NULL DEFAULT 0,
    detail         TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

DROP TRIGGER IF EXISTS trg_archive_summary_updated ON ledger_archive_summary;
CREATE TRIGGER trg_archive_summary_updated BEFORE UPDATE ON ledger_archive_summary
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

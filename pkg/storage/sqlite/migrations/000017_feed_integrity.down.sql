-- A downgrade cannot represent duplicate IDs across projects: the INSERT
-- intentionally fails rather than silently dropping evidence.
ALTER TABLE feed_evidence RENAME TO feed_evidence_scoped;
CREATE TABLE feed_evidence (
    evidence_id TEXT NOT NULL,
    project TEXT NOT NULL,
    version TEXT NOT NULL DEFAULT '1',
    sha256 TEXT NOT NULL,
    selector TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    content TEXT NOT NULL,
    PRIMARY KEY (evidence_id, version)
);
INSERT INTO feed_evidence SELECT * FROM feed_evidence_scoped;
DROP TABLE feed_evidence_scoped;
DROP TABLE feed_projects;
DROP TABLE feed_metadata;
-- Rebuild rather than DROP COLUMN (older SQLCipher SQLite versions).
ALTER TABLE feed_audit RENAME TO feed_audit_with_request_id;
CREATE TABLE feed_audit (
    audit_id TEXT NOT NULL PRIMARY KEY,
    operation TEXT NOT NULL,
    principal TEXT NOT NULL,
    project TEXT NOT NULL,
    event_id TEXT NOT NULL DEFAULT '',
    outcome TEXT NOT NULL,
    error_code TEXT NOT NULL DEFAULT '',
    recorded_at TEXT NOT NULL
);
INSERT INTO feed_audit SELECT audit_id,operation,principal,project,event_id,outcome,error_code,recorded_at FROM feed_audit_with_request_id;
DROP TABLE feed_audit_with_request_id;

-- Main sink table for Wikimedia recent changes ingested through NiFi.
-- `rcid` is used as the natural id for UPSERT semantics.
CREATE TABLE IF NOT EXISTS wiki_recent_changes (
    rcid BIGINT PRIMARY KEY,
    pageid BIGINT,
    revid BIGINT,
    old_revid BIGINT,
    type TEXT,
    title TEXT NOT NULL,
    namespace INTEGER,
    user_name TEXT,
    comment TEXT,
    change_ts TIMESTAMPTZ,
    oldlen INTEGER,
    newlen INTEGER,
    is_bot BOOLEAN NOT NULL DEFAULT FALSE,
    is_minor BOOLEAN NOT NULL DEFAULT FALSE,
    parsed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw TEXT NOT NULL
);

-- Query accelerator for recent-first reads.
CREATE INDEX IF NOT EXISTS idx_wiki_recent_changes_change_ts
    ON wiki_recent_changes (change_ts DESC);

-- Query accelerator for per-user inspection.
CREATE INDEX IF NOT EXISTS idx_wiki_recent_changes_user_name
    ON wiki_recent_changes (user_name);

-- Query accelerator for page/title lookups.
CREATE INDEX IF NOT EXISTS idx_wiki_recent_changes_title
    ON wiki_recent_changes (title);

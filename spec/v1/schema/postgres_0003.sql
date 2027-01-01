-- JobLoom v1, revision 0003 (additive). Render only known identifiers, bind values.
-- Applies on top of revision 0002. Do not edit revisions 0001 or 0002 in place.

CREATE TABLE IF NOT EXISTS jobloom_configs (
    scope_type         TEXT NOT NULL,
    scope_id           TEXT NOT NULL,
    namespace          TEXT NOT NULL DEFAULT 'runtime',
    config_json        JSONB NOT NULL DEFAULT '{}'::jsonb,
    revision           BIGINT NOT NULL DEFAULT 1,
    updated_by         TEXT,
    updated_at         TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_type, scope_id, namespace),
    CHECK (scope_type IN ('global', 'service', 'queue', 'worker')),
    CHECK (scope_id <> ''),
    CHECK (namespace <> ''),
    CHECK (revision >= 1),
    CHECK (updated_by IS NULL OR updated_by <> '')
);

CREATE INDEX IF NOT EXISTS idx_jobloom_configs_rev
    ON jobloom_configs (namespace, revision, scope_type, scope_id);

CREATE TABLE IF NOT EXISTS jobloom_config_schemas (
    namespace          TEXT PRIMARY KEY NOT NULL,
    schema_json        JSONB NOT NULL,
    description        TEXT,
    updated_at         TIMESTAMPTZ(3) NOT NULL DEFAULT clock_timestamp(),
    CHECK (namespace <> ''),
    CHECK (description IS NULL OR description <> '')
);

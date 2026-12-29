-- Baseline: aaiclick's internal ClickHouse tables. They live in the internal
-- database ({internal_db}, substituted by the runner), never in the data
-- database that holds user objects.

CREATE TABLE IF NOT EXISTS {internal_db}.operation_log (
    result_table    String,
    operation       String,
    kwargs          Map(String, String),
    sql_template    Nullable(String),
    task_id         Nullable(UUID),
    job_id          Nullable(UUID),
    run_id          Nullable(UUID),
    created_at      DateTime64(3, 'UTC')
) ENGINE = MergeTree()
ORDER BY (result_table, created_at);

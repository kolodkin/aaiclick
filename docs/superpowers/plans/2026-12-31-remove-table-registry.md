# Remove `table_registry` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace `fieldtype` with the classes `Object` and `ObjectScalar`, then drop the SQL `table_registry`.

**Architecture:** The class of a live Object says how it reads. Task refs carry that class and the schema. Reopening by name reads `system.columns`; cleanup finds tables through `table_context_refs` and the `j_<job_id>_` name.

**Tech Stack:** Python, Pydantic, SQLModel, ClickHouse / chdb, SQLite / Postgres.

**Spec:** `docs/superpowers/specs/2026-12-31-remove-table-registry-design.md`

## Global Constraints

- No backward compatibility: no fallback, backfill or deprecated alias.
- Never hand-write a migration: `generate-migration` skill.
- Every behavior change starts from a tagged doc statement (`vmodel` skill).
- Tests run on chdb + SQLite; the known baseline failures stay the only ones.

## Review Focus

- A two-row named scalar as an operand (`[1, 2, 3] * x`): `ValueError`, not six rows. Task 1.
- `{"value": [1, 2]}` and `{"value": 5}`: read back as `[1, 2]` and `5`. Task 1.
- An `ObjectScalar` crossing a task boundary: still `5` downstream. Task 1.
- An expired job whose drop failed: SQL rows stay, retried next sweep. Task 4.
- A job listing with ClickHouse off: task values still listed. Task 3.

---

### Task 1: `Object` and `ObjectScalar`

**Files:** `aaiclick/data/models.py`, `aaiclick/data/object/{object,schema_compute,operators,emit,ingest,literals,join,nearest,url,data_extraction,refs}.py`, `aaiclick/data/object_context/object_context.py`, `aaiclick/orchestration/execution/runner.py`, `aaiclick/orchestration/jobs/queries.py`, `aaiclick/internal_api/task_values.py`, the three `__init__.py`, `aaiclick/testing.py`, examples, example projects, `src/api/schema.ts`
**Test:** `aaiclick/data/object/test_object_scalar.py` (new), `aaiclick/orchestration/test_persistent.py`, every test naming `fieldtype`

**Interfaces (produces):**
- `class ObjectScalar(Object)`; `Object.is_scalar: bool` (property; a `View` is never scalar)
- `create_object(schema, engine=None, name=None, scope=None, *, scalar: bool = False) -> Object`
- `open_object_scalar(name, scope="job", *, job_id=None) -> ObjectScalar`
- `is_dict_schema(columns: Mapping[str, ColumnInfo]) -> bool` in `models.py`: data columns other than `{"value"}`
- `QueryInfo.scalar: bool` in place of `fieldtype`; `OBJECT_SCALAR = "object_scalar"` ref kind

- [x] Doc statements in `docs/user_guide/persistent_objects.md` and `docs/user_guide/object/data_retrieval.md`: open as scalar, more than one row, operand with more than one row
- [x] Failing tests: `test_open_object_reads_rows`, `test_open_object_scalar`, `test_scalar_with_two_rows_raises` (parametrized over `data`, `copy`, `x + 1`, `[1, 2, 3] * x`), `test_scalar_crosses_task_boundary`
- [x] Implement; remove `FIELDTYPE_*`, `Fieldtype`, `ColumnFieldtype`, `with_fieldtype`, `description`, `select_fieldtype`
- [x] Migrate the existing tests, examples, example projects and docs; `npm run gen-types`
- [x] Full suite, `pyright`, `ruff`; commit

### Task 2: refs carry the schema

**Files:** `aaiclick/data/object/refs.py`, `object.py`, `runner.py`
**Interfaces:** `ObjectRef.object_schema: Schema`, `ViewRef.object_schema: Schema`, both required

- [ ] Failing test: a consumer task reads its input after the producer's registry row is deleted
- [ ] Implement; drop `read_table_schema()` from `runner.py`; commit

### Task 3: reopen and list from ClickHouse

**Files:** `aaiclick/data/object_context/object_context.py`, `aaiclick/internal_api/objects.py`, `aaiclick/view_models.py`, `aaiclick/server/{mcp.py,routers/objects.py,skills/aaiclick/SKILL.md}`, `aaiclick/__main__.py`, `aaiclick/cli_renderers.py`, `src/components/ScopeData.tsx`, docs
**Interfaces:** `read_columns(table: str) -> dict[str, ColumnInfo]`; empty when the table is missing

- [ ] Failing tests: a global Object opens after its job expired; a listing with ClickHouse off returns task values only
- [ ] Implement; remove purge by date and Object creation time from every surface; commit

### Task 4: cleanup without the registry

**Files:** `aaiclick/orchestration/background/background_worker.py`, its `conftest.py` and `test_cleanup.py`

- [ ] Failing tests: each row of the spec's cleanup table, with no registry rows seeded
- [ ] Implement; commit

### Task 5: drop the table

**Files:** `aaiclick/orchestration/lifecycle/db_lifecycle.py`, `orch_context.py`, `aaiclick/data/object_context/lifecycle.py`, `aaiclick/testing.py`, `docs/architecture/{data_model,lineage,viewer,blob_storage}.md`

- [ ] Remove `TableRegistry`, `OPLOG_TABLE`, `register_table()`, `read_table_schema()`
- [ ] Generate the migration with the `generate-migration` skill
- [ ] Update the docs; delete this plan and the spec; full suite; commit

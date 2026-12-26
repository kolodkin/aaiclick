Object Export
---

How `data export` reads an object and writes its bytes. Interface and flags:
[user guide](../user_guide/cli.md#export-an-object).

**Implementation**: `aaiclick/internal_api/viewer.py` (the read),
`aaiclick/__main__.py` (format choice and the write)

# Read

`export_object_bytes(ObjectExportRequest)` builds the same guarded `SELECT` as
a viewer query ([Queries name an object, not a table](viewer.md#queries-name-an-object-not-a-table)):
the object is resolved from `(scope, object)`, <!-- req: viewer, export, job name: an export by job name reads the latest run --> `where` passes the filter guard
and the parse-tree scope check, and the statement runs with the read-only
settings. It differs in three ways:

- no `LIMIT` or `OFFSET`, so every row comes back;
- `format` is any ClickHouse format name, checked to be a bare identifier
  before it reaches the SQL;
- `max_execution_time` is `EXPORT_MAX_EXECUTION_TIME` (240 s), not a page's 30 s.

The bytes are ClickHouse's own output (`query_bytes`), so chdb and a
ClickHouse server behave the same.

A [task-value](viewer.md#task-values) address runs no SQL: the stored JSON
text is returned, whatever the format.

# Raw mode

`format="raw"` is aaiclick's, not ClickHouse's. The projected columns must be
exactly one of type `String`, checked against the object's schema before any
read. One `RawBLOB` query then carries the row count ahead of the cell:

```sql
SELECT concat(toString(count()), '\n', any(col)) FROM (<select> LIMIT 2)
```

The reply is split at the first newline: a count other than `1` is an
`Invalid` error, the rest is the cell, byte for byte. One query, so the check
and the bytes cannot disagree; `LIMIT 2` bounds the scan of a wrong-shaped
object.

# Write

The CLI picks the format (`--format`, else the `-o` extension through
`format_for_extension`, else raw) and writes the bytes it gets back:

- stdout, or `-o -`: `sys.stdout.buffer`, which is what works under
  `kubectl exec`;
- a regular or missing file: a temporary file beside the target, then
  `os.replace`, so a failed export leaves an existing file untouched; <!-- req: viewer, export, target, failed: a failed export leaves the existing file as it was -->
- a device or pipe: written in place, never replaced.

# Why

**The format follows the command, not the data.** Picking it from the
object's shape would write a different file the day a report gains a row or a
column, with no error, and a table has no one right format to fall back to. So
raw mode fails instead of guessing.

**240 s, not longer.** clickhouse-connect's read timeout is 300 s; a limit
under it means the server's own error arrives before the client gives up.

**The result is held in memory.** `query_bytes` returns one `bytes` value on
both backends. Streaming, and with it REST and UI export, is in
[future plans](future.md).

**CLI only.** Raw bytes do not fit an MCP tool result, and a REST download
has to stream.

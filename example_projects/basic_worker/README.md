Basic Worker
---

A minimal orchestration example that registers a job printing 6 ticks at 0.5-second intervals, then executes it via a worker. Runs in distributed mode on a PostgreSQL server named by `AAICLICK_SQL_URL`; it uses no Object, so it needs no ClickHouse.

```bash
AAICLICK_SQL_URL=postgresql+asyncpg://... ./basic_worker.sh
```

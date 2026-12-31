"""
aaiclick.orchestration.db_lifecycle - Database models for distributed lifecycle tracking.

See docs/architecture/data_model.md — "Table Lifecycle & Cleanup".

DBLifecycleOp, DBLifecycleMessage, and TableContextRef define the data structures
used by OrchLifecycleHandler (in context.py) for distributed table reference counting
and oplog recording.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from enum import Enum, auto
from typing import ClassVar
from uuid import UUID

from sqlalchemy import BigInteger, Column, String, Uuid
from sqlmodel import Field, SQLModel


class DBLifecycleOp(Enum):
    """Operations for the distributed lifecycle handler."""

    INCREF = auto()
    DECREF = auto()
    PIN = auto()
    RELEASE_PINS = auto()
    OPLOG_RECORD = auto()
    FLUSH = auto()
    SHUTDOWN = auto()


@dataclass
class OplogPayload:
    """Payload for OPLOG_RECORD messages."""

    result_table: str
    operation: str
    kwargs: dict[str, str]
    sql: str | None = None
    task_id: UUID | None = None
    job_id: UUID | None = None
    run_id: UUID | None = None


@dataclass
class DBLifecycleMessage:
    """Message passed to handler via queue."""

    op: DBLifecycleOp
    table_name: str = ""
    pin_task_id: UUID | None = None
    oplog: OplogPayload | None = None
    flush_event: asyncio.Event | None = None  # signalled after FLUSH reaches here


class TableContextRef(SQLModel, table=True):
    """Registry of tracked ClickHouse tables.

    Composite PK (table_name, context_id) allows multiple contexts to
    register the same table independently.

    advisory_id is a random 63-bit number used as the pg_advisory_lock key
    that serializes concurrent inserts into the same shared CH table in
    distributed mode.  All rows sharing the same table_name MUST carry the
    same advisory_id; the invariant is enforced in OrchLifecycleHandler's
    INCREF handler, not in the DB schema.
    """

    __tablename__: ClassVar[str] = "table_context_refs"

    table_name: str = Field(sa_column=Column(String, primary_key=True))
    context_id: UUID = Field(sa_column=Column(Uuid, primary_key=True, index=True))
    advisory_id: int = Field(sa_column=Column(BigInteger, nullable=False))


class TablePinRef(SQLModel, table=True):
    """Junction table: which consumer tasks hold a pin on which tables.

    Producer inserts one row per downstream consumer task. Each consumer
    deletes its own rows once it succeeds; a failed attempt keeps them for
    the retry. Table is droppable when no pin_refs AND no run_refs remain.
    """

    __tablename__: ClassVar[str] = "table_pin_refs"

    table_name: str = Field(sa_column=Column(String, primary_key=True))
    task_id: UUID = Field(sa_column=Column(Uuid, primary_key=True))


class TableRunRef(SQLModel, table=True):
    """Junction table: which run_ids hold a reference to which tables.

    incref inserts a row; decref deletes it.  clean_task_run deletes all
    rows for a given run_id (crash recovery).  When no rows remain for a
    table (and no pin in table_context_refs), the background worker drops
    the ClickHouse table.
    """

    __tablename__: ClassVar[str] = "table_run_refs"

    table_name: str = Field(sa_column=Column(String, primary_key=True))
    run_id: UUID = Field(sa_column=Column(Uuid, primary_key=True))

"""
aaiclick.data.object.refs - Task kwarg/result reference schema.

See docs/architecture/orchestration/task_interface.md — "Vocabulary".

Single source of truth for the tagged-dict vocabulary used to serialize
``Task`` kwargs and results. ``Object._serialize_ref()`` produces these
shapes and ``orchestration.execution.runner`` consumes them — and so can a
shim in any language: every tagged dict carries one discriminator key,
``_aaiclick_type``.

The canonical producer API is a family of Pydantic ``BaseModel`` classes
— ``UpstreamRef``, ``GroupResultsRef``, ``CallableRef``, ``ObjectRef``,
``ViewRef``. Construct a model, call ``.to_dict()`` to get the exact
on-wire shape that JSON columns (``tasks.kwargs`` / ``tasks.result``)
store. Consumers classify the raw dict with ``ref_kind()``.

``_aaiclick_type`` is reserved: a dict carrying an unknown value is an
error, never plain data. Untagged JSON values are plain data.

Reference shapes
----------------

**Upstream task result** — ``task_id`` is an int for a committed task, or
a string *handle* naming a sibling ``task`` dict in the same return value::

    {"_aaiclick_type": "upstream", "task_id": <int | handle>}

**Group result aggregation** — results of all tasks in a Group::

    {"_aaiclick_type": "group_results", "group_id": <int | handle>}

**Callable reference** — a ``@task`` wrapper passed as a value::

    {"_aaiclick_type": "callable", "entrypoint": "mod.fn"}

**Persistent / ephemeral Object** — a materialized ClickHouse table.
``object_schema`` is the serialized ``Schema`` the consumer reads it with;
``persistent`` is omitted (and defaults False) for ephemeral tables::

    {"_aaiclick_type": "object", "table": "p_foo", "object_schema": {...}, "persistent": true}
    {"_aaiclick_type": "object", "table": "t_12345", "object_schema": {...}}

**Scalar Object** — the same fields; it reads as one value, not as rows::

    {"_aaiclick_type": "object_scalar", "table": "t_12345", "object_schema": {...}}

**View** — a view over an Object; ``view_schema`` is the serialized
``ViewSchema``::

    {"_aaiclick_type": "view", "table": "...", "object_schema": {...}, "view_schema": {...}}

**Native values** — anything JSON-serializable::

    {"_aaiclick_type": "native", "value": <value>}

**Pydantic models** — serialized with the model's dotted class path::

    {"_aaiclick_type": "pydantic", "type": "mod.Model", "data": {...}}

**Returned tasks** — the JSON form of what a task function may return.
A ``task`` carries ``create_task()``'s parameters plus an optional ``id``
handle and ``depends_on`` (a list of handles); a ``group`` holds its
member tasks inline; ``task_result`` separates data from tasks::

    {"_aaiclick_type": "task", "id": "w1", "name": "worker", "entry_type": "shell",
     "command": ["node", "worker.js"], "kwargs": {"n": 1}}
    {"_aaiclick_type": "group", "id": "g", "name": "parts", "tasks": [...]}
    {"_aaiclick_type": "task_result",
     "data": {"_aaiclick_type": "upstream", "task_id": "fin"}, "tasks": [...]}
"""

from __future__ import annotations

import json
from collections import deque
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer, model_serializer

from aaiclick.data.models import Schema, ViewSchema
from aaiclick.uuid7 import parse_id

# --- Key names ---------------------------------------------------------

AAICLICK_TYPE = "_aaiclick_type"
TASK_ID = "task_id"
GROUP_ID = "group_id"
ENTRYPOINT = "entrypoint"

TABLE = "table"
PERSISTENT = "persistent"
JOB_ID = "job_id"

VALUE = "value"
PYDANTIC_CLASS = "type"
DATA = "data"
PYDANTIC_DATA = DATA
# What pydantic dumps in place of a secret
SECRET_MASK = "*" * 10

HANDLE = "id"
DEPENDS_ON = "depends_on"
TASKS = "tasks"


# --- _aaiclick_type values ---------------------------------------------

UPSTREAM = "upstream"
GROUP_RESULTS = "group_results"
CALLABLE = "callable"
OBJECT = "object"
OBJECT_SCALAR = "object_scalar"
VIEW = "view"
NATIVE = "native"
PYDANTIC = "pydantic"
TASK = "task"
GROUP = "group"
TASK_RESULT = "task_result"

RefKind = Literal[
    "upstream",
    "group_results",
    "callable",
    "object",
    "object_scalar",
    "view",
    "native",
    "pydantic",
    "task",
    "group",
    "task_result",
]
REF_KINDS: list[RefKind] = [
    UPSTREAM,
    GROUP_RESULTS,
    CALLABLE,
    OBJECT,
    OBJECT_SCALAR,
    VIEW,
    NATIVE,
    PYDANTIC,
    TASK,
    GROUP,
    TASK_RESULT,
]
# Refs that name a ClickHouse table.
TABLE_REF_KINDS: list[RefKind] = [OBJECT, OBJECT_SCALAR, VIEW]


# --- Pydantic models ---------------------------------------------------


class _FrozenRef(BaseModel):
    """Shared config: refs are immutable value objects. The discriminator
    rides on the ``_aaiclick_type`` alias (a leading underscore is private to
    Pydantic as a field name)."""

    model_config = ConfigDict(frozen=True, populate_by_name=True)

    def to_dict(self) -> dict[str, Any]:
        return self.model_dump(by_alias=True)


def _id_or_handle(value: object) -> object:
    """A string spelling an id becomes the id; any other string is a handle."""
    if isinstance(value, str):
        return parse_id(value) or value
    return value


def stored_id(ref: dict[str, Any], key: str) -> UUID:
    """The committed id a stored ref carries under ``key``.

    Raises:
        ValueError: when it holds a handle or anything else that is not an id.
    """
    value = ref.get(key)
    found = value if isinstance(value, UUID) else parse_id(value) if isinstance(value, str) else None
    if found is None:
        raise ValueError(f"{key} {value!r} is not an id")
    return found


# A committed id or a handle. Refs live in JSON columns, so an id is a string
# on the wire and a ``UUID`` in Python.
RefTarget = Annotated[UUID | str, BeforeValidator(_id_or_handle), PlainSerializer(str, return_type=str)]
WireId = Annotated[UUID, PlainSerializer(str, return_type=str)]


class UpstreamRef(_FrozenRef):
    """Reference to an upstream task's result."""

    aaiclick_type: Literal["upstream"] = Field(default=UPSTREAM, alias=AAICLICK_TYPE)
    task_id: RefTarget


class GroupResultsRef(_FrozenRef):
    """Reference to the aggregated results of a Group's tasks."""

    aaiclick_type: Literal["group_results"] = Field(default=GROUP_RESULTS, alias=AAICLICK_TYPE)
    group_id: RefTarget


class CallableRef(_FrozenRef):
    """Reference to a callable entrypoint (module.function)."""

    aaiclick_type: Literal["callable"] = Field(default=CALLABLE, alias=AAICLICK_TYPE)
    entrypoint: str


def _drop_optional_metadata(wire: dict[str, Any]) -> dict[str, Any]:
    """Strip the optional metadata fields shared by ObjectRef / ViewRef.

    ``persistent`` is dropped unless truthy (``False`` and ``None`` are
    indistinguishable on the wire); ``job_id`` is dropped when ``None``.
    Mutates and returns ``wire``.
    """
    if not wire.get(PERSISTENT):
        wire.pop(PERSISTENT, None)
    if wire.get(JOB_ID) is None:
        wire.pop(JOB_ID, None)
    return wire


class ObjectRef(_FrozenRef):
    """Reference to an aaiclick ``Object`` or ``ObjectScalar`` — a ClickHouse table.

    ``object_schema`` is what the consumer rebuilds the Object from; the table
    alone does not say what a located Object reads.

    ``persistent`` is omitted from the wire format when ``None`` or
    ``False`` so the on-disk shape stays minimal for ephemeral tables.
    """

    aaiclick_type: Literal["object", "object_scalar"] = Field(default=OBJECT, alias=AAICLICK_TYPE)
    table: str
    object_schema: Schema
    persistent: bool | None = None
    job_id: WireId | None = None

    @model_serializer(mode="wrap")
    def _to_wire(self, handler) -> dict[str, Any]:
        return _drop_optional_metadata(handler(self))


class ViewRef(_FrozenRef):
    """Reference to an aaiclick ``View`` over an ``Object``.

    ``object_schema`` is the source's schema, ``view_schema`` the View's; ``table`` stays top-level so
    ref consumers find the source table without parsing it.
    """

    aaiclick_type: Literal["view"] = Field(default=VIEW, alias=AAICLICK_TYPE)
    table: str
    object_schema: Schema
    view_schema: ViewSchema
    persistent: bool | None = None
    job_id: WireId | None = None

    @model_serializer(mode="wrap")
    def _to_wire(self, handler) -> dict[str, Any]:
        return _drop_optional_metadata(handler(self))


# --- Constructors (thin wrappers around the models) -------------------


def upstream_ref(task_id: UUID | str) -> dict[str, Any]:
    """Build an upstream task reference dict."""
    return UpstreamRef(task_id=task_id).to_dict()


def group_results_ref(group_id: UUID | str) -> dict[str, Any]:
    """Build a group-results reference dict."""
    return GroupResultsRef(group_id=group_id).to_dict()


def callable_ref(entrypoint: str) -> dict[str, Any]:
    """Build a callable reference dict."""
    return CallableRef(entrypoint=entrypoint).to_dict()


def native_ref(value: Any) -> dict[str, Any]:
    """Wrap a native JSON-serializable Python value."""
    return {AAICLICK_TYPE: NATIVE, VALUE: value}


def load_pydantic(cls: type[BaseModel], data: Any) -> BaseModel:
    """Rebuild a model from the ``data`` of a :func:`pydantic_ref`.

    JSON mode, so strict models accept the dates and sets the dump turned into
    strings and lists; ``data`` is keyed by field name, also for aliased fields.
    """
    return cls.model_validate_json(json.dumps(data), by_alias=False, by_name=True)


def _field_values(model: BaseModel) -> dict[str, Any]:
    """Declared and extra fields, without ``exclude=True`` ones: their author asked not to store them."""
    fields = type(model).model_fields
    return {name: getattr(model, name) for name, info in fields.items() if not info.exclude} | (model.model_extra or {})


def _survived(before: Any, after: Any, masked: bool) -> bool:
    """Whether a field value came back from JSON as equal or, unless ``masked``, as the same type.

    The type is enough because NaN, arrays and classes without ``__eq__`` never
    compare equal; a masked secret keeps its type, so it must be equal.
    """
    if isinstance(before, BaseModel):
        return type(before) is type(after) and _survived(_field_values(before), _field_values(after), masked)
    if isinstance(before, dict) and isinstance(after, dict):
        return before.keys() == after.keys() and all(_survived(v, after[k], masked) for k, v in before.items())
    if isinstance(before, (list, tuple, deque)) and type(before) is type(after):
        return len(before) == len(after) and all(_survived(b, a, masked) for b, a in zip(before, after, strict=True))
    if type(before) is type(after) and not masked:
        return True
    return (before == after) is True


def pydantic_ref(model: BaseModel, class_path: str | None = None) -> dict[str, Any]:
    """Serialize a Pydantic model with its dotted class path (default: as the class names itself).

    Raises:
        TypeError: If the stored data would not load back to the same field
            values: a secret (dumped masked), a set in an ``Any`` field, a
            subclass in a field typed as its base.
    """
    cls = type(model)
    try:
        text = json.dumps(model.model_dump(mode="json", round_trip=True, by_alias=False))
        # NaN and Infinity as strings, which load into a float field: Postgres JSON has no such numbers.
        data = json.loads(text, parse_constant=str)
        loaded = load_pydantic(cls, data)
    except ValueError as e:
        raise TypeError(f"{cls.__name__} cannot be passed between tasks: {e}") from e
    masked = SECRET_MASK in text
    after = _field_values(loaded)
    changed = [name for name, value in _field_values(model).items() if not _survived(value, after.get(name), masked)]
    if changed:
        raise TypeError(f"{cls.__name__} cannot be passed between tasks: JSON would change {', '.join(changed)}")
    return {
        AAICLICK_TYPE: PYDANTIC,
        PYDANTIC_CLASS: class_path or f"{cls.__module__}.{cls.__qualname__}",
        PYDANTIC_DATA: data,
    }


# --- Predicates --------------------------------------------------------


def is_upstream_ref(value: Any) -> bool:
    """True iff ``value`` is an upstream task reference dict."""
    return isinstance(value, dict) and value.get(AAICLICK_TYPE) == UPSTREAM


def ref_kind(value: Any) -> RefKind | None:
    """Classify one serialized kwarg/result value; None for a plain value.

    Single source of truth shared by the runner's deserializer, the
    returned-task registrar and the plain-data-plane validator. Raises
    ``ValueError`` on an unknown ``_aaiclick_type`` — the key is reserved."""
    if not isinstance(value, dict) or AAICLICK_TYPE not in value:
        return None
    kind = value[AAICLICK_TYPE]
    if kind not in REF_KINDS:
        raise ValueError(f"Unknown {AAICLICK_TYPE}: {kind!r}")
    return kind


def is_persistent_object_ref(value: Any) -> bool:
    """True iff ``value`` is a serialized persistent Object reference."""
    return (
        isinstance(value, dict)
        and value.get(AAICLICK_TYPE) in (OBJECT, OBJECT_SCALAR)
        and value.get(PERSISTENT) is True
        and isinstance(value.get(TABLE), str)
    )

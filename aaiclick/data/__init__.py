"""
aaiclick.data - Object context and object management for ClickHouse operations.

This module provides the core data management capabilities for aaiclick,
including context management, object creation, and database operations.
"""

# Load the object package before object_context: object_context builds ``Object``
# through a module-level ``from .. import object`` that only resolves once
# ``aaiclick.data.object`` has started importing.
from .object import (
    GroupByQuery,
    LazyOperator,
    Object,
    View,
    cast,
    create_object_from_url,
    literal,
    open_object_from_url,
    split_by_char,
)

# isort: split
from .models import (
    DATE_TYPES,
    ENGINE_AGGREGATING_MERGE_TREE,
    ENGINE_DEFAULT,
    ENGINE_MEMORY,
    ENGINE_MERGE_TREE,
    ENGINES,
    FIELDTYPE_ARRAY,
    FIELDTYPE_DICT,
    FIELDTYPE_SCALAR,
    GB_ANY,
    GB_COUNT,
    GB_GROUP_ARRAY_DISTINCT,
    GB_MAX,
    GB_MEAN,
    GB_MIN,
    GB_STD,
    GB_SUM,
    GB_VAR,
    ORIENT_DICT,
    ORIENT_RECORDS,
    Agg,
    AggSpec,
    Branch,
    ColumnInfo,
    ColumnType,
    Computed,
    EngineType,
    FieldSpec,
    GroupByInfo,
    GroupByOpType,
    LimitBy,
    QueryInfo,
    QueryStats,
    Schema,
    ValueListType,
    ValueScalarType,
    ValueType,
    ViewSchema,
    parse_ch_type,
)
from .object_context import (
    ChClient,
    LifecycleHandler,
    LocalLifecycleHandler,
    ObjectNotFoundError,
    create_object,
    create_object_from_value,
    decref,
    delete_object,
    delete_persistent_object,
    delete_persistent_objects,
    get_ch_client,
    get_data_lifecycle,
    get_engine,
    incref,
    list_job_tables,
    list_persistent_objects,
    object_context,
    open_object,
    register_object,
)
from .scope import NamedScope, ObjectScope

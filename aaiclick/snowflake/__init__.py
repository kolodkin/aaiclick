"""aaiclick.snowflake — Snowflake ID generation backed by ClickHouse.

See ``snowflake_id.py`` for the implementation.
"""

from .snowflake_id import (
    MACHINE_IDS,
    MAX_SEQUENCE,
    SnowflakeGenerator,
    decode_snowflake_id,
    get_machine_id,
    get_snowflake_id,
    get_snowflake_ids,
    set_machine_id,
)

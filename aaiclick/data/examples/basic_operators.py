"""
Basic operators example for aaiclick.

This example demonstrates how to use object_context() with create_object_from_value
for automatic schema inference and basic arithmetic operators on Objects.
"""

import asyncio
from datetime import UTC, datetime

from aaiclick import ORIENT_RECORDS, create_object_from_value
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def example():
    """Run all examples."""
    section("Example 1: Creating objects from scalar values")

    # --8<-- [start:create_scalar]
    obj_scalar_int = await create_object_from_value(42)
    print(f"Created from int: {obj_scalar_int}")
    print(f"Value: {await obj_scalar_int.array()}\n")  # → [42]

    obj_scalar_float = await create_object_from_value(3.14)
    print(f"Created from float: {obj_scalar_float}")
    print(f"Value: {await obj_scalar_float.array()}\n")  # → [3.14]

    obj_scalar_str = await create_object_from_value("Hello, ClickHouse!")
    print(f"Created from string: {obj_scalar_str}")
    print(f"Value: {await obj_scalar_str.array()}")  # → ['Hello, ClickHouse!']
    # --8<-- [end:create_scalar]

    section("Example 2: Creating objects from lists (numpy infers dtype)")

    # --8<-- [start:create_list]
    obj_list_int = await create_object_from_value([1, 2, 3, 4, 5])
    print(f"Created from int list: {obj_list_int}")
    print(f"Values: {await obj_list_int.array()}\n")  # → [1, 2, 3, 4, 5]

    obj_list_float = await create_object_from_value([1.5, 2.5, 3.5, 4.5])
    print(f"Created from float list: {obj_list_float}")
    print(f"Values: {await obj_list_float.array()}\n")  # → [1.5, 2.5, 3.5, 4.5]

    obj_list_str = await create_object_from_value(["apple", "banana", "cherry"])
    print(f"Created from string list: {obj_list_str}")
    print(f"Values: {await obj_list_str.array()}")  # → ['apple', 'banana', 'cherry']
    # --8<-- [end:create_list]

    section("Example 3: Creating objects from dictionaries")

    # --8<-- [start:create_dict]
    # Dict of scalars (single row)
    obj_dict = await create_object_from_value({"id": 1, "name": "Alice", "age": 30, "score": 95.5})
    print(f"Created from dict of scalars: {obj_dict}")
    print(f"Values: {await obj_dict.data()}\n")  # → {'age': [30], 'id': [1], 'name': ['Alice'], 'score': [95.5]}

    # Dict of arrays (multiple rows)
    obj_dict_arrays = await create_object_from_value(
        {"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"], "age": [30, 25, 35]}
    )
    print(f"Created from dict of arrays: {obj_dict_arrays}")

    # Default: returns first row as dict
    first_row = await obj_dict_arrays.data()
    print(
        f"First row (default): {first_row}"
    )  # → {'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie'], 'age': [30, 25, 35]}

    # With orient='records': returns all rows as list of dicts
    all_rows = await obj_dict_arrays.data(orient=ORIENT_RECORDS)
    print(f"All rows (orient='records'): {all_rows}")
    # --8<-- [end:create_dict]

    section("Example 4: Arithmetic operators")

    # Create two numeric objects for operations
    # --8<-- [start:arithmetic]
    obj_a = await create_object_from_value([10.0, 20.0, 30.0], aai_id=True)
    obj_b = await create_object_from_value([2.0, 4.0, 5.0], aai_id=True)

    print(f"Created {obj_a}")
    print(f"Values in a: {await obj_a.array()}\n")  # → [10.0, 20.0, 30.0]

    print(f"Created {obj_b}")
    print(f"Values in b: {await obj_b.array()}")  # → [2.0, 4.0, 5.0]

    # All arithmetic operators
    print("\n" + "-" * 50)

    # Addition
    result_add = obj_a + obj_b
    print(f"Addition (a + b): {await result_add.array()}")  # → [12.0, 24.0, 35.0]

    # Subtraction
    result_sub = obj_a - obj_b
    print(f"Subtraction (a - b): {await result_sub.array()}")  # → [8.0, 16.0, 25.0]

    # Multiplication
    result_mul = obj_a * obj_b
    print(f"Multiplication (a * b): {await result_mul.array()}")  # → [20.0, 80.0, 150.0]

    # Division
    result_div = obj_a / obj_b
    print(f"Division (a / b): {await result_div.array()}")  # → [5.0, 5.0, 6.0]

    # Floor Division
    result_floordiv = obj_a // obj_b
    print(f"Floor Division (a // b): {await result_floordiv.array()}")  # → [5.0, 5.0, 6.0]

    # Modulo
    result_mod = obj_a % obj_b
    print(f"Modulo (a % b): {await result_mod.array()}")  # → [0.0, 0.0, 0.0]

    # Power
    result_pow = obj_a**obj_b
    print(f"Power (a ** b): {await result_pow.array()}")  # → [100.0, 160000.0, 24300000.0]
    # --8<-- [end:arithmetic]

    section("Example 5: Comparison operators")

    # --8<-- [start:comparison]
    obj_x = await create_object_from_value([1, 5, 10, 15], aai_id=True)
    obj_y = await create_object_from_value([5, 5, 8, 20], aai_id=True)

    print(f"Values in x: {await obj_x.array()}")  # → [1, 5, 10, 15]
    print(f"Values in y: {await obj_y.array()}\n")  # → [5, 5, 8, 20]

    # Equal
    result_eq = obj_x == obj_y
    print(f"Equal (x == y): {await result_eq.array()}")  # → [0, 1, 0, 0]

    # Not Equal
    result_ne = obj_x != obj_y
    print(f"Not Equal (x != y): {await result_ne.array()}")  # → [1, 0, 1, 1]

    # Less Than
    result_lt = obj_x < obj_y
    print(f"Less Than (x < y): {await result_lt.array()}")  # → [1, 0, 0, 1]

    # Less or Equal
    result_le = obj_x <= obj_y
    print(f"Less or Equal (x <= y): {await result_le.array()}")  # → [1, 1, 0, 1]

    # Greater Than
    result_gt = obj_x > obj_y
    print(f"Greater Than (x > y): {await result_gt.array()}")  # → [0, 0, 1, 0]

    # Greater or Equal
    result_ge = obj_x >= obj_y
    print(f"Greater or Equal (x >= y): {await result_ge.array()}")  # → [0, 1, 1, 0]
    # --8<-- [end:comparison]

    section("Example 6: Bitwise operators")

    # --8<-- [start:bitwise]
    obj_m = await create_object_from_value([12, 10, 8], aai_id=True)  # Binary: 1100, 1010, 1000
    obj_n = await create_object_from_value([10, 12, 4], aai_id=True)  # Binary: 1010, 1100, 0100

    print(f"Values in m: {await obj_m.array()}")  # → [12, 10, 8]
    print(f"Values in n: {await obj_n.array()}\n")  # → [10, 12, 4]

    # Bitwise AND
    result_and = obj_m & obj_n
    print(f"Bitwise AND (m & n): {await result_and.array()}")  # → [8, 8, 0]

    # Bitwise OR
    result_or = obj_m | obj_n
    print(f"Bitwise OR (m | n): {await result_or.array()}")  # → [14, 14, 12]

    # Bitwise XOR
    result_xor = obj_m ^ obj_n
    print(f"Bitwise XOR (m ^ n): {await result_xor.array()}")  # → [6, 6, 12]
    # --8<-- [end:bitwise]

    section("Example 7: UTC datetime support")

    # Scalar datetime
    dt_scalar = await create_object_from_value(datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC))
    print(f"Created from datetime scalar: {dt_scalar}")
    print(f"Value: {await dt_scalar.array()}\n")  # → [datetime.datetime(2024, 1, 15, 10, 30, ...)]

    # Array of datetimes
    dt_array = await create_object_from_value(
        [
            datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
            datetime(2025, 6, 20, 14, 45, 30, tzinfo=UTC),
        ]
    )
    print(f"Created from datetime list: {dt_array}")
    print(f"Values: {await dt_array.array()}\n")

    # Dict with datetime column
    dt_dict = await create_object_from_value(
        {
            "event_time": [
                datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
                datetime(2025, 6, 20, 14, 45, 30, tzinfo=UTC),
            ],
            "label": ["start", "end"],
        }
    )
    print(f"Created from dict with datetime column: {dt_dict}")
    print(f"Values: {await dt_dict.data()}")

    section("Example 7: Automatic table name generation with UUIDv7 IDs")

    obj_auto = await create_object_from_value(42)
    obj_auto2 = await create_object_from_value(99)
    print("Each object gets a unique UUIDv7 as table name (prefixed with 't'):")
    print(f"  Object 1 -> table: {obj_auto.table}")  # → t_...
    print(f"  Object 2 -> table: {obj_auto2.table}")  # → t_...

    # Note: All objects created via context are automatically cleaned up when context exits
    section("Cleanup: All context-created objects will be cleaned up automatically")


@object_context()
async def amain():
    """Main entry point that runs the example inside a object_context()."""
    await example()


if __name__ == "__main__":
    print("=" * 50)
    print("aaiclick Basic Operators Example")
    print("=" * 50)
    asyncio.run(amain())

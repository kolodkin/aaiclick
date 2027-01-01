"""
Array operators example for aaiclick.

Demonstrates two ways to do element-wise operations on array Objects:

1. **Normal operators** (e.g. `a + b`) — use row-JOIN internally.
   Validates array lengths and raises ValueError on mismatch.

2. **array_map** (e.g. `a.array_map(b, '+')`) — uses ClickHouse arrayMap.
   Also raises an error on size mismatch (from ClickHouse).
"""

import asyncio

from aaiclick import create_object_from_value
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def example():
    """Run all array operator examples."""
    # ── Normal Operators on Arrays ──────────────────────────────
    section("PART 1: Normal operators on array Objects")

    # Arithmetic
    section("Arithmetic operators")

    a = await create_object_from_value([10, 20, 30, 40, 50], aai_id=True)
    b = await create_object_from_value([2, 4, 5, 8, 10], aai_id=True)

    print(f"a: {await a.array()}")  # → [10, 20, 30, 40, 50]
    print(f"b: {await b.array()}\n")  # → [2, 4, 5, 8, 10]

    result = a + b
    print(f"a + b  = {await result.array()}")  # → [12, 24, 35, 48, 60]

    result = a - b
    print(f"a - b  = {await result.array()}")  # → [8, 16, 25, 32, 40]

    result = a * b
    print(f"a * b  = {await result.array()}")  # → [20, 80, 150, 320, 500]

    result = a / b
    print(f"a / b  = {await result.array()}")  # → [5.0, 5.0, 6.0, 5.0, 5.0]

    result = a // b
    print(f"a // b = {await result.array()}")  # → [5, 5, 6, 5, 5]

    result = a % b
    print(f"a %% b = {await result.array()}")  # → [0, 0, 0, 0, 0]

    result = a**b
    print(f"a ** b = {await result.array()}")  # → [100.0, 160000.0, 24300000.0, 6553600000000.0, 9.765625e+16]

    # Scalar broadcast
    section("Scalar broadcast")

    a = await create_object_from_value([1, 2, 3, 4, 5])
    print(f"a: {await a.array()}\n")  # → [1, 2, 3, 4, 5]

    result = a * 10
    print(f"a * 10  = {await result.array()}")  # → [10, 20, 30, 40, 50]

    result = a + 100
    print(f"a + 100 = {await result.array()}")  # → [101, 102, 103, 104, 105]

    result = 100 - a
    print(f"100 - a = {await result.array()}")  # → [99, 98, 97, 96, 95]

    result = 2**a
    print(f"2 ** a  = {await result.array()}")  # → [2.0, 4.0, 8.0, 16.0, 32.0]

    # Comparison
    section("Comparison operators")

    x = await create_object_from_value([1, 5, 10, 15, 20], aai_id=True)
    y = await create_object_from_value([5, 5, 8, 20, 20], aai_id=True)

    print(f"x: {await x.array()}")  # → [1, 5, 10, 15, 20]
    print(f"y: {await y.array()}\n")  # → [5, 5, 8, 20, 20]

    result = x == y
    print(f"x == y = {await result.array()}")  # → [0, 1, 0, 0, 1]

    result = x < y
    print(f"x < y  = {await result.array()}")  # → [1, 0, 0, 1, 0]

    result = x >= y
    print(f"x >= y = {await result.array()}")  # → [0, 1, 1, 0, 1]

    # Bitwise
    section("Bitwise operators")

    m = await create_object_from_value([12, 10, 8], aai_id=True)  # 1100, 1010, 1000
    n = await create_object_from_value([10, 12, 4], aai_id=True)  # 1010, 1100, 0100

    print(f"m: {await m.array()}")  # → [12, 10, 8]
    print(f"n: {await n.array()}\n")  # → [10, 12, 4]

    result = m & n
    print(f"m & n = {await result.array()}")  # → [8, 8, 0]

    result = m | n
    print(f"m | n = {await result.array()}")  # → [14, 14, 12]

    result = m ^ n
    print(f"m ^ n = {await result.array()}")  # → [6, 6, 12]

    # Aggregations
    section("Aggregations")

    a = await create_object_from_value([10, 20, 30, 40, 50])
    print(f"a: {await a.array()}\n")

    total = await a.sum()
    print(f"sum:  {await total.array()}")  # → [150]

    avg = await a.mean()
    print(f"mean: {await avg.array()}")  # → [30.0]

    mn = await a.min()
    print(f"min:  {await mn.array()}")  # → [10]

    mx = await a.max()
    print(f"max:  {await mx.array()}")  # → [50]

    sd = await a.std()
    print(f"std:  {await sd.array()}")  # → [14.142135623730951]

    # Chained operations
    section("Chained operations")

    a = await create_object_from_value([1, 2, 3, 4, 5], aai_id=True)
    print(f"a: {await a.array()}\n")

    total = await a.sum()
    normalized = a / total  # the one row of total applies to every row of a
    print(f"normalized (a / sum(a)): {await normalized.array()}")  # → [0.0666..., 0.1333..., 0.2, 0.2666..., 0.3333...]

    b = await create_object_from_value([10, 20, 30, 40, 50], aai_id=True)
    diff = b - a
    mean_diff = await diff.mean()
    print(f"mean(b - a): {await mean_diff.array()}")  # → [27.0]

    # Size mismatch
    section("Size mismatch raises ValueError")

    a = await create_object_from_value([1, 2, 3], aai_id=True)
    c = await create_object_from_value([10, 20], aai_id=True)

    try:
        _ = a + c
        print("ERROR: Should have raised!")
    except ValueError as e:
        print(f"a + c: {e}")  # Operand length mismatch: left has 3 elements, right has 2 elements

    # Concat
    section("Concat and insert")

    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([4, 5, 6])

    print(f"a: {await a.array()}")
    print(f"b: {await b.array()}\n")

    result = await a.concat(b)
    print(f"concat(a, b):          {sorted(await result.array())}")  # → [1, 2, 3, 4, 5, 6]

    result = await a.concat(b, [7, 8, 9])
    print(f"concat(a, b, [7,8,9]): {sorted(await result.array())}")  # → [1, 2, 3, 4, 5, 6, 7, 8, 9]

    # ── array_map Operators ─────────────────────────────────────
    section("PART 2: array_map operators (ClickHouse arrayMap)")

    # Arithmetic
    section("Arithmetic via array_map")

    a = await create_object_from_value([10, 20, 30, 40, 50])
    b = await create_object_from_value([2, 4, 5, 8, 10])

    print(f"a: {await a.array()}")  # → [10, 20, 30, 40, 50]
    print(f"b: {await b.array()}\n")  # → [2, 4, 5, 8, 10]

    result = await a.array_map(b, "+")
    print(f"array_map('+')  = {await result.array()}")  # → [12, 24, 35, 48, 60]

    result = await a.array_map(b, "-")
    print(f"array_map('-')  = {await result.array()}")  # → [8, 16, 25, 32, 40]

    result = await a.array_map(b, "*")
    print(f"array_map('*')  = {await result.array()}")  # → [20, 80, 150, 320, 500]

    result = await a.array_map(b, "/")
    print(f"array_map('/')  = {await result.array()}")  # → [5.0, 5.0, 6.0, 5.0, 5.0]

    result = await a.array_map(b, "//")
    print(f"array_map('//') = {await result.array()}")  # → [5, 5, 6, 5, 5]

    result = await a.array_map(b, "%")
    print(f"array_map('%%') = {await result.array()}")  # → [0, 0, 0, 0, 0]

    result = await a.array_map(b, "**")
    print(f"array_map('**') = {await result.array()}")  # → [100.0, 160000.0, 24300000.0, 6553600000000.0, 9.765625e+16]

    # Scalar broadcast via array_map
    section("Scalar broadcast via array_map")

    a = await create_object_from_value([1, 2, 3, 4, 5])
    print(f"a: {await a.array()}\n")  # → [1, 2, 3, 4, 5]

    result = await a.array_map(10, "*")
    print(f"array_map(10, '*')  = {await result.array()}")  # → [10, 20, 30, 40, 50]

    result = await a.array_map(100, "+")
    print(f"array_map(100, '+') = {await result.array()}")  # → [101, 102, 103, 104, 105]

    # Comparison via array_map
    section("Comparison via array_map")

    x = await create_object_from_value([1, 5, 10, 15, 20])
    y = await create_object_from_value([5, 5, 8, 20, 20])

    print(f"x: {await x.array()}")  # → [1, 5, 10, 15, 20]
    print(f"y: {await y.array()}\n")  # → [5, 5, 8, 20, 20]

    result = await x.array_map(y, "==")
    print(f"array_map('==') = {await result.array()}")  # → [0, 1, 0, 0, 1]

    result = await x.array_map(y, "<")
    print(f"array_map('<')  = {await result.array()}")  # → [1, 0, 0, 1, 0]

    result = await x.array_map(y, ">=")
    print(f"array_map('>=') = {await result.array()}")  # → [0, 1, 1, 0, 1]

    # Bitwise via array_map
    section("Bitwise via array_map")

    m = await create_object_from_value([12, 10, 8])
    n = await create_object_from_value([10, 12, 4])

    print(f"m: {await m.array()}")  # → [12, 10, 8]
    print(f"n: {await n.array()}\n")  # → [10, 12, 4]

    result = await m.array_map(n, "&")
    print(f"array_map('&') = {await result.array()}")  # → [8, 8, 0]

    result = await m.array_map(n, "|")
    print(f"array_map('|') = {await result.array()}")  # → [14, 14, 12]

    result = await m.array_map(n, "^")
    print(f"array_map('^') = {await result.array()}")  # → [6, 6, 12]

    # Size mismatch via array_map
    section("Size mismatch raises error")

    a = await create_object_from_value([1, 2, 3])
    c = await create_object_from_value([10, 20])

    try:
        await a.array_map(c, "+")
        print("ERROR: Should have raised!")
    except Exception as e:
        print(f"array_map(c, '+'): {type(e).__name__}: {e}")  # ValueError: Operand length mismatch


async def amain():
    """Main entry point that creates object_context() and calls example."""
    async with object_context():
        await example()


if __name__ == "__main__":
    print("=" * 50)
    print("aaiclick Array Operators Example")
    print("=" * 50)
    asyncio.run(amain())

"""
Operator rules example for aaiclick.

An operator works when each side has one column and the rows can be paired.
This example shows what works for an array, a dict and a one-row Object,
what raises, and how to fix it.
"""

import asyncio
from collections.abc import Awaitable, Callable

from aaiclick import create_object_from_value
from aaiclick.data.object import Object
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def error_of(operation: Callable[[], Awaitable[Object]]) -> str:
    """Run an operation that is expected to raise; return the first line of its error."""
    try:
        await operation()
    except (TypeError, ValueError) as e:
        return f"{type(e).__name__}: {e}".splitlines()[0]
    return "no error"


async def example():
    """Run all examples."""
    section("Example 1: Arrays")

    a = await create_object_from_value([1, 2, 3])
    b = await create_object_from_value([10, 20, 30])

    # A Python value, or the same Object, needs no row order
    print(f"a + 1: {await (a + 1).array()}")  # → [2, 3, 4]
    print(f"10 - a: {await (10 - a).array()}")  # → [9, 8, 7]
    print(f"a + a: {await (a + a).array()}")  # → [2, 4, 6]

    # Two different Objects: which row goes with which?
    print(f"a + b: {await error_of(lambda: a + b)}")  # → TypeError: ... require an explicit row order...

    # Fix 1: say how to order both sides
    ordered = a.view(order_by="value") + b.view(order_by="value")
    print(f"Both ordered: {await ordered.array(order_by='value')}")  # → [11, 22, 33]

    # Fix 2: create both with aai_id=True, which keeps the order of the list
    a_id = await create_object_from_value([1, 2, 3], aai_id=True)
    b_id = await create_object_from_value([10, 20, 30], aai_id=True)
    print(f"Both with aai_id: {await (a_id + b_id).array(order_by='value')}")  # → [11, 22, 33]

    # Ordered sides must have the same length
    short = await create_object_from_value([1, 2], aai_id=True)
    print(f"3 rows + 2 rows: {await error_of(lambda: a_id + short)}")  # → ValueError: Operand length mismatch...

    section("Example 2: Dicts")

    d = await create_object_from_value({"x": [1, 2, 3], "y": [4, 5, 6]})
    other = await create_object_from_value({"z": [7, 8, 9]})

    # Several columns: pick one
    print(f"d * 2: {await error_of(lambda: d * 2)}")  # → ValueError: This needs one column, got ['x', 'y']...
    print(f"d.sum(): {await error_of(lambda: d.sum())}")  # → ValueError: This needs one column, got ['x', 'y']...
    print(f"d['x'] * 2: {await (d['x'] * 2).array()}")  # → [2, 4, 6]
    print(f"d['x'].sum(): {await d['x'].sum().scalar()}")  # → 6

    # Two columns of one dict share their rows
    print(f"d['x'] + d['y']: {await (d['x'] + d['y']).array()}")  # → [5, 7, 9]

    # A column of another dict needs a row order, like two arrays
    print(f"d['x'] + other['z']: {await error_of(lambda: d['x'] + other['z'])}")  # → TypeError: ...
    ordered = d.view(order_by="x")["x"] + other.view(order_by="z")["z"]
    print(f"Both ordered: {await ordered.array(order_by='value')}")  # → [8, 10, 12]

    # Order by any column, such as a date, to pair the rows of the same day
    sales = await create_object_from_value({"day": ["2026-01-02", "2026-01-01"], "amount": [20, 10]})
    costs = await create_object_from_value({"day": ["2026-01-01", "2026-01-02"], "amount": [4, 5]})
    profit = sales.view(order_by="day")["amount"] - costs.view(order_by="day")["amount"]
    print(f"Profit per day: {await profit.array(order_by='value')}")  # → [6, 15]

    # A dict with one column needs no picking, and count() counts rows
    print(f"other * 2: {await (other * 2).array()}")  # → [14, 16, 18]
    print(f"d.count(): {await d.count().scalar()}")  # → 3

    section("Example 3: One-row Objects")

    five = await create_object_from_value(5)
    seven = await create_object_from_value(7)
    limits = await create_object_from_value({"low": 2, "high": 9})

    # One row applies to every row of the other side
    print(f"five + seven: {await (five + seven).scalar()}")  # → 12
    print(f"a + five: {await (a + five).array()}")  # → [6, 7, 8]
    print(f"five - a: {await (five - a).array()}")  # → [4, 3, 2]
    print(f"a - a.mean(): {await (a - a.mean()).array()}")  # → [-1.0, 0.0, 1.0]
    print(f"a * limits['low']: {await (a * limits['low']).array()}")  # → [2, 4, 6]

    # The one-column rule still holds
    print(f"a * limits: {await error_of(lambda: a * limits)}")  # → ValueError: This needs one column...

    # A filter counts by the rows it leaves, so the data decides between the two
    print(f"a + one row of b: {await (a + b.where('value = 20')).array()}")  # → [21, 22, 23]
    print(f"a + two rows of b: {await error_of(lambda: a + b.where('value > 10'))}")  # → TypeError: ...


@object_context()
async def amain():
    """Main entry point that runs the example inside a object_context()."""
    await example()


if __name__ == "__main__":
    print("=" * 50)
    print("aaiclick Operator Rules Example")
    print("=" * 50)
    asyncio.run(amain())

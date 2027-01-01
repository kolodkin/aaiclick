"""
Unary transform operators example for aaiclick.

This example demonstrates Object-level transform operators that apply
ClickHouse functions element-wise and return new Objects. These are the
Object equivalents of View domain helpers (with_year, with_lower, etc.).
"""

import asyncio
from datetime import UTC, datetime

from aaiclick import create_object_from_value, literal
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def example():
    """Run all transform examples."""
    section("Example 1: Date/time transforms")

    dates = [
        datetime(2023, 3, 15, tzinfo=UTC),
        datetime(2024, 7, 4, tzinfo=UTC),
        datetime(2025, 12, 25, tzinfo=UTC),
    ]
    obj = await create_object_from_value(dates)
    print(f"Dates: {dates}")

    years = await obj.year()
    print(f"year():        {await years.array()}")  # → [2023, 2024, 2025]

    months = await obj.month()
    print(f"month():       {await months.array()}")  # → [3, 7, 12]

    dows = await obj.day_of_week()
    print(f"day_of_week(): {await dows.array()}")  # → [3, 4, 4]

    section("Example 2: String transforms")

    strings = ["  Hello World  ", " FOO ", "  bar  "]
    obj = await create_object_from_value(strings)
    print(f"Strings: {strings}")

    print(f"lower():  {await obj.lower().array()}")  # → ['  hello world  ', ' foo ', '  bar  ']
    print(f"upper():  {await obj.upper().array()}")  # → ['  HELLO WORLD  ', ' FOO ', '  BAR  ']
    print(f"trim():   {await obj.trim().array()}")  # → ['Hello World', 'FOO', 'bar']
    print(f"length(): {await obj.length().array()}")  # → [15, 5, 7]

    section("Example 3: Math transforms")

    numbers = [-9, -4, 0, 4, 16]
    obj = await create_object_from_value(numbers)
    print(f"Numbers: {numbers}")

    print(f"abs():  {await obj.abs().array()}")  # → [9.0, 4.0, 0.0, 4.0, 16.0]

    positives = await create_object_from_value([1, 2, 4, 8, 16])
    print(f"\nPositives: {await positives.array()}")
    print(f"log2(): {await positives.log2().array()}")  # → [0.0, 1.0, 2.0, 3.0, 4.0]
    print(f"sqrt(): {await positives.sqrt().array()}")  # → [1.0, 1.414..., 2.0, 2.828..., 4.0]

    section("Example 4: Chaining transforms with aggregations")

    dates = [
        datetime(2024, 1, 1, tzinfo=UTC),
        datetime(2024, 6, 15, tzinfo=UTC),
        datetime(2025, 3, 10, tzinfo=UTC),
    ]
    obj = await create_object_from_value(dates)
    years = await obj.year()
    unique_years = await years.unique()
    print(f"Unique years: {sorted(await unique_years.array())}")  # → [2024, 2025]

    year_sum = await years.sum()
    print(f"Sum of years: {await year_sum.array()}")  # → [6073]

    words = ["apple", "banana", "cherry", "date"]
    obj = await create_object_from_value(words)
    lengths = await obj.length()
    max_len = await lengths.max()
    print(f"Longest word length: {await max_len.array()}")  # → [6]

    section("Example 5: literal() helper")

    obj = await create_object_from_value([{"city": "NYC"}, {"city": "London"}])
    view = obj.with_columns(
        {
            "source": literal("survey_2024", "String"),
            "active": literal(True, "UInt8"),
            "weight": literal(1.0, "Float64"),
        }
    )
    result = await view.data()
    print(f"source: {result['source']}")  # → ['survey_2024', 'survey_2024']
    print(f"active: {result['active']}")  # → [True, True]
    print(f"weight: {result['weight']}")  # → [1.0, 1.0]

    section("Example 6: with_multi_if() n-way conditional column")

    obj = await create_object_from_value({"score": [95, 72, 45, 88, 60]})
    graded = obj.with_multi_if(
        [("score >= 90", "'A'"), ("score >= 80", "'B'"), ("score >= 60", "'C'")],
        default="'F'",
        alias="grade",
    )
    result = await graded.data()
    print(f"score: {result['score']}")  # → [95, 72, 45, 88, 60]
    print(f"grade: {result['grade']}")  # → ['A', 'C', 'F', 'B', 'C']

    # Both halves are SQL: boolean operators compose in conditions, and a
    # result may be a column or an expression, not just a constant.
    orders = await create_object_from_value(
        {
            "price": [100.0, 200.0, 50.0, 80.0],
            "status": ["void", "ok", "ok", "ok"],
            "region": ["EU", "US", "EU", "APAC"],
            "is_member": [0, 1, 0, 1],
        }
    )
    priced = orders.with_multi_if(
        [
            ("status = 'void' OR price = 0", "0.0"),
            ("is_member = 1 AND region IN ('EU', 'US')", "price * 0.8"),
            ("NOT (region = 'APAC') AND price >= 100", "price * 0.95"),
        ],
        default="price",
        alias="final_price",
        type="Float64",
    )
    print(f"final_price: {(await priced.data())['final_price']}")  # → [0.0, 160.0, 50.0, 80.0]


async def amain():
    async with object_context():
        await example()


if __name__ == "__main__":
    asyncio.run(amain())

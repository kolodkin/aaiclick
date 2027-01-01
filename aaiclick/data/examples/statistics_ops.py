"""
Statistics example for aaiclick.

This example demonstrates how to use the statistical methods (min, max, sum, mean, std)
on Objects containing numeric data within a object_context().
"""

import asyncio

from aaiclick import create_object_from_value
from aaiclick.data.object_context import object_context
from aaiclick.example_runner import section


async def example():
    """Run all statistics examples."""
    section("Example 1: Basic statistics on a simple dataset")

    # --8<-- [start:basic_stats]
    data = [10.0, 20.0, 30.0, 40.0, 50.0]
    obj = await create_object_from_value(data)
    print(f"Created object: {obj}")
    print(f"Data: {data}\n")

    min_val = await obj.min().scalar()
    max_val = await obj.max().scalar()
    sum_val = await obj.sum().scalar()
    mean_val = await obj.mean().scalar()
    std_val = await obj.std().scalar()

    print(f"Minimum:          {min_val}")  # → 10.0
    print(f"Maximum:          {max_val}")  # → 50.0
    print(f"Sum:              {sum_val}")  # → 150.0
    print(f"Mean:             {mean_val}")  # → 30.0
    print(f"Std Deviation:    {std_val}")  # → 14.142135623730951
    # --8<-- [end:basic_stats]

    section("Example 2: Statistics on integer data")

    int_data = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    obj_int = await create_object_from_value(int_data)
    print(f"Created object: {obj_int}")
    print(f"Data: {int_data}\n")

    print(f"Minimum:          {await obj_int.min().array()}")  # → [1]
    print(f"Maximum:          {await obj_int.max().array()}")  # → [10]
    print(f"Sum:              {await obj_int.sum().array()}")  # → [55]
    print(f"Mean:             {await obj_int.mean().array()}")  # → [5.5]
    print(f"Std Deviation:    {await obj_int.std().array()}")  # → [2.8722813232690143]

    section("Example 3: Statistics on operation results")

    data_a = [100.0, 200.0, 300.0]
    data_b = [50.0, 100.0, 150.0]

    obj_a = await create_object_from_value(data_a, aai_id=True)
    obj_b = await create_object_from_value(data_b, aai_id=True)

    print(f"Data A: {data_a}")
    print(f"Data B: {data_b}\n")

    # Add the objects
    obj_sum = obj_a + obj_b
    sum_data = await obj_sum.array()
    print(f"After addition: {sum_data}")  # → [150.0, 300.0, 450.0]
    print(f"Mean of sum:      {await obj_sum.mean().array()}")  # → [300.0]
    print(f"Std of sum:       {await obj_sum.std().array()}\n")  # → [122.47...]

    # Subtract the objects
    obj_diff = obj_a - obj_b
    diff_data = await obj_diff.array()
    print(f"After subtraction: {diff_data}")  # → [50.0, 100.0, 150.0]
    print(f"Mean of diff:     {await obj_diff.mean().array()}")  # → [100.0]
    print(f"Std of diff:      {await obj_diff.std().array()}")  # → [40.82...]

    # Clean up operation results (obj_a and obj_b cleaned by context)

    section("Example 4: Real-world scenario - Temperature analysis")

    # --8<-- [start:temperature]
    temperatures = [72.5, 75.0, 68.3, 71.2, 74.8, 69.5, 73.1, 76.2]
    obj_temp = await create_object_from_value(temperatures)

    print(f"Daily temperatures (°F): {temperatures}\n")

    min_temp = await obj_temp.min().scalar()
    max_temp = await obj_temp.max().scalar()
    avg_temp = await obj_temp.mean().scalar()
    std_temp = await obj_temp.std().scalar()

    print("Temperature Analysis:")
    print(f"  Minimum:          {min_temp:.1f}°F")  # → 68.3°F
    print(f"  Maximum:          {max_temp:.1f}°F")  # → 76.2°F
    print(f"  Average:          {avg_temp:.1f}°F")  # → 72.6°F
    print(f"  Std Deviation:    {std_temp:.2f}°F")  # → 2.60°F
    print(f"  Temperature Range: {max_temp - min_temp:.1f}°F")
    # --8<-- [end:temperature]

    section("Example 5: Single value edge case")

    single_value = [42.0]
    obj_single = await create_object_from_value(single_value)
    print(f"Single value data: {single_value}\n")

    print(f"Minimum:          {await obj_single.min().array()}")  # → [42.0]
    print(f"Maximum:          {await obj_single.max().array()}")  # → [42.0]
    print(f"Sum:              {await obj_single.sum().array()}")  # → [42.0]
    print(f"Mean:             {await obj_single.mean().array()}")  # → [42.0]
    print(f"Std Deviation:    {await obj_single.std().array()} (no variation)")  # → [0.0]

    # Note: All objects created via context are automatically cleaned up when context exits
    section("Cleanup: All context-created objects will be cleaned up automatically")


async def amain():
    """Main entry point that creates object_context() and calls example."""
    async with object_context():
        await example()


if __name__ == "__main__":
    print("=" * 50)
    print("aaiclick Statistics Example")
    print("=" * 50)
    asyncio.run(amain())

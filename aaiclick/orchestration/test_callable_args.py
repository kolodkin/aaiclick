"""A task argument a worker cannot import by path or restore from JSON fails the call that passes it."""

import functools
import os
import re
import subprocess
import sys
from collections import deque
from typing import Any, Generic, TypeVar

import pytest
from pydantic import BaseModel, SecretStr

from aaiclick.data.object_context import create_object_from_value
from aaiclick.orchestration.decorators import job, task
from aaiclick.orchestration.execution.debug import ajob_test
from aaiclick.orchestration.models import JOB_COMPLETED, JOB_FAILED
from aaiclick.orchestration.operators import foreach, map, reduce


def identity(row, k: int = 1):
    return row


class Credentials(BaseModel):
    token: SecretStr


class KeyRing(BaseModel):
    keys: deque[SecretStr]


class Base(BaseModel):
    a: int = 1


class Extended(Base):
    b: int = 2


class Holding(BaseModel):
    base: Base


class Loose(BaseModel):
    value: Any


class Grid(BaseModel):
    cells: dict[tuple[int, int], int]


ItemT = TypeVar("ItemT")


class Box(BaseModel, Generic[ItemT]):
    item: ItemT


IntBox = Box[int]


class Holder:
    class Nested(BaseModel):
        k: int = 1

    def method(self, row):
        return row


def _make_local_model() -> BaseModel:
    class Local(BaseModel):
        k: int = 1

    return Local()


def _make_nested():
    def nested(row):
        return row

    return nested


UNIMPORTABLE = {
    "lambda": lambda row: row,
    "nested": _make_nested(),
    "bound_method": Holder().method,
    "partial": functools.partial(identity, k=2),
    "task_wrapped_lambda": task(lambda row: row),
    # Carries the qualname of ``identity``; a worker would import that instead.
    "wraps_closure": functools.wraps(identity)(_make_nested()),
}
CALLS = {
    "kwarg": lambda fn, data: call_fn(fn=fn),
    "map": map,
    "foreach": foreach,
    "reduce": reduce,
}


@task
async def make_data():
    return await create_object_from_value([1, 2, 3], aai_id=True)


@task
async def call_fn(fn) -> int:
    return fn(5)


@job("test_unimportable_callable")
def unimportable_callable_pipeline(kind: str, call: str):
    data = make_data()
    return [data, CALLS[call](UNIMPORTABLE[kind], data)]


# req: task, parallel, callable, rejected
@pytest.mark.parametrize("kind", list(UNIMPORTABLE))
@pytest.mark.parametrize(
    "call, arg",
    [
        pytest.param("kwarg", "fn", id="task_kwarg"),
        pytest.param("map", "cbk", id="map"),
        pytest.param("foreach", "cbk", id="foreach"),
        pytest.param("reduce", "cbk", id="reduce"),
    ],
)
async def test_unimportable_callable_fails_in_the_job_body(orch_ctx, kind, call, arg):
    """The job body that passes the callable fails, naming the argument, not a downstream task on import."""
    j = await ajob_test(unimportable_callable_pipeline, kind=kind, call=call)
    assert j.status == JOB_FAILED
    assert re.search(f"Argument '{arg}' got .* a module-level function is required", j.error or "")


@job("test_callable_job_kwarg")
def callable_kwarg_pipeline(fn):
    return call_fn(fn=fn)


# req: task, parallel, callable, rejected
async def test_unimportable_callable_job_kwarg_raises_on_submit(orch_ctx):
    with pytest.raises(TypeError, match="Argument 'fn' got .* a module-level function is required"):
        await callable_kwarg_pipeline(fn=lambda row: row)


# req: task, parallel, callable, module level
async def test_module_level_function_job_kwarg_runs(orch_ctx):
    j = await ajob_test(callable_kwarg_pipeline, fn=identity)
    assert j.status == JOB_COMPLETED, f"Job failed: {j.error}"


# req: task, values, model class, rejected
# req: task, values, model, not restorable
@pytest.mark.parametrize(
    "model, error",
    [
        pytest.param(
            Holder.Nested(), "Argument 'fn' got .* a module-level, non-generic model class", id="nested_class"
        ),
        pytest.param(
            _make_local_model(), "Argument 'fn' got .* a module-level, non-generic model class", id="local_class"
        ),
        pytest.param(IntBox(item=1), "Argument 'fn' got .* a module-level, non-generic model class", id="generic"),
        pytest.param(
            Credentials(token=SecretStr("t")), "Credentials cannot be passed .* would change token$", id="secret"
        ),
        pytest.param(
            KeyRing(keys=deque([SecretStr("t")])),
            "KeyRing cannot be passed .* would change keys$",
            id="secret_in_deque",
        ),
        # An ``Any`` field cannot turn the stored list back into a set.
        pytest.param(Loose(value={1, 2}), "Loose cannot be passed .* would change value$", id="untyped_set"),
        # Loads back as a plain ``Base``, without ``b``.
        pytest.param(Holding(base=Extended(b=9)), "Holding cannot be passed .* would change base$", id="subclass"),
        pytest.param(Grid(cells={(1, 2): 3}), "Grid cannot be passed between tasks", id="tuple_key"),
    ],
)
async def test_unusable_model_job_kwarg_raises_on_submit(orch_ctx, model, error):
    with pytest.raises(TypeError, match=error):
        await callable_kwarg_pipeline(fn=model)


SCRIPT = """
from pydantic import BaseModel
from aaiclick.orchestration import task

class Config(BaseModel):
    k: int = 1

@task
def use(config): ...

print(use(config=Config()).kwargs["config"]["type"])
"""


# req: task, values, model class, script
def test_model_defined_in_the_submitting_script_is_importable_by_a_worker(tmp_path):
    """Needs a real ``__main__``, and a second process to import the stored path as a worker does."""
    script = tmp_path / "submit_script.py"
    script.write_text(SCRIPT)
    # Both entries: a worker does not get the script's folder for free, and the cwd may contain it (a longer, valid path).
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(tmp_path), os.getcwd()])}
    submitted = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, env=env)
    assert submitted.returncode == 0, submitted.stderr

    module, _, name = submitted.stdout.strip().rpartition(".")
    load = f"import importlib; getattr(importlib.import_module({module!r}), {name!r})"
    loaded = subprocess.run([sys.executable, "-c", load], capture_output=True, text=True, env=env)
    assert loaded.returncode == 0, loaded.stderr

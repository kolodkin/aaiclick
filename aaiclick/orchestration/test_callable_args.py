"""A callable or pydantic model task argument must be importable by path, or the call that passes it fails."""

import functools
import os
import re
import subprocess
import sys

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


class Holder:
    class Nested(BaseModel):
        k: int = 1

    def method(self, row):
        return row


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


# req: user_guide/orchestration/parallel_operators/module-level-callbacks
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


# req: user_guide/orchestration/parallel_operators/module-level-callbacks
async def test_unimportable_callable_job_kwarg_raises_on_submit(orch_ctx):
    with pytest.raises(TypeError, match="Argument 'fn' got .* a module-level function is required"):
        await callable_kwarg_pipeline(fn=lambda row: row)


async def test_module_level_function_job_kwarg_runs(orch_ctx):
    j = await ajob_test(callable_kwarg_pipeline, fn=identity)
    assert j.status == JOB_COMPLETED, f"Job failed: {j.error}"


# req: user_guide/task_api_python/model-arguments
@pytest.mark.parametrize(
    "model, error",
    [
        pytest.param(Holder.Nested(), "Argument 'fn' got .* a module-level model class is required", id="nested_class"),
        pytest.param(Credentials(token=SecretStr("t")), "secret field cannot be passed between tasks", id="secret"),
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


# req: user_guide/task_api_python/model-arguments
def test_model_defined_in_the_submitting_script_is_stored_by_module(tmp_path):
    """Needs a real ``__main__``: the stored path is what a worker process imports."""
    script = tmp_path / "submit_script.py"
    script.write_text(SCRIPT)
    done = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": os.getcwd()},
    )
    assert done.stdout.strip() == "submit_script.Config", done.stderr

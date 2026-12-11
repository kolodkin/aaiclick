"""Task cache directories: a global and a per-job folder that outlive a task.

See docs/designs/orchestration.md — "Cache Directories".

Pure path and environment logic, no database access: the types a task
declares, where each scope lives on the worker and inside a container, and
the fragments each runner adds to its launch command.
"""

from __future__ import annotations

import inspect
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import ClassVar, Literal, NamedTuple, get_type_hints

from aaiclick.backend import get_root

# --- worker settings ---------------------------------------------------------
ENV_CACHE_DIR = "AAICLICK_CACHE_DIR"
ENV_DOCKER_CACHE_DIR = "AAICLICK_DOCKER_CACHE_DIR"
ENV_K8S_CACHE_PVC = "AAICLICK_K8S_CACHE_PVC"

# --- set for a task ----------------------------------------------------------
ENV_CACHE_GLOBAL_DIR = "AAICLICK_CACHE_GLOBAL_DIR"
ENV_CACHE_JOB_DIR = "AAICLICK_CACHE_JOB_DIR"

# Under /tmp: writable for a non-root image when no volume is mounted, and
# outside AAICLICK_IO_DIR, which docker copies back whole.
CONTAINER_CACHE_GLOBAL = "/tmp/aaiclick-cache/global"
CONTAINER_CACHE_JOB = "/tmp/aaiclick-cache/job"
CONTAINER_CACHE_ENV = {ENV_CACHE_GLOBAL_DIR: CONTAINER_CACHE_GLOBAL, ENV_CACHE_JOB_DIR: CONTAINER_CACHE_JOB}

SCOPE_GLOBAL = "global"
SCOPE_JOB = "job"
CacheScope = Literal["global", "job"]

_NAME = re.compile(r"[A-Za-z0-9._-]+")


class CacheDirectory:
    """A cache folder the framework hands to a task; use ``GlobalCache`` or ``JobCache``.

    As a task parameter's default it is a request (``GlobalCache("clip")``:
    the folder ``clip`` of the global scope); the instance the task receives
    is bound to a real directory.
    """

    scope: ClassVar[CacheScope]

    def __init__(self, name: str | None = None, *, path: Path | None = None) -> None:
        if type(self) is CacheDirectory:
            raise TypeError("CacheDirectory is abstract; use GlobalCache or JobCache")
        if name is not None and (not _NAME.fullmatch(name) or name in (".", "..")):
            raise ValueError(f"cache name {name!r} must be one path segment of letters, digits, '.', '_' or '-'")
        self.name = name
        self._path = path

    @property
    def path(self) -> Path:
        """The directory; it exists. Raises ``RuntimeError`` outside a task."""
        if self._path is None:
            raise RuntimeError(
                f"{self!r} is not bound to a directory: the framework binds it when it runs the task; "
                f"in a direct call pass {type(self).__name__}(path=...)"
            )
        return self._path

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"


class GlobalCache(CacheDirectory):
    """Shared by every job, kept until an operator removes it."""

    scope = SCOPE_GLOBAL


class JobCache(CacheDirectory):
    """Shared by one job's tasks, removed after the job ends."""

    scope = SCOPE_JOB


class ScopeDirs(NamedTuple):
    """The two scope roots as one process sees them."""

    global_dir: Path
    job_dir: Path


def cache_root() -> Path:
    """The cache root as the worker sees it (``AAICLICK_CACHE_DIR``)."""
    return Path(os.environ.get(ENV_CACHE_DIR) or get_root() / "cache")


def host_scope_dirs(job_id: int) -> ScopeDirs:
    """Scope roots under the worker's cache root."""
    root = cache_root()
    return ScopeDirs(root / "global", root / "jobs" / str(job_id))


def task_scope_dirs(job_id: int) -> ScopeDirs:
    """Scope roots as the running task sees them: the paths its runner set
    in a container, the worker's own otherwise. Tasks of several jobs share
    one environment in a worker process, so the job root is computed there."""
    global_dir = os.environ.get(ENV_CACHE_GLOBAL_DIR)
    job_dir = os.environ.get(ENV_CACHE_JOB_DIR)
    if global_dir and job_dir:
        return ScopeDirs(Path(global_dir), Path(job_dir))
    return host_scope_dirs(job_id)


def make_shared_dir(path: Path) -> None:
    """Create ``path`` world-writable, so an image running as any uid can
    write it. Missing parents get the default mode; an existing ``path`` is
    left as it is (it may belong to another uid)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.mkdir()
    except FileExistsError:
        return
    path.chmod(0o777)


def _shared_with_containers() -> bool:
    """Whether folders created here are also written by container tasks of
    other uids: inside a container, or on a worker with a cache volume."""
    return any(os.environ.get(var) for var in (ENV_CACHE_GLOBAL_DIR, ENV_DOCKER_CACHE_DIR, ENV_K8S_CACHE_PVC))


def cache_params(func: Callable) -> dict[str, CacheDirectory]:
    """The parameters of ``func`` the framework fills, by name: one whose
    default is a cache, or whose annotation is ``GlobalCache`` / ``JobCache``
    (the scope root). The value is the request, not yet bound."""
    try:
        hints = get_type_hints(func)
    except Exception:
        # An annotation that cannot be evaluated: caches carried by a default still count.
        hints = {}
    found: dict[str, CacheDirectory] = {}
    for name, param in inspect.signature(func).parameters.items():
        hint = hints.get(name)
        if isinstance(param.default, CacheDirectory):
            found[name] = param.default
        elif isinstance(hint, type) and issubclass(hint, CacheDirectory) and hint is not CacheDirectory:
            found[name] = hint()
    return found


def bind_caches(func: Callable, job_id: int) -> dict[str, CacheDirectory]:
    """Kwargs for the cache parameters of ``func``, each bound to its
    directory, which is created here."""
    params = cache_params(func)
    if not params:
        return {}
    dirs = task_scope_dirs(job_id)
    bound: dict[str, CacheDirectory] = {}
    for param, request in params.items():
        path = dirs.global_dir if request.scope == SCOPE_GLOBAL else dirs.job_dir
        if request.name:
            path = path / request.name
        if _shared_with_containers():
            make_shared_dir(path)
        else:
            path.mkdir(parents=True, exist_ok=True)
        bound[param] = type(request)(request.name, path=path)
    return bound

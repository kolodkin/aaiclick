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
from contextlib import suppress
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

CACHE_VOLUME = "aaiclick-cache"

CacheScope = Literal["global", "job"]
SCOPE_GLOBAL: CacheScope = "global"
SCOPE_JOB: CacheScope = "job"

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


def make_scope_dir(path: Path) -> None:
    """Create a scope root world-writable, and open up one made earlier with
    the default mode. Unlike a named folder, no task container can replace a
    scope root (it is the mount point), so ``chmod`` on an existing one is safe."""
    make_shared_dir(path)
    # Another uid's folder: a mount seen from inside a container.
    with suppress(OSError):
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
    shared = _shared_with_containers()
    bound: dict[str, CacheDirectory] = {}
    for param, request in params.items():
        scope_dir = dirs.global_dir if request.scope == SCOPE_GLOBAL else dirs.job_dir
        path = scope_dir / request.name if request.name else scope_dir
        if shared:
            # A container of another job could point the name at any path of this host.
            if path.is_symlink():
                raise RuntimeError(f"cache folder {str(path)!r} is a symlink; remove it")
            make_scope_dir(scope_dir)
            make_shared_dir(path)
        else:
            path.mkdir(parents=True, exist_ok=True)
        bound[param] = type(request)(request.name, path=path)
    return bound


def subprocess_cache_env(job_id: int) -> dict[str, str]:
    """The two task variables for a process the worker spawns on its own host."""
    dirs = host_scope_dirs(job_id)
    return {ENV_CACHE_GLOBAL_DIR: str(dirs.global_dir), ENV_CACHE_JOB_DIR: str(dirs.job_dir)}


def _container_cache_configured() -> bool:
    return bool(os.environ.get(ENV_DOCKER_CACHE_DIR) or os.environ.get(ENV_K8S_CACHE_PVC))


def prepare_host_scope_dirs(job_id: int) -> None:
    """Create the job's two scope folders before a container launch, when a
    cache volume is configured: a bind-mount or ``subPath`` source the
    runtime creates itself would be root-owned and unwritable for the image."""
    if _container_cache_configured():
        for folder in host_scope_dirs(job_id):
            make_scope_dir(folder)


def docker_cache_flags(job_id: int) -> list[str]:
    """``docker run`` / ``docker create`` flags: the two task variables, plus
    one bind mount per scope when ``AAICLICK_DOCKER_CACHE_DIR`` is set."""
    flags = [flag for var, path in CONTAINER_CACHE_ENV.items() for flag in ("-e", f"{var}={path}")]
    host = (os.environ.get(ENV_DOCKER_CACHE_DIR) or "").rstrip("/")
    if host:
        flags += ["-v", f"{host}/global:{CONTAINER_CACHE_GLOBAL}", "-v", f"{host}/jobs/{job_id}:{CONTAINER_CACHE_JOB}"]
    return flags


class PodCache(NamedTuple):
    """What a Pod's ``task`` container and spec gain for the cache."""

    env: list[dict]
    volume_mounts: list[dict]
    volumes: list[dict]


def pod_cache(job_id: int) -> PodCache:
    """The two task variables, plus the claim ``AAICLICK_K8S_CACHE_PVC``
    mounted once per scope by ``subPath`` when it is set."""
    env = [{"name": var, "value": path} for var, path in CONTAINER_CACHE_ENV.items()]
    claim = os.environ.get(ENV_K8S_CACHE_PVC)
    if not claim:
        return PodCache(env, [], [])
    mounts = [
        {"name": CACHE_VOLUME, "mountPath": CONTAINER_CACHE_GLOBAL, "subPath": "global"},
        {"name": CACHE_VOLUME, "mountPath": CONTAINER_CACHE_JOB, "subPath": f"jobs/{job_id}"},
    ]
    return PodCache(env, mounts, [{"name": CACHE_VOLUME, "persistentVolumeClaim": {"claimName": claim}}])


def validate_cache_config(container_cache: bool) -> None:
    """Fail worker startup on an unusable cache setup.

    Raises ``ValueError`` naming the variable: ``AAICLICK_DOCKER_CACHE_DIR``
    when it is not an absolute path free of ``:`` and ``,`` (it goes into a
    ``-v`` flag verbatim), and ``AAICLICK_CACHE_DIR`` when ``container_cache``
    (this worker's runner mounts the cache) and the root is not set, does not
    exist or is not writable: the worker must see the volume the tasks get."""
    docker_dir = os.environ.get(ENV_DOCKER_CACHE_DIR)
    if docker_dir and (not docker_dir.startswith("/") or ":" in docker_dir or "," in docker_dir):
        raise ValueError(f"{ENV_DOCKER_CACHE_DIR}={docker_dir!r} must be an absolute host path without ':' or ','")
    if container_cache:
        if not os.environ.get(ENV_CACHE_DIR):
            raise ValueError(f"{ENV_CACHE_DIR} must be set to where this worker sees the task cache volume")
        root = cache_root()
        if not root.is_dir():
            raise ValueError(f"{ENV_CACHE_DIR}: cache root {str(root)!r} does not exist; mount the cache volume there")
        if not os.access(root, os.W_OK):
            raise ValueError(f"{ENV_CACHE_DIR}: cache root {str(root)!r} is not writable by the worker")

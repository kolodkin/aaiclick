"""Image-source resolution and docker build helpers.

See docs/designs/orchestration.md — "Runners & Entry Types", "Image source".

Resolves a run's image source (run kwarg → RegisteredJob default → git
auto-detect) for stamping onto the entry task, and houses small primitives
used by the build task and host runner.
"""

from __future__ import annotations

import hashlib
import os
import posixpath
import re
from typing import Literal, NamedTuple

from .execution import cli
from .models import RegisteredJob
from .runner_config import (
    IMAGE_BUILD,
    IMAGE_PREBUILT,
    ImageBuild,
    ImageKind,
    ImagePrebuilt,
    ImageSourceT,
    build_requested,
)

BUILD_MODE_REGISTRY = "registry"
BUILD_MODE_LOCAL = "local"
BuildMode = Literal["registry", "local"]


class GitDetectionError(RuntimeError):
    """Raised when auto-detecting git_remote/git_sha/git_branch fails."""


async def _git(*args: str) -> str:
    rc, stdout, stderr = await cli.run("git", *args, check=False, stream=False)
    if rc != 0:
        raise GitDetectionError(f"git {' '.join(args)} failed (exit {rc}): {stderr.strip()}")
    return stdout.strip()


async def auto_detect_git_remote() -> str:
    """Read the working directory's ``origin`` remote URL."""
    return await _git("config", "--get", "remote.origin.url")


async def auto_detect_git_sha() -> str:
    """Read the working directory's ``HEAD`` SHA, refusing dirty trees
    and unpushed commits.

    A docker job is reproducible only when the SHA exists on the remote
    that the build task will clone from — otherwise the build will fail
    halfway through with a confusing 'commit not found' error."""
    status = await _git("status", "--porcelain")
    if status:
        raise GitDetectionError(
            "git working tree is dirty; commit or stash before submitting "
            "a docker-runner job, or pass git_sha= explicitly"
        )
    sha = await _git("rev-parse", "HEAD")
    try:
        await _git("branch", "--remotes", "--contains", sha)
    except GitDetectionError as e:
        raise GitDetectionError(
            f"HEAD ({sha[:8]}) is not pushed to any remote; push the "
            "branch before submitting a docker-runner job, or pass "
            "git_sha= explicitly"
        ) from e
    return sha


async def auto_detect_git_branch() -> str | None:
    """Read the current branch name, returning ``None`` on detached HEAD."""
    branch = await _git("rev-parse", "--abbrev-ref", "HEAD")
    return None if branch == "HEAD" else branch


class RemoteHead(NamedTuple):
    """A commit on a remote and the branch it was read from (``None`` for a
    detached HEAD)."""

    sha: str
    branch: str | None


async def resolve_remote_head(remote: str, branch: str | None) -> RemoteHead:
    """Head of ``branch`` (default branch when ``None``) via ``git ls-remote``.

    Never reads the working tree: the submitter (CLI, API server, scheduler)
    may have no checkout, or one of a different repo."""
    ref = "HEAD" if branch is None else f"refs/heads/{branch}"
    out = await _git("ls-remote", "--symref", "--end-of-options", remote, ref)
    sha: str | None = None
    for line in out.splitlines():
        value, _, name = line.partition("\t")
        if name != ref:
            continue
        if value.startswith("ref: refs/heads/"):
            branch = value.removeprefix("ref: refs/heads/")
        else:
            sha = value
    if sha is None:
        raise GitDetectionError(f"{ref} not found on {remote!r}")
    return RemoteHead(sha=sha, branch=branch)


def get_registry() -> str | None:
    """The configured image registry (``AAICLICK_REGISTRY``), or None.

    Owns the tag prefix and the pull/push decisions; ``get_build_mode`` owns
    the registry-vs-local choice a build task makes."""
    return os.environ.get("AAICLICK_REGISTRY") or None


def get_registry_insecure() -> bool:
    """Whether builds push to ``AAICLICK_REGISTRY`` over plain HTTP
    (``AAICLICK_REGISTRY_INSECURE``), for a registry without TLS that is not
    ``localhost``. Pulls need the same setting on each host's runtime."""
    return (os.environ.get("AAICLICK_REGISTRY_INSECURE") or "").strip().lower() in ("1", "true", "yes")


def get_buildkit_addr() -> str:
    """The buildkitd every build runs on (``AAICLICK_BUILDKIT_ADDR``, e.g.
    ``tcp://buildkitd:1234``). Raises when unset: builds never fall back to
    the host docker daemon."""
    addr = os.environ.get("AAICLICK_BUILDKIT_ADDR")
    if not addr:
        raise RuntimeError(
            "AAICLICK_BUILDKIT_ADDR is not set on this worker, but this job builds its image from source. "
            "Point it at a buildkitd (e.g. tcp://buildkitd:1234), or submit the job with a prebuilt image (image=...)."
        )
    return addr


_CHILD_REMOTE_SCHEME = re.compile(r"^(https://|git@[^:/]+:)")
# git's HTTP client normalises ``..``, and a server may decode ``%2F`` / ``\`` into
# separators, either of which walks out of a prefix; plain remotes need none of them.
_UNSAFE_REMOTE = re.compile(r"(^|[/:])\.\.(/|$)|[%\\]")


def check_child_build_remote(remote: str | None, parent_remote: str | None) -> None:
    """Admit a shell/jvm child's build remote: the parent's own build repo
    (trusted, any scheme), or one under a prefix in
    ``AAICLICK_CHILD_BUILD_REMOTES`` over ``https://`` or ``git@host:`` only. The worker clones it with its own git credentials
    and network, so the container must not pick an arbitrary one.

    Raises:
        ValueError: naming the remote and the setting.
    """
    # A prefix always ends on a path boundary, so ``myorg`` does not admit ``myorg-evil``.
    prefixes = [
        p if p.endswith(("/", ":")) else f"{p}/"
        for p in (p.strip() for p in os.environ.get("AAICLICK_CHILD_BUILD_REMOTES", "").split(","))
        if p
    ]
    if remote and remote == parent_remote:
        return
    if remote and _CHILD_REMOTE_SCHEME.match(remote) and not _UNSAFE_REMOTE.search(remote):
        if remote.startswith(tuple(prefixes)):
            return
    raise ValueError(
        f"a shell/jvm task may build only its own repo or a remote listed in "
        f"AAICLICK_CHILD_BUILD_REMOTES (https:// or git@host:); got {remote!r}"
    )


def get_build_mode() -> BuildMode:
    """Which of the two mutually exclusive build modes the worker runs in.

    ``AAICLICK_REGISTRY=<host>`` → ``"registry"``: the build task pushes and
    every host pulls. ``AAICLICK_LOCAL_BUILD=<any>`` → ``"local"``: the build
    task leaves the image in this host's daemon (single-host deployments).
    Both or neither set is a configuration error, raised here so the build
    task fails loudly rather than guessing."""
    registry = get_registry() is not None
    local = bool(os.environ.get("AAICLICK_LOCAL_BUILD"))
    if registry and local:
        raise RuntimeError("AAICLICK_REGISTRY and AAICLICK_LOCAL_BUILD are mutually exclusive; set exactly one")
    if registry:
        return BUILD_MODE_REGISTRY
    if local:
        return BUILD_MODE_LOCAL
    raise RuntimeError(
        "no image build mode configured: set AAICLICK_REGISTRY=<host> so built images are pushed "
        "for every worker to pull, or AAICLICK_LOCAL_BUILD=1 to keep them in this host's docker daemon"
    )


def _dockerfile(source: ImageBuild) -> str:
    """The Dockerfile path normalised, so every spelling of the default is one image."""
    return posixpath.normpath(source.dockerfile or "Dockerfile")


def compute_image_tag(source: ImageBuild) -> str:
    """``[<registry>/]aaiclick-job:<sha>``, plus ``-<dockerfile>`` when a
    Dockerfile other than the default is named: the same commit built from two
    Dockerfiles is two images. Characters a tag cannot hold become ``-``."""
    registry = get_registry()
    prefix = f"{registry}/" if registry else ""
    tag = source.git_sha
    dockerfile = _dockerfile(source)
    if dockerfile != "Dockerfile":
        tag += "-" + re.sub(r"[^A-Za-z0-9_.-]+", "-", dockerfile)[:80]
    return f"{prefix}aaiclick-job:{tag}"


def image_key(source: ImageBuild) -> str:
    """Stable sha256 identity of a build image over ``(git_remote, git_sha,
    dockerfile)``. ``git_branch`` is deliberately excluded — it does not change
    the built image, only where the SHA was found. This is the dedup key for
    ``build_tasks``."""
    parts = "\x00".join([source.git_remote, source.git_sha, _dockerfile(source)])
    return hashlib.sha256(parts.encode("utf-8")).hexdigest()


def requested_image_kind(
    registered: RegisteredJob | None,
    *,
    image: str | None = None,
    build: bool = False,
    git_remote: str | None = None,
    git_sha: str | None = None,
    git_branch: str | None = None,
    dockerfile: str | None = None,
) -> ImageKind | None:
    """Which image source a run asks for, or None for a host subprocess.
    Pure — no git, no I/O — so callers can gate on it before resolving.

    First match wins: run ``image`` → prebuilt; run ``build`` or any build
    modifier (``git_*`` / ``dockerfile``) → build; registration ``image`` →
    prebuilt; registration ``build`` → build; else None."""
    if image is not None:
        return IMAGE_PREBUILT
    if build_requested(build, git_remote, git_sha, git_branch, dockerfile):
        return IMAGE_BUILD
    if registered is None:
        return None
    if registered.image is not None:
        return IMAGE_PREBUILT
    return IMAGE_BUILD if registered.build else None


async def resolve_image_source(
    registered: RegisteredJob | None,
    *,
    image: str | None = None,
    build: bool = False,
    git_remote: str | None = None,
    git_sha: str | None = None,
    git_branch: str | None = None,
    dockerfile: str | None = None,
) -> ImageSourceT | None:
    """Resolve the image source a run's entry task is stamped with, or None
    for a host subprocess (``requested_image_kind`` decides which). Build
    coordinates fall through run kwarg → registration default → git
    auto-detect. A missing ``git_sha`` resolves on the remote
    (``resolve_remote_head``); the working tree is read only when the remote
    is unknown too."""
    kind = requested_image_kind(
        registered,
        image=image,
        build=build,
        git_remote=git_remote,
        git_sha=git_sha,
        git_branch=git_branch,
        dockerfile=dockerfile,
    )
    if kind is None:
        return None
    if kind == IMAGE_PREBUILT:
        tag = image if image is not None else registered.image if registered is not None else None
        if tag is None:  # unreachable: requested_image_kind saw a tag
            raise RuntimeError("prebuilt image source without an image tag")
        return ImagePrebuilt(image_tag=tag)

    remote = git_remote
    if remote is None and registered is not None:
        remote = registered.git_remote
    sha = git_sha
    branch = git_branch
    if remote is None:
        remote = await auto_detect_git_remote()
        if sha is None:
            sha = await auto_detect_git_sha()
        if branch is None:
            branch = await auto_detect_git_branch()
    elif sha is None:
        sha, branch = await resolve_remote_head(remote, branch)
    dfile = dockerfile
    if dfile is None and registered is not None:
        dfile = registered.dockerfile
    return ImageBuild(git_remote=remote, git_sha=sha, git_branch=branch, dockerfile=dfile)


def add_host_flags(env_var: str) -> list[str]:
    """``--add-host`` flags for the comma-separated entries in ``env_var``.

    Used by both the build task and the host runner to let containers
    reach services on the host (e.g. a CI-local pypiserver / ClickHouse
    on ``host.docker.internal``). Empty / unset → no flags."""
    flags: list[str] = []
    for entry in (os.environ.get(env_var) or "").split(","):
        entry = entry.strip()
        if entry:
            flags.extend(["--add-host", entry])
    return flags


# ``docker run`` flags a job may set: compute, memory and process limits, plus
# ``--gpus``, which grants devices the way a Pod's GPU request does. An
# allowlist, not a shape check: any other flag (``--privileged``, ``--volume``,
# ``--pid``) would hand an API admin the worker host.
DOCKER_RESOURCE_FLAGS = frozenset(
    {
        "cpus",
        "cpu-shares",
        "cpu-period",
        "cpu-quota",
        "cpuset-cpus",
        "cpuset-mems",
        "memory",
        "memory-swap",
        "memory-reservation",
        "memory-swappiness",
        "pids-limit",
        "shm-size",
        "gpus",
        "ulimit",
        "blkio-weight",
    }
)


class _DockerDefault(NamedTuple):
    value: str
    yields_to: frozenset[str]


# Besides its own key, a default yields to these: docker rejects ``--cpus``
# beside a CFS flag, a pinned cpuset asks for its own cores, and a 1g
# ``--memory`` can sit below a reservation. ``memory-swap`` keeps the memory
# default: docker needs ``--memory`` beside it.
DOCKER_DEFAULTS = {
    "cpus": _DockerDefault("1", frozenset({"cpu-period", "cpu-quota", "cpuset-cpus"})),
    "memory": _DockerDefault("1g", frozenset({"memory-reservation"})),
}


def resource_flags(resources: dict | None) -> list[str]:
    """``--key value`` for each ``resources`` entry over ``DOCKER_DEFAULTS``,
    verbatim; a default whose ``yields_to`` key is set is left out. Keys must
    be in ``DOCKER_RESOURCE_FLAGS`` and values scalar, else ``ValueError``."""
    resources = resources or {}
    defaults = {k: d.value for k, d in DOCKER_DEFAULTS.items() if not d.yields_to & resources.keys()}
    flags: list[str] = []
    for key, value in {**defaults, **resources}.items():
        if key not in DOCKER_RESOURCE_FLAGS:
            raise ValueError(
                f"resources.{key!r} is not a docker resource flag; expected one of {sorted(DOCKER_RESOURCE_FLAGS)}"
            )
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            raise ValueError(f"resources.{key!r} value {value!r} is not a scalar")
        flags.extend([f"--{key}", str(value)])
    return flags

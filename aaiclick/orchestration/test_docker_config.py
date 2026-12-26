import subprocess
from unittest.mock import AsyncMock

import pytest

from aaiclick.orchestration import docker_config
from aaiclick.orchestration.docker_config import (
    BUILD_MODE_LOCAL,
    BUILD_MODE_REGISTRY,
    GitDetectionError,
    RemoteHead,
    check_child_build_remote,
    compute_image_tag,
    get_build_mode,
    get_buildkit_addr,
    image_key,
    resolve_image_source,
    resolve_remote_head,
    resource_flags,
)
from aaiclick.orchestration.models import RegisteredJob
from aaiclick.orchestration.runner_config import ImageBuild, ImagePrebuilt


# req: designs/orchestration/build-task-injection
def test_image_key_stable_and_distinguishes_fields():
    a = ImageBuild(git_remote="git@x:r.git", git_sha="a" * 40, dockerfile=None)
    a_again = ImageBuild(git_remote="git@x:r.git", git_sha="a" * 40, git_branch="ignored", dockerfile=None)
    b = ImageBuild(git_remote="git@x:r.git", git_sha="b" * 40, dockerfile=None)
    c = ImageBuild(git_remote="git@x:r.git", git_sha="a" * 40, dockerfile="Dockerfile.gpu")

    assert len(image_key(a)) == 64
    assert image_key(a) == image_key(a_again)  # git_branch is not part of identity
    assert image_key(a) != image_key(b)  # sha matters
    assert image_key(a) != image_key(c)  # dockerfile matters


# req: user_guide/orchestration/runners/build-modes, designs/orchestration/build-modes
@pytest.mark.parametrize(
    "registry, local_build, expected",
    [
        pytest.param("registry.example:5000", "", BUILD_MODE_REGISTRY, id="registry"),
        pytest.param("", "1", BUILD_MODE_LOCAL, id="local"),
        pytest.param("", "0", BUILD_MODE_LOCAL, id="local-any-value"),
    ],
)
def test_get_build_mode(monkeypatch, registry, local_build, expected):
    monkeypatch.setenv("AAICLICK_REGISTRY", registry)
    monkeypatch.setenv("AAICLICK_LOCAL_BUILD", local_build)
    assert get_build_mode() == expected


# req: user_guide/orchestration/runners/build-mode-required, designs/orchestration/build-modes
@pytest.mark.parametrize(
    "registry, local_build, match",
    [
        # both set: the two modes are mutually exclusive
        pytest.param("registry.example:5000", "1", "mutually exclusive", id="both"),
        # neither set: the error names both vars so the operator knows the choice
        pytest.param("", "", r"AAICLICK_REGISTRY.*AAICLICK_LOCAL_BUILD", id="neither"),
    ],
)
def test_get_build_mode_rejects_ambiguous_env(monkeypatch, registry, local_build, match):
    monkeypatch.setenv("AAICLICK_REGISTRY", registry)
    monkeypatch.setenv("AAICLICK_LOCAL_BUILD", local_build)
    with pytest.raises(RuntimeError, match=match):
        get_build_mode()


# req: image, source, order, run image
# req: image, source, order, run build
# req: image, source, order, registered image
# req: image, source, order, registered build
# req: image, source, order, none
# req: image, source, defaults, remote
# req: image, source, defaults, commit
# req: image, source, defaults, branch
# req: image, source, defaults, at submission
# req: image, source, defaults, build on
@pytest.mark.parametrize(
    "registered, kwargs, expected",
    [
        pytest.param(None, {}, None, id="nothing-subprocess"),
        pytest.param(None, {"image": "python:3.12"}, ImagePrebuilt(image_tag="python:3.12"), id="run-image"),
        pytest.param(
            None,
            {"build": True},
            ImageBuild(git_remote="git@auto:r.git", git_sha="c" * 40, git_branch="auto"),
            id="run-build-autodetect",
        ),
        pytest.param(
            None,
            {"git_sha": "b" * 40},
            ImageBuild(git_remote="git@auto:r.git", git_sha="b" * 40, git_branch="auto"),
            id="run-modifier-implies-build",
        ),
        pytest.param(
            RegisteredJob(name="r", entrypoint="m.f", image="ghcr.io/x/y:1"),
            {},
            ImagePrebuilt(image_tag="ghcr.io/x/y:1"),
            id="registered-image",
        ),
        pytest.param(
            RegisteredJob(name="r", entrypoint="m.f", build=True, git_remote="git@reg:r.git", dockerfile="D"),
            {},
            ImageBuild(git_remote="git@reg:r.git", git_sha="d" * 40, git_branch="remote-main", dockerfile="D"),
            id="registered-build-resolves-remote-head",
        ),
        pytest.param(
            RegisteredJob(name="r", entrypoint="m.f", build=True, git_remote="git@reg:r.git"),
            {"image": "python:3.12"},
            ImagePrebuilt(image_tag="python:3.12"),
            id="run-image-outranks-registered-build",
        ),
        pytest.param(
            RegisteredJob(name="r", entrypoint="m.f", image="ghcr.io/x/y:1"),
            {"build": True},
            ImageBuild(git_remote="git@auto:r.git", git_sha="c" * 40, git_branch="auto"),
            id="run-build-outranks-registered-image",
        ),
        pytest.param(
            RegisteredJob(name="r", entrypoint="m.f", build=True, git_remote="git@reg:r.git", dockerfile="D"),
            {"git_remote": "git@override:r.git", "git_sha": "b" * 40},
            ImageBuild(git_remote="git@override:r.git", git_sha="b" * 40, git_branch=None, dockerfile="D"),
            id="run-modifiers-override-registered-defaults",
        ),
        pytest.param(
            None,
            {"git_remote": "git@sandbox:r.git"},
            ImageBuild(git_remote="git@sandbox:r.git", git_sha="d" * 40, git_branch="remote-main"),
            id="run-remote-without-sha-resolves-remote-head",
        ),
        pytest.param(
            None,
            {"git_remote": "git@sandbox:r.git", "git_branch": "feature"},
            ImageBuild(git_remote="git@sandbox:r.git", git_sha="d" * 40, git_branch="feature"),
            id="run-remote-and-branch-without-sha-resolves-branch-head",
        ),
    ],
)
async def test_resolve_image_source(monkeypatch, registered, kwargs, expected):
    monkeypatch.setattr(docker_config, "auto_detect_git_remote", AsyncMock(return_value="git@auto:r.git"))
    monkeypatch.setattr(docker_config, "auto_detect_git_sha", AsyncMock(return_value="c" * 40))
    monkeypatch.setattr(docker_config, "auto_detect_git_branch", AsyncMock(return_value="auto"))

    async def fake_remote_head(remote: str, branch: str | None) -> RemoteHead:
        return RemoteHead(sha="d" * 40, branch=branch or "remote-main")

    monkeypatch.setattr(docker_config, "resolve_remote_head", fake_remote_head)
    assert await resolve_image_source(registered, **kwargs) == expected


# req: image, source, defaults, working tree
async def test_resolve_image_source_known_remote_never_reads_working_tree(monkeypatch):
    """A sandbox URL names a repo the submitter's cwd need not contain: the
    scheduler or an API server has no working tree at all."""
    tree = AsyncMock(side_effect=GitDetectionError("not a git repository"))
    monkeypatch.setattr(docker_config, "auto_detect_git_remote", tree)
    monkeypatch.setattr(docker_config, "auto_detect_git_sha", tree)
    monkeypatch.setattr(docker_config, "auto_detect_git_branch", tree)
    monkeypatch.setattr(docker_config, "resolve_remote_head", AsyncMock(return_value=RemoteHead("d" * 40, "main")))
    source = await resolve_image_source(None, git_remote="git@sandbox:r.git")
    assert source == ImageBuild(git_remote="git@sandbox:r.git", git_sha="d" * 40, git_branch="main")
    tree.assert_not_awaited()


def _git(*args: str, cwd: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def remote_repo(tmp_path):
    """A bare-ish local repo with ``main`` (two commits) and ``feature`` (one more)."""
    repo = tmp_path / "remote"
    repo.mkdir()
    _git("init", "--quiet", "--initial-branch=main", cwd=str(repo))
    _git("config", "user.email", "t@example.com", cwd=str(repo))
    _git("config", "user.name", "t", cwd=str(repo))
    (repo / "a").write_text("1")
    _git("add", "a", cwd=str(repo))
    _git("commit", "--quiet", "-m", "one", cwd=str(repo))
    main_sha = _git("rev-parse", "HEAD", cwd=str(repo))
    _git("checkout", "--quiet", "-b", "feature", cwd=str(repo))
    (repo / "b").write_text("2")
    _git("add", "b", cwd=str(repo))
    _git("commit", "--quiet", "-m", "two", cwd=str(repo))
    feature_sha = _git("rev-parse", "HEAD", cwd=str(repo))
    _git("checkout", "--quiet", "main", cwd=str(repo))
    return str(repo), main_sha, feature_sha


# req: designs/orchestration/private-repo-split
# req: image, source, defaults, branch
async def test_resolve_remote_head_default_branch(remote_repo):
    url, main_sha, _ = remote_repo
    assert await resolve_remote_head(url, None) == RemoteHead(sha=main_sha, branch="main")


# req: designs/orchestration/private-repo-split
async def test_resolve_remote_head_named_branch(remote_repo):
    url, _, feature_sha = remote_repo
    assert await resolve_remote_head(url, "feature") == RemoteHead(sha=feature_sha, branch="feature")


async def test_resolve_remote_head_missing_branch(remote_repo):
    url, _, _ = remote_repo
    with pytest.raises(GitDetectionError, match="no-such-branch"):
        await resolve_remote_head(url, "no-such-branch")


async def test_resolve_remote_head_unreachable_remote(tmp_path):
    with pytest.raises(GitDetectionError, match="ls-remote"):
        await resolve_remote_head(str(tmp_path / "nowhere"), None)


# req: designs/orchestration/build-modes
@pytest.mark.parametrize(
    "dockerfile, suffix",
    [
        pytest.param(None, "", id="default"),
        pytest.param("Dockerfile", "", id="explicit-default"),
        pytest.param("./Dockerfile", "", id="dot-default"),
        pytest.param("docker/gpu.Dockerfile", "-docker-gpu.Dockerfile", id="named"),
    ],
)
def test_compute_image_tag(monkeypatch, dockerfile, suffix):
    """The commit SHA, plus the Dockerfile when one other than the default is
    named: the same commit built from two Dockerfiles is two images."""
    monkeypatch.delenv("AAICLICK_REGISTRY", raising=False)
    source = ImageBuild(git_remote="https://x/a.git", git_sha="b" * 40, dockerfile=dockerfile)
    assert compute_image_tag(source) == f"aaiclick-job:{'b' * 40}{suffix}"


# req: user_guide/orchestration/runners/docker-resource-flags, user_guide/orchestration/runners/default-resources
@pytest.mark.parametrize(
    "resources, expected",
    [
        pytest.param(None, ["--cpus", "1", "--memory", "1g"], id="default"),
        pytest.param({"cpus": "1.5", "memory": "512m"}, ["--cpus", "1.5", "--memory", "512m"], id="passthrough"),
        pytest.param({"cpus": 0}, ["--cpus", "0", "--memory", "1g"], id="override-one-key"),
        pytest.param({"cpu-shares": 512}, ["--cpus", "1", "--memory", "1g", "--cpu-shares", "512"], id="json-number"),
        pytest.param({"cpu-quota": 50000}, ["--memory", "1g", "--cpu-quota", "50000"], id="cpu-quota-drops-cpus"),
        pytest.param(
            {"memory-reservation": "2g"}, ["--cpus", "1", "--memory-reservation", "2g"], id="reservation-drops-memory"
        ),
        pytest.param({"cpuset-cpus": "0-3"}, ["--memory", "1g", "--cpuset-cpus", "0-3"], id="cpuset-drops-cpus"),
        pytest.param(
            {"memory-swap": "2g"}, ["--cpus", "1", "--memory", "1g", "--memory-swap", "2g"], id="swap-keeps-memory"
        ),
    ],
)
def test_resource_flags(resources, expected):
    assert resource_flags(resources) == expected


# req: user_guide/orchestration/runners/docker-resource-flags
@pytest.mark.parametrize(
    "resources, match",
    [
        pytest.param({"memory": {"limit": 1}}, "resources.'memory' value", id="nested-value"),
        pytest.param({"memory": True}, "resources.'memory' value", id="bool-value"),
        pytest.param({"privileged=true": "x"}, "resources.'privileged=true'", id="self-contained-flag"),
        pytest.param({"volume": "/:/host"}, "resources.'volume'", id="not-a-resource-flag"),
    ],
)
def test_resource_flags_rejects(resources, match):
    with pytest.raises(ValueError, match=match):
        resource_flags(resources)


# req: user_guide/orchestration/runners/build-modes
def test_get_buildkit_addr(monkeypatch):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    assert get_buildkit_addr() == "tcp://buildkitd:1234"
    monkeypatch.delenv("AAICLICK_BUILDKIT_ADDR")
    with pytest.raises(RuntimeError, match="AAICLICK_BUILDKIT_ADDR"):
        get_buildkit_addr()


# req: image, source, child, allowed repos
def test_check_child_build_remote_trusts_parent_repo_any_scheme(monkeypatch):
    """The parent's own repo came from a trusted submitter, so its scheme is not
    second-guessed — only listed prefixes are held to https/git@."""
    monkeypatch.delenv("AAICLICK_CHILD_BUILD_REMOTES", raising=False)
    check_child_build_remote("git://git.internal/repo.git", "git://git.internal/repo.git")
    with pytest.raises(ValueError, match="AAICLICK_CHILD_BUILD_REMOTES"):
        check_child_build_remote("git://git.internal/other.git", "git://git.internal/repo.git")


# req: designs/orchestration/default-dockerfile
@pytest.mark.parametrize("dockerfile", [None, "Dockerfile", "./Dockerfile"])
def test_default_dockerfile_spellings_share_build_identity(dockerfile):
    """Dedup key and tag agree: every spelling of the default is one build."""
    default = ImageBuild(git_remote="https://x/a.git", git_sha="b" * 40)
    source = default.model_copy(update={"dockerfile": dockerfile})
    assert (image_key(source), compute_image_tag(source)) == (image_key(default), compute_image_tag(default))

"""Tests for the docker_build task."""

from __future__ import annotations

import base64
import http.server
import json
import threading
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from aaiclick.testing import tid

from .. import docker_config
from ..runner_config import ImageBuild, ImagePrebuilt
from . import docker_build
from .docker_build import resolve_launch_image
from .docker_scaffold import MANIFEST_NONE, MANIFEST_REQUIREMENTS, render_default_dockerfile


async def test_collect_build_args_omits_unset_values(monkeypatch):
    monkeypatch.delenv("AAICLICK_PIP_INDEX_URL", raising=False)
    monkeypatch.delenv("AAICLICK_PIP_EXTRA_INDEX_URL", raising=False)
    monkeypatch.delenv("AAICLICK_PIP_TRUSTED_HOST", raising=False)

    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)
    args = docker_build._collect_build_args(source)

    assert "--build-arg" in args
    assert any(a.startswith("GIT_REMOTE=") for a in args)
    assert not any(a.startswith("GIT_BRANCH=") for a in args)
    assert not any(a.startswith("PIP_INDEX_URL=") for a in args)
    assert not any(a.startswith("PIP_TRUSTED_HOST=") for a in args)


# req: image, dockerfile, secrets, not build args
async def test_index_urls_are_secrets_not_build_args(monkeypatch):
    monkeypatch.setenv("AAICLICK_PIP_INDEX_URL", "http://tok@pypi.test/simple/")
    monkeypatch.setenv("AAICLICK_PIP_EXTRA_INDEX_URL", "http://extra.test/simple/")
    monkeypatch.setenv("AAICLICK_PIP_TRUSTED_HOST", "pypi.test")

    args = docker_build._collect_build_args(ImageBuild(git_remote="https://e/r.git", git_sha="a" * 40))

    assert not any("pypi.test/simple" in a or "extra.test" in a for a in args)
    assert "PIP_TRUSTED_HOST=pypi.test" in args
    assert docker_build._collect_secret_flags() == [
        "--secret",
        "id=pip_index_url,env=AAICLICK_PIP_INDEX_URL",
        "--secret",
        "id=pip_extra_index_url,env=AAICLICK_PIP_EXTRA_INDEX_URL",
    ]


async def test_collect_secret_flags_omits_unset(monkeypatch):
    monkeypatch.delenv("AAICLICK_PIP_INDEX_URL", raising=False)
    monkeypatch.delenv("AAICLICK_PIP_EXTRA_INDEX_URL", raising=False)
    assert docker_build._collect_secret_flags() == []


async def test_git_clone_passes_remote_and_sha_after_end_of_options(monkeypatch):
    """Both remote and SHA are positional to git; ``--`` stops git reading either as an option."""
    run = AsyncMock()
    monkeypatch.setattr(docker_build.cli, "run", run)
    sha = "a" * 40

    await docker_build._git_clone_at_sha("https://example.com/r.git", sha, "/work")

    argvs = [call.args for call in run.await_args_list]
    assert ("git", "-C", "/work", "remote", "add", "origin", "--", "https://example.com/r.git") in argvs
    assert ("git", "-C", "/work", "fetch", "--depth=1", "--quiet", "origin", "--", sha) in argvs


# req: image, private repo, token, fetch only
async def test_git_clone_gives_auth_env_to_the_fetch_only(monkeypatch):
    """The token overlay reaches the one command that talks to the remote.
    No e2e covers this: a real private clone needs a real GitHub App key."""
    run = AsyncMock()
    monkeypatch.setattr(docker_build.cli, "run", run)

    await docker_build._git_clone_at_sha("https://github.com/o/r.git", "a" * 40, "/work", env={"X": "1"})

    with_env = [call.args for call in run.await_args_list if call.kwargs.get("env")]
    assert len(run.await_args_list) == 4
    assert [argv[3] for argv in with_env] == ["fetch"]


# req: image, private repo, token, clone
async def test_build_image_to_tag_clones_with_github_app_credentials(monkeypatch):
    _stub_modes(monkeypatch, registry="registry.example:5000", have_image=False)
    monkeypatch.setattr(docker_build, "git_auth_env", AsyncMock(return_value={"X": "1"}))
    source = ImageBuild(git_remote="https://github.com/o/r.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    docker_build.git_auth_env.assert_awaited_once_with("https://github.com/o/r.git")
    assert docker_build._git_clone_at_sha.await_args.kwargs == {"env": {"X": "1"}}


# req: image, dockerfile, explicit, missing
async def test_build_image_to_tag_explicit_missing_dockerfile_raises(monkeypatch):
    """The default-Dockerfile fallback applies only to the implicit ``Dockerfile``;
    an explicitly named path that is absent is a user error."""
    _stub_build_path(monkeypatch, {})
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40, dockerfile="Dockerfile.missing")

    with pytest.raises(FileNotFoundError, match="Dockerfile not found"):
        await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))


# req: image, dockerfile, explicit, outside
@pytest.mark.parametrize("dockerfile", ["/etc/passwd", "../outside/Dockerfile"])
async def test_build_image_to_tag_dockerfile_outside_checkout_raises(monkeypatch, dockerfile):
    """A declared ``dockerfile`` must stay inside the checkout: buildx would
    otherwise read a worker-host file and echo it in parse errors."""
    _stub_build_path(monkeypatch, {})
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40, dockerfile=dockerfile)

    with pytest.raises(ValueError, match="inside the repo"):
        await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))


def _stub_build_path(monkeypatch, clone_files: dict[str, str]) -> list[dict[str, str]]:
    """Stub everything around the clone + build step and return a list collecting,
    per ``_buildx_build`` call, the checkout's files by name (read at call time,
    before the temp checkout is removed). The Dockerfile must sit in the context."""
    monkeypatch.delenv("AAICLICK_REGISTRY", raising=False)
    monkeypatch.setenv("AAICLICK_LOCAL_BUILD", "1")
    monkeypatch.setattr(docker_build, "_require_builder", AsyncMock())
    monkeypatch.setattr(docker_build, "_docker_image_exists_locally", AsyncMock(return_value=False))

    async def fake_clone(remote, sha, workdir, env=None):
        for name, content in clone_files.items():
            Path(workdir, name).write_text(content)

    built: list[dict[str, str]] = []

    async def fake_build(context, dockerfile, image_tag, build_args, *, push):
        assert Path(dockerfile) == Path(context) / "Dockerfile"
        built.append({f.name: f.read_text() for f in Path(context).iterdir()})

    monkeypatch.setattr(docker_build, "_git_clone_at_sha", fake_clone)
    monkeypatch.setattr(docker_build, "_buildx_build", fake_build)
    return built


# req: image, dockerfile, default
# req: image, dockerfile, default, dockerignore
@pytest.mark.parametrize(
    "clone_files, kind",
    [
        pytest.param({"job.py": "print('hi')\n"}, MANIFEST_NONE, id="thin-layer"),
        pytest.param({"requirements.txt": "six\n"}, MANIFEST_REQUIREMENTS, id="manifest"),
    ],
)
async def test_build_image_to_tag_repo_without_dockerfile_builds_with_default(monkeypatch, clone_files, kind):
    """A checkout with no ``Dockerfile`` gets the default for its root manifest
    written in, plus a ``.dockerignore`` keeping ``.git`` out of the image."""
    built = _stub_build_path(monkeypatch, clone_files)
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    assert built == [{**clone_files, "Dockerfile": render_default_dockerfile(kind), ".dockerignore": ".git\n"}]


# req: image, dockerfile, default, dockerignore
async def test_build_image_to_tag_default_keeps_repo_dockerignore(monkeypatch):
    built = _stub_build_path(monkeypatch, {".dockerignore": "data/\n"})
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    assert built[0][".dockerignore"] == "data/\n"


# req: image, dockerfile, checked in
async def test_build_image_to_tag_checked_in_dockerfile_wins_over_default(monkeypatch):
    """A checked-in Dockerfile builds as is: nothing is written into the checkout."""
    built = _stub_build_path(monkeypatch, {"Dockerfile": "FROM python:3.12\n", "requirements.txt": "six\n"})
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    assert built == [{"Dockerfile": "FROM python:3.12\n", "requirements.txt": "six\n"}]


# req: image, dockerfile, base, choice
@pytest.mark.parametrize(
    "version, env_base_image, expected",
    [
        pytest.param("1.2.3", None, "ghcr.io/kolodkin/aaiclick:v1.2.3", id="release"),
        pytest.param("0.0.1.dev50+gfc8c68213.d20261008", None, "ghcr.io/kolodkin/aaiclick:v0.0.1.dev50", id="dev"),
        pytest.param("1.2.3", "ghcr.io/kolodkin/aaiclick:v1.2.3-rc", "ghcr.io/kolodkin/aaiclick:v1.2.3-rc", id="env"),
    ],
)
def test_collect_build_args_base_image(monkeypatch, version, env_base_image, expected):
    """``AAICLICK_BASE_IMAGE`` wins verbatim, else the GHCR tag for the host version."""
    monkeypatch.setattr(docker_build, "_aaiclick_version", lambda: version)
    monkeypatch.delenv("AAICLICK_BASE_IMAGE", raising=False)
    if env_base_image:
        monkeypatch.setenv("AAICLICK_BASE_IMAGE", env_base_image)
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    assert f"BASE_IMAGE={expected}" in docker_build._collect_build_args(source)


def _fake_cli(monkeypatch, rcs: dict[tuple[str, ...], int]) -> list[tuple[str, ...]]:
    """Stub ``cli.run``: each argv's rc is looked up by its leading words after
    the binary (default 0); returns the recorded argvs."""
    calls: list[tuple[str, ...]] = []

    async def run(*cmd, check=True, stream=True, cwd=None, env=None):
        calls.append(cmd)
        rc = next((v for k, v in rcs.items() if cmd[1 : 1 + len(k)] == k), 0)
        return rc, "", "boom" if rc else ""

    monkeypatch.setattr(docker_build.cli, "run", run)
    return calls


# req: image, build, buildkitd, builder
async def test_require_builder_creates_remote_builder_on_miss(monkeypatch):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    name = docker_build._builder_name()
    calls = _fake_cli(monkeypatch, {("buildx", "inspect", name): 1})

    await docker_build._require_builder()

    assert ("docker", "buildx", "create", "--name", name, "--driver", "remote", "tcp://buildkitd:1234") in calls
    assert calls[-1] == ("docker", "buildx", "inspect", "--bootstrap", name)


# req: image, build, buildkitd, builder
def test_builder_name_follows_address(monkeypatch):
    """A changed address gets a fresh builder instead of reusing the stale one."""
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://old:1234")
    old = docker_build._builder_name()
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://new:1234")
    assert docker_build._builder_name() != old


# req: image, build, buildkitd, unusable
async def test_require_builder_reports_create_failure(monkeypatch):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    _fake_cli(monkeypatch, {("buildx", "inspect"): 1, ("buildx", "create"): 1})

    with pytest.raises(RuntimeError, match="buildx create failed: boom"):
        await docker_build._require_builder()


# req: image, build, buildkitd, unusable
async def test_require_builder_raises_without_addr(monkeypatch):
    monkeypatch.delenv("AAICLICK_BUILDKIT_ADDR", raising=False)
    with pytest.raises(RuntimeError, match="AAICLICK_BUILDKIT_ADDR"):
        await docker_build._require_builder()


# req: image, build, buildkitd, unusable
# req: image, build, buildkitd, no fallback
async def test_require_builder_raises_when_unreachable(monkeypatch):
    """An unreachable buildkitd fails the build; nothing falls back to the host daemon."""
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    calls = _fake_cli(monkeypatch, {("buildx", "inspect", "--bootstrap"): 1})

    with pytest.raises(RuntimeError, match="tcp://buildkitd:1234"):
        await docker_build._require_builder()

    assert all(c[1] == "buildx" for c in calls)


# req: image, build, buildkitd, unusable
async def test_require_builder_raises_clear_error_when_cli_missing(monkeypatch):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    monkeypatch.setattr(docker_build.cli, "run", AsyncMock(side_effect=FileNotFoundError(2, "No such file", "docker")))

    with pytest.raises(RuntimeError, match="Docker CLI 'docker' not found on this worker"):
        await docker_build._require_builder()


def _stub_modes(monkeypatch, *, registry: str | None, have_image: bool) -> AsyncMock:
    if registry:
        monkeypatch.setenv("AAICLICK_REGISTRY", registry)
        monkeypatch.delenv("AAICLICK_LOCAL_BUILD", raising=False)
    else:
        monkeypatch.delenv("AAICLICK_REGISTRY", raising=False)
        monkeypatch.setenv("AAICLICK_LOCAL_BUILD", "1")
    monkeypatch.setattr(docker_build, "_require_builder", AsyncMock())
    monkeypatch.setattr(docker_build, "_registry_has_image", AsyncMock(return_value=have_image))
    monkeypatch.setattr(docker_build, "_docker_image_exists_locally", AsyncMock(return_value=have_image))
    monkeypatch.setattr(docker_build, "_git_clone_at_sha", AsyncMock())
    monkeypatch.setattr(docker_build, "_resolve_dockerfile", lambda source, ctx: ctx / "Dockerfile")
    build = AsyncMock()
    monkeypatch.setattr(docker_build, "_buildx_build", build)
    return build


# req: image, build, mode, registry
# req: image, build, mode, local
@pytest.mark.parametrize(
    "registry, push",
    [pytest.param("registry.example:5000", True, id="registry"), pytest.param(None, False, id="local")],
)
async def test_build_image_to_tag_builds_on_miss(monkeypatch, registry, push):
    build = _stub_modes(monkeypatch, registry=registry, have_image=False)
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    assert build.await_args is not None and build.await_args.kwargs == {"push": push}


# req: image, build, skipped
@pytest.mark.parametrize(
    "registry", [pytest.param("registry.example:5000", id="registry"), pytest.param(None, id="local")]
)
async def test_build_image_to_tag_cache_hit_skips_build(monkeypatch, registry):
    """A hit needs neither a build nor buildkitd."""
    build = _stub_modes(monkeypatch, registry=registry, have_image=True)
    mint = AsyncMock()
    monkeypatch.setattr(docker_build, "git_auth_env", mint)
    source = ImageBuild(git_remote="https://example.com/repo.git", git_sha="a" * 40)

    await docker_build.build_image_to_tag(source, docker_config.compute_image_tag(source))

    build.assert_not_awaited()
    mint.assert_not_awaited()
    docker_build._require_builder.assert_not_awaited()


# req: image, build, mode, registry
# req: image, build, mode, local
# req: image, dockerfile, secrets, not build args
@pytest.mark.parametrize("push, flag, absent", [(True, "--push", "--load"), (False, "--load", "--push")])
async def test_buildx_build_argv(monkeypatch, push, flag, absent):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    monkeypatch.setenv("AAICLICK_PIP_INDEX_URL", "http://tok@pypi.test/simple/")
    monkeypatch.delenv("AAICLICK_PIP_EXTRA_INDEX_URL", raising=False)
    monkeypatch.delenv("AAICLICK_DOCKER_BUILD_ADD_HOST", raising=False)
    calls = _fake_cli(monkeypatch, {})

    await docker_build._buildx_build("/ctx", "/ctx/Dockerfile", "reg/aaiclick-job:x", ["--build-arg", "A=1"], push=push)

    (argv,) = calls
    assert argv[:5] == ("docker", "buildx", "build", "--builder", docker_build._builder_name())
    assert flag in argv and absent not in argv
    assert "id=pip_index_url,env=AAICLICK_PIP_INDEX_URL" in argv
    assert argv[-1] == "/ctx"


# req: image, build, registry, insecure
@pytest.mark.parametrize("value, insecure", [("1", True), ("true", True), ("0", False), ("false", False)])
async def test_buildx_build_insecure_registry_pushes_plain_http(monkeypatch, value, insecure):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    monkeypatch.setenv("AAICLICK_REGISTRY_INSECURE", value)
    monkeypatch.delenv("AAICLICK_DOCKER_BUILD_ADD_HOST", raising=False)
    calls = _fake_cli(monkeypatch, {})

    await docker_build._buildx_build("/ctx", "/ctx/Dockerfile", "reg:5000/aaiclick-job:x", [], push=True)

    (argv,) = calls
    plain_http = "type=image,name=reg:5000/aaiclick-job:x,push=true,registry.insecure=true"
    assert (plain_http in argv) is insecure
    assert ("--push" in argv) is not insecure


# req: image, build, buildkitd, host gateway
async def test_buildx_build_resolves_host_gateway(monkeypatch):
    """buildkitd does not know dockerd's ``host-gateway`` keyword, so the worker
    passes the gateway IP itself."""
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    monkeypatch.setenv("AAICLICK_DOCKER_BUILD_ADD_HOST", "host.docker.internal:host-gateway")
    monkeypatch.setattr(docker_build, "_host_gateway_ip", AsyncMock(return_value="172.17.0.1"))
    calls = _fake_cli(monkeypatch, {})

    await docker_build._buildx_build("/ctx", "/ctx/Dockerfile", "t", [], push=True)

    assert "host.docker.internal:172.17.0.1" in calls[0]
    assert not any("host-gateway" in a for a in calls[0])


async def test_resolve_launch_image_prebuilt_tag_verbatim():
    source = ImagePrebuilt(image_tag="ghcr.io/x/y:1")
    assert await resolve_launch_image(source, task_id=tid(1)) == "ghcr.io/x/y:1"


async def test_resolve_launch_image_rejects_missing_source():
    with pytest.raises(ValueError, match="no image_source"):
        await resolve_launch_image(None, task_id=tid(42))


# req: image, build, launch
@pytest.mark.parametrize(
    "registry, expected_tag",
    [
        # Empty reads as unset (``get_registry``): the local-build mode.
        pytest.param("", "aaiclick-job:" + "a" * 40, id="no-registry"),
        pytest.param("registry.example:5000", "registry.example:5000/aaiclick-job:" + "a" * 40, id="registry"),
    ],
)
async def test_resolve_launch_image_never_builds(monkeypatch, registry, expected_tag):
    """The build task in the graph owns the build in both modes (its dependency
    edge guaranteed the push); launch only computes the tag."""
    build = AsyncMock()
    monkeypatch.setenv("AAICLICK_REGISTRY", registry)
    monkeypatch.setattr(docker_build, "build_image_to_tag", build)
    source = ImageBuild(git_remote="https://example.com/r.git", git_sha="a" * 40)

    assert await resolve_launch_image(source, task_id=tid(1)) == expected_tag
    build.assert_not_awaited()


# req: image, build, buildkitd, tls
async def test_require_builder_passes_tls_opts(monkeypatch):
    monkeypatch.setenv("AAICLICK_BUILDKIT_ADDR", "tcp://buildkitd:1234")
    monkeypatch.setenv("AAICLICK_BUILDKIT_TLS_CACERT", "/certs/ca.pem")
    monkeypatch.delenv("AAICLICK_BUILDKIT_TLS_CERT", raising=False)
    monkeypatch.setenv("AAICLICK_BUILDKIT_TLS_KEY", "/certs/key.pem")
    calls = _fake_cli(monkeypatch, {("buildx", "inspect", docker_build._builder_name()): 1})

    await docker_build._require_builder()

    create = next(c for c in calls if c[2] == "create")
    assert create[-3:] == ("--driver-opt", "cacert=/certs/ca.pem,key=/certs/key.pem", "tcp://buildkitd:1234")


@pytest.fixture
def http_registry(monkeypatch):
    """A plain-HTTP registry that holds aaiclick-job:present, and aaiclick-job:private
    behind Basic auth robot:s3cret. A proxy is set that the probe must bypass."""
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_HEAD(self):
            if self.path == "/v2/team/aaiclick-job/manifests/present":
                status = 200
            elif self.path == "/v2/team/aaiclick-job/manifests/private":
                authorized = self.headers.get("Authorization") == "Basic " + base64.b64encode(b"robot:s3cret").decode()
                status = 200 if authorized else 401
            else:
                status = 404
            self.send_response(status)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"127.0.0.1:{server.server_port}/team"
    server.shutdown()
    server.server_close()


# req: image, build, skipped, plain http
@pytest.mark.parametrize(
    "tag, stderr, expected",
    [
        pytest.param("present", "http: server gave HTTP response to HTTPS client", True, id="http-hit"),
        pytest.param("absent", "http: server gave HTTP response to HTTPS client", False, id="http-miss"),
        pytest.param("present", "manifest unknown", False, id="https-registry-miss"),
    ],
)
async def test_registry_has_image_plain_http(monkeypatch, tmp_path, http_registry, tag, stderr, expected):
    monkeypatch.setenv("DOCKER_CONFIG", str(tmp_path))
    monkeypatch.setattr(docker_build.cli, "run", AsyncMock(return_value=(1, "", f"ERROR: {stderr}")))
    assert await docker_build._registry_has_image(f"{http_registry}/aaiclick-job:{tag}") is expected


# req: image, build, skipped, plain http
@pytest.mark.parametrize("login, expected", [(True, True), (False, False)], ids=["with-login", "no-login"])
async def test_registry_has_image_plain_http_login(monkeypatch, tmp_path, http_registry, login, expected):
    host = http_registry.partition("/")[0]
    if login:
        auth = base64.b64encode(b"robot:s3cret").decode()
        (tmp_path / "config.json").write_text(json.dumps({"auths": {host: {"auth": auth}}}))
    monkeypatch.setenv("DOCKER_CONFIG", str(tmp_path))
    monkeypatch.setattr(docker_build.cli, "run", AsyncMock(return_value=(1, "", "HTTP response to HTTPS client")))
    assert await docker_build._registry_has_image(f"{http_registry}/aaiclick-job:private") is expected

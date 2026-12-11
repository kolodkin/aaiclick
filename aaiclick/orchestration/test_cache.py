"""Tests for task cache directories (``aaiclick.orchestration.cache``)."""

import stat

import pytest

from aaiclick.orchestration.cache import (
    ENV_CACHE_DIR,
    ENV_CACHE_GLOBAL_DIR,
    ENV_CACHE_JOB_DIR,
    CacheDirectory,
    GlobalCache,
    ScopeDirs,
    make_shared_dir,
    task_scope_dirs,
)


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "a b"])
def test_invalid_cache_name_raises(name):
    with pytest.raises(ValueError, match="cache name"):
        GlobalCache(name)


def test_unbound_cache_path_raises():
    with pytest.raises(RuntimeError, match="not bound"):
        _ = GlobalCache("clip").path


def test_cache_directory_is_abstract():
    with pytest.raises(TypeError, match="GlobalCache or JobCache"):
        CacheDirectory()


def test_task_scope_dirs_prefers_task_env(monkeypatch, tmp_path):
    monkeypatch.setenv(ENV_CACHE_DIR, str(tmp_path))
    monkeypatch.delenv(ENV_CACHE_GLOBAL_DIR, raising=False)
    monkeypatch.delenv(ENV_CACHE_JOB_DIR, raising=False)
    assert task_scope_dirs(7) == ScopeDirs(tmp_path / "global", tmp_path / "jobs" / "7")

    monkeypatch.setenv(ENV_CACHE_GLOBAL_DIR, "/c/global")
    monkeypatch.setenv(ENV_CACHE_JOB_DIR, "/c/job")
    assert [str(p) for p in task_scope_dirs(7)] == ["/c/global", "/c/job"]


def test_make_shared_dir_is_world_writable_and_idempotent(tmp_path):
    leaf = tmp_path / "global" / "clip"
    make_shared_dir(leaf)
    make_shared_dir(leaf)
    assert stat.S_IMODE(leaf.stat().st_mode) == 0o777

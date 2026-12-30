"""The reference compose stack's ``env.init.sh``, run as a user would."""

import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

COMPOSE_DIR = Path(__file__).resolve().parents[2] / "deploy" / "compose"
SECRETS = ("AAICLICK_JWT_SECRET", "AAICLICK_ADMIN_PASSWORD")


@pytest.fixture
def stack(tmp_path):
    stack = tmp_path / "stack"
    shutil.copytree(COMPOSE_DIR, stack)
    return stack


def run_init(stack: Path, cwd: Path, *flags: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["sh", str(stack / "env.init.sh"), *flags], cwd=cwd, capture_output=True, text=True)


def env_values(stack: Path) -> dict[str, str]:
    lines = (stack / ".env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))


# req: deploy, compose, env file
def test_env_init_fills_every_token(stack, tmp_path):
    result = run_init(stack, cwd=tmp_path)

    assert result.returncode == 0, result.stderr
    values = env_values(stack)
    for name in SECRETS:
        assert re.fullmatch(r"[0-9a-f]{48}", values[name]), name
    assert stat.S_IMODE((stack / ".env").stat().st_mode) == 0o600
    assert f"Admin login: admin / {values['AAICLICK_ADMIN_PASSWORD']}" in result.stdout


# req: deploy, compose, bundled, off
def test_env_init_without_flags_bundles_no_database(stack, tmp_path):
    run_init(stack, cwd=tmp_path)

    values = env_values(stack)
    assert (values["COMPOSE_PROFILES"], values["AAICLICK_SQL_URL"], values["AAICLICK_CH_URL"]) == ("", "", "")
    assert "AAICLICK_PG_PASSWORD" not in values and "AAICLICK_CH_PASSWORD" not in values


# req: deploy, compose, bundled, flags
@pytest.mark.parametrize(
    ("flags", "profiles", "has_ch"),
    [
        (("--postgres", "--clickhouse"), "postgres,clickhouse", True),
        (("--postgres",), "postgres", False),
    ],
)
def test_env_init_flags_bundle_databases(stack, tmp_path, flags, profiles, has_ch):
    result = run_init(stack, tmp_path, *flags)

    assert result.returncode == 0, result.stderr
    values = env_values(stack)
    pg = values["AAICLICK_PG_PASSWORD"]
    assert values["COMPOSE_PROFILES"] == profiles
    assert values["AAICLICK_SQL_URL"] == f"postgresql+asyncpg://aaiclick:{pg}@postgres:5432/aaiclick"
    assert values["AAICLICK_WORKER_SQL_URL"] == f"postgresql+asyncpg://aaiclick:{pg}@host.docker.internal:5432/aaiclick"
    if has_ch:
        ch = values["AAICLICK_CH_PASSWORD"]
        assert values["AAICLICK_CH_URL"] == f"clickhouse://default:{ch}@clickhouse:8123/default"
        assert values["AAICLICK_WORKER_CH_URL"] == f"clickhouse://default:{ch}@host.docker.internal:8123/default"
    else:
        assert values["AAICLICK_CH_URL"] == ""
        assert "AAICLICK_CH_PASSWORD" not in values


# req: deploy, compose, bundled, flag and url
def test_env_init_refuses_a_flag_with_its_url(stack, tmp_path):
    template = stack / ".env.template"
    template.write_text(
        template.read_text().replace("AAICLICK_SQL_URL=", "AAICLICK_SQL_URL=postgresql+asyncpg://u:p@db/x")
    )

    result = run_init(stack, tmp_path, "--postgres")

    assert result.returncode != 0
    assert "AAICLICK_SQL_URL" in result.stderr
    assert not (stack / ".env").exists()


def test_env_init_refuses_a_flag_the_template_cannot_take(stack, tmp_path):
    template = stack / ".env.template"
    template.write_text(template.read_text().replace("COMPOSE_PROFILES=", "COMPOSE_PROFILES=monitoring"))

    result = run_init(stack, tmp_path, "--postgres")

    assert result.returncode != 0
    assert "COMPOSE_PROFILES" in result.stderr
    assert not (stack / ".env").exists()


def test_env_init_rejects_an_unknown_flag(stack, tmp_path):
    result = run_init(stack, tmp_path, "--mysql")

    assert result.returncode != 0
    assert not (stack / ".env").exists()


# req: deploy, compose, env file, kept
def test_env_init_refuses_existing_env(stack, tmp_path):
    (stack / ".env").write_text("keep\n")

    result = run_init(stack, cwd=tmp_path)

    assert result.returncode != 0
    assert (stack / ".env").read_text() == "keep\n"

from __future__ import annotations

import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from aaiclick.uuid7 import NIL_ID, new_id, parse_id


def test_new_id_is_version_7():
    value = new_id()
    assert value.version == 7
    assert value.variant == uuid.RFC_4122


def test_new_id_carries_the_current_time():
    before = time.time_ns() // 1_000_000
    stamp = new_id().int >> 80
    assert before <= stamp <= time.time_ns() // 1_000_000 + 1


def test_new_ids_increase_within_a_process():
    ids = [new_id() for _ in range(20_000)]
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)


# req: deploy, modes, record ids
def test_new_ids_are_unique_across_threads():
    with ThreadPoolExecutor(8) as pool:
        ids = list(pool.map(lambda _: new_id(), range(20_000)))
    assert len(set(ids)) == len(ids)


@pytest.mark.parametrize(
    "text, ok",
    [
        pytest.param("019b6a3e-7c1f-7abc-8def-000000000001", True, id="dashed"),
        pytest.param("019b6a3e7c1f7abc8def000000000001", False, id="hex-digest-is-a-name"),
        pytest.param("019B6A3E-7C1F-7ABC-8DEF-000000000001", False, id="uppercase"),
        pytest.param("7301", False, id="digits"),
        pytest.param("nightly_load", False, id="name"),
        pytest.param("", False, id="empty"),
    ],
)
def test_parse_id(text, ok):
    assert (parse_id(text) is not None) is ok


def test_nil_id_sorts_before_every_new_id():
    assert NIL_ID < new_id()

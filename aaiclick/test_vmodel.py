"""V-model check: tagged statements on layer pages and ``req`` lines in tests agree.

See .claude/skills/vmodel/SKILL.md — "Checker".
"""

import re
from collections import Counter
from pathlib import Path
from typing import NamedTuple

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

LAYER_TEST_ROOTS: dict[str, tuple[str, ...]] = {
    "user_guide": ("aaiclick/", "test_e2e/"),
    "architecture": ("aaiclick/", "src/"),
}
TEST_GLOBS = (
    "aaiclick/**/test_*.py",
    "test_e2e/**/*.py",
    "test_e2e/**/*.spec.ts",
    "src/**/*.test.ts",
    "src/**/*.test.tsx",
)
TAG = r"[a-z0-9]+(?:[ -][a-z0-9]+)*"
TAGS_RE = re.compile(rf"{TAG}(?:, {TAG})+")
MARKER_RE = re.compile(rf"<!-- req: ({TAGS_RE.pattern})(?:: [^>]+?)? -->")
LOOSE_MARKER_RE = re.compile(r"<!--\s*req\b", re.IGNORECASE)
TEST_LINE_RE = re.compile(r"^\s*(?:#|//)\s*req:\s*(.+)$")


class Ref(NamedTuple):
    """A statement's marker on a layer page, or a ``req:`` line in a test file."""

    tags: str
    path: Path
    line: int


def find_markers(docs_root: Path) -> tuple[list[Ref], list[str]]:
    markers: list[Ref] = []
    problems: list[str] = []
    for layer in LAYER_TEST_ROOTS:
        for page in sorted((docs_root / layer).rglob("*.md")):
            fenced = False
            for n, text in enumerate(page.read_text().splitlines(), 1):
                fence = text.lstrip().startswith("```")
                fenced ^= fence
                if fenced or fence:
                    continue
                stated = MARKER_RE.findall(text)
                markers.extend(Ref(tags, page, n) for tags in stated)
                if len(stated) != len(LOOSE_MARKER_RE.findall(text)):
                    problems.append(f"malformed marker at {page}:{n}")
                if stated and re.match(r"\s*<!--.*-->\s*\S", text):
                    problems.append(f"marker starts the line at {page}:{n}")
    return markers, problems


def find_test_refs(repo_root: Path) -> list[Ref]:
    refs: list[Ref] = []
    files = {p for pattern in TEST_GLOBS for p in repo_root.glob(pattern)}
    for path in sorted(files):
        if "node_modules" in path.parts:
            continue
        for n, text in enumerate(path.read_text().splitlines(), 1):
            if match := TEST_LINE_RE.match(text):
                refs.append(Ref(match.group(1), path, n))
    return refs


def check(repo_root: Path) -> list[str]:
    docs_root = repo_root / "docs"
    markers, problems = find_markers(docs_root)
    refs = find_test_refs(repo_root)
    defined = Counter(m.tags for m in markers)
    named = {r.tags for r in refs}
    problems += [f"duplicate {tags}" for tags, count in defined.items() if count > 1]
    parents = {m.tags for m in markers if any(tags.startswith(f"{m.tags}, ") for tags in defined)}
    problems += [f"untested {m.tags} at {m.path}:{m.line}" for m in markers if m.tags not in named | parents]
    layers = {m.tags: m.path.relative_to(docs_root).parts[0] for m in markers}
    for ref in refs:
        where = f"{ref.path}:{ref.line}"
        if ref.tags not in defined:
            problems.append(f"unknown {ref.tags} at {where}")
        elif not ref.path.relative_to(repo_root).as_posix().startswith(LAYER_TEST_ROOTS[layers[ref.tags]]):
            problems.append(f"wrong layer {ref.tags} at {where}")
    return problems


CASES = {
    "clean": (
        {"docs/user_guide/p.md": "- It runs. <!-- req: a, b c -->\n", "aaiclick/test_x.py": "# req: a, b c\n"},
        [],
    ),
    "marker-on-its-own-line": (
        {"docs/user_guide/p.md": "    <!-- req: a, b -->\n    One.\n", "aaiclick/test_x.py": "# req: a, b\n"},
        [],
    ),
    "parent-needs-no-test": (
        {
            "docs/user_guide/p.md": "It runs. <!-- req: a, b -->\n",
            "docs/architecture/p.md": "| x | y <!-- req: a, b, c: a row --> |\n",
            "src/x.test.ts": "// req: a, b, c\n",
        },
        [],
    ),
    "untested": (
        {
            "docs/user_guide/p.md": "One. <!-- req: a, b -->\nTwo. <!-- req: a, bc -->\n",
            "aaiclick/test_x.py": "# req: a, bc\n",
        },
        ["untested a, b at"],
    ),
    "unknown": ({"aaiclick/test_x.py": "# req: a, b\n"}, ["unknown a, b"]),
    "two-statements-on-one-line": (
        {
            "docs/user_guide/p.md": "One. <!-- req: a, b -->\nTwo. <!-- req: a, c -->\n",
            "aaiclick/test_x.py": "# req: a, b, a, c\n",
        },
        ["unknown a, b, a, c", "untested a, b", "untested a, c"],
    ),
    "duplicate": (
        {
            "docs/user_guide/p.md": "One. <!-- req: a, b -->\n",
            "docs/architecture/p.md": "Two. <!-- req: a, b -->\n",
            "aaiclick/test_x.py": "# req: a, b\n",
        },
        ["duplicate a, b"],
    ),
    "wrong-layer-e2e": (
        {"docs/architecture/p.md": "One. <!-- req: a, b -->\n", "test_e2e/web/x.spec.ts": "// req: a, b\n"},
        ["wrong layer a, b"],
    ),
    "wrong-layer-src": (
        {"docs/user_guide/p.md": "One. <!-- req: a, b -->\n", "src/x.test.ts": "// req: a, b\n"},
        ["wrong layer a, b"],
    ),
    "marker-starts-line": (
        {"docs/user_guide/p.md": "<!-- req: a, b --> **One.**\n", "aaiclick/test_x.py": "# req: a, b\n"},
        ["marker starts the line"],
    ),
    "one-tag": ({"docs/user_guide/p.md": "One. <!-- req: a -->\n"}, ["malformed marker"]),
    "uppercase-tag": ({"docs/user_guide/p.md": "One. <!-- req: a, B -->\n"}, ["malformed marker"]),
    "uppercase-marker": ({"docs/user_guide/p.md": "One. <!-- REQ: a, b -->\n"}, ["malformed marker"]),
    "code-block": ({"docs/user_guide/p.md": "```md\nOne. <!-- req: a, b -->\n```\n"}, []),
    "non-layer-page": ({"docs/superpowers/plans/x.md": "One. <!-- req: a -->\n"}, []),
    "node-modules": ({"src/node_modules/m/x.test.ts": "// req: a, b\n"}, []),
}


@pytest.mark.parametrize(("files", "expected"), CASES.values(), ids=CASES.keys())
def test_check(tmp_path, files, expected):
    for rel, text in files.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(text)
    problems = check(tmp_path)
    assert len(problems) == len(expected), problems
    for want in expected:
        assert any(want in p for p in problems), problems


@pytest.mark.skipif(not (REPO_ROOT / "docs").is_dir(), reason="docs/ not shipped in the wheel")
def test_repo_statements_and_tests_agree():
    assert check(REPO_ROOT) == []

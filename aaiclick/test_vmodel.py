"""V-model check: ``req`` markers on layer pages and ``req`` tags in tests agree.

See .claude/skills/vmodel/SKILL.md — "Tagging".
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
    "designs": ("aaiclick/", "src/"),
}
TEST_GLOBS = (
    "aaiclick/**/test_*.py",
    "test_e2e/**/*.py",
    "test_e2e/**/*.spec.ts",
    "src/**/*.test.ts",
    "src/**/*.test.tsx",
)
MARKER_RE = re.compile(r"^\s*<!--\s*req:\s*(.+?)\s*-->\s*$")
TAG = r"[a-z0-9]+(?:[ -][a-z0-9]+)*"
TAGS_RE = re.compile(rf"{TAG}(?:, {TAG})+")
STATEMENT_RE = re.compile(rf"<!-- req: ({TAGS_RE.pattern})(?:: [^>]+?)? -->")
LOOSE_MARKER_RE = re.compile(r"<!--\s*req\b", re.IGNORECASE)
TAG_RE = re.compile(r"^\s*(?:#|//)\s*req:\s*(.+)$")
SLUG_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")


class Ref(NamedTuple):
    """A marker on a layer page, or a ``req:`` line in a test file. A new-form id is its tags, ``a, b``."""

    id: str
    path: Path
    line: int


def find_markers(docs_root: Path) -> tuple[list[Ref], list[str]]:
    markers: list[Ref] = []
    problems: list[str] = []
    for layer in LAYER_TEST_ROOTS:
        for page in sorted((docs_root / layer).rglob("*.md")):
            prefix = page.relative_to(docs_root).with_suffix("").as_posix()
            fenced = False
            for n, text in enumerate(page.read_text().splitlines(), 1):
                fence = text.lstrip().startswith("```")
                fenced ^= fence
                if fenced or fence:
                    continue
                if stated := STATEMENT_RE.findall(text):
                    markers.extend(Ref(tags, page, n) for tags in stated)
                    if len(stated) != len(LOOSE_MARKER_RE.findall(text)):
                        problems.append(f"malformed marker at {page}:{n}")
                    if re.match(r"\s*<!--.*-->\s*\S", text):
                        problems.append(f"marker starts the line at {page}:{n}")
                    continue
                match = MARKER_RE.match(text)
                if not match:
                    if LOOSE_MARKER_RE.search(text):
                        problems.append(f"malformed marker at {page}:{n}")
                    continue
                slug = match.group(1)
                if SLUG_RE.match(slug):
                    markers.append(Ref(f"{prefix}/{slug}", page, n))
                else:
                    problems.append(f"bad slug {slug!r} at {page}:{n}")
    return markers, problems


def find_tags(repo_root: Path) -> list[Ref]:
    tags: list[Ref] = []
    files = {p for pattern in TEST_GLOBS for p in repo_root.glob(pattern)}
    for path in sorted(files):
        if "node_modules" in path.parts:
            continue
        for n, text in enumerate(path.read_text().splitlines(), 1):
            match = TAG_RE.match(text)
            if match and TAGS_RE.fullmatch(match.group(1)):
                tags.append(Ref(match.group(1), path, n))
            elif match:
                tags.extend(Ref(i.strip(), path, n) for i in match.group(1).split(",") if i.strip())
    return tags


def layer_of(marker: Ref, docs_root: Path) -> str:
    return marker.path.relative_to(docs_root).parts[0]


def check(repo_root: Path) -> list[str]:
    markers, problems = find_markers(repo_root / "docs")
    tags = find_tags(repo_root)
    defined = Counter(m.id for m in markers)
    tagged = {t.id for t in tags}
    problems += [f"duplicate {i}" for i, count in defined.items() if count > 1]
    parents = {m.id for m in markers if any(i.startswith(f"{m.id}, ") for i in defined)}
    problems += [f"untagged {m.id} at {m.path}:{m.line}" for m in markers if m.id not in tagged | parents]
    layers = {m.id: layer_of(m, repo_root / "docs") for m in markers}
    for tag in tags:
        where = f"{tag.path}:{tag.line}"
        if tag.id not in defined:
            problems.append(f"unknown id {tag.id} at {where}")
        elif not tag.path.relative_to(repo_root).as_posix().startswith(LAYER_TEST_ROOTS[layers[tag.id]]):
            problems.append(f"wrong layer {tag.id} at {where}")
    return problems


CASES = {
    "clean": (
        {"docs/user_guide/p.md": "<!-- req: a -->\n", "aaiclick/test_x.py": "# req: user_guide/p/a\n"},
        [],
    ),
    "unknown-id": ({"aaiclick/test_x.py": "# req: user_guide/p/a\n"}, ["unknown id user_guide/p/a"]),
    "untagged": ({"docs/user_guide/p.md": "<!-- req: a -->\n"}, ["untagged user_guide/p/a"]),
    "duplicate": (
        {
            "docs/user_guide/p.md": "<!-- req: a -->\n<!-- req: a -->\n",
            "aaiclick/test_x.py": "# req: user_guide/p/a\n",
        },
        ["duplicate user_guide/p/a"],
    ),
    "wrong-layer": (
        {"docs/user_guide/p.md": "<!-- req: a -->\n", "src/x.test.ts": "// req: user_guide/p/a\n"},
        ["wrong layer user_guide/p/a"],
    ),
    "bad-slug": ({"docs/user_guide/p.md": "<!-- req: Bad_Slug -->\n"}, ["bad slug"]),
    "statement": (
        {"docs/user_guide/p.md": "- It runs. <!-- req: a, b c -->\n", "aaiclick/test_x.py": "# req: a, b c\n"},
        [],
    ),
    "statement-parent-needs-no-test": (
        {
            "docs/user_guide/p.md": "It runs. <!-- req: a, b -->\n",
            "docs/architecture/p.md": "| x | y <!-- req: a, b, c: a row --> |\n",
            "src/x.test.ts": "// req: a, b, c\n",
        },
        [],
    ),
    "statement-untagged": (
        {
            "docs/user_guide/p.md": "One. <!-- req: a, b -->\nTwo. <!-- req: a, bc -->\n",
            "aaiclick/test_x.py": "# req: a, bc\n",
        },
        ["untagged a, b at"],
    ),
    "statement-unknown": ({"aaiclick/test_x.py": "# req: a, b\n"}, ["unknown id a, b"]),
    "statement-duplicate": (
        {
            "docs/user_guide/p.md": "One. <!-- req: a, b -->\n",
            "docs/architecture/p.md": "Two. <!-- req: a, b -->\n",
            "aaiclick/test_x.py": "# req: a, b\n",
        },
        ["duplicate a, b"],
    ),
    "statement-wrong-layer": (
        {"docs/architecture/p.md": "One. <!-- req: a, b -->\n", "test_e2e/web/x.spec.ts": "// req: a, b\n"},
        ["wrong layer a, b"],
    ),
    "statement-starts-line": (
        {"docs/user_guide/p.md": "<!-- req: a, b --> **One.**\n", "aaiclick/test_x.py": "# req: a, b\n"},
        ["marker starts the line"],
    ),
    "statement-uppercase-tag": ({"docs/user_guide/p.md": "One. <!-- req: a, B -->\n"}, ["malformed marker"]),
    "statement-in-code-block": ({"docs/user_guide/p.md": "```md\nOne. <!-- req: a, b -->\n```\n"}, []),
    "messy-tag-list": (
        {
            "docs/designs/d.md": "<!-- req: a -->\n<!-- req: b -->\n",
            "aaiclick/test_x.py": "# req: designs/d/a ,  designs/d/b,\n",
        },
        [],
    ),
    "non-layer-page": ({"docs/superpowers/plans/x.md": "<!-- req: a -->\n"}, []),
    "node-modules": ({"src/node_modules/m/x.test.ts": "// req: user_guide/p/a\n"}, []),
    "indented-marker": (
        {"docs/user_guide/p.md": "!!! note\n    <!-- req: a -->\n", "aaiclick/test_x.py": "# req: user_guide/p/a\n"},
        [],
    ),
    "inline-marker": ({"docs/user_guide/p.md": "text <!-- req: a -->\n"}, ["malformed marker"]),
    "uppercase-marker": ({"docs/user_guide/p.md": "<!-- REQ: a -->\n"}, ["malformed marker"]),
    "same-slug-two-pages": (
        {
            "docs/user_guide/p.md": "<!-- req: a -->\n",
            "docs/user_guide/q.md": "<!-- req: a -->\n",
            "aaiclick/test_x.py": "# req: user_guide/p/a, user_guide/q/a\n",
        },
        [],
    ),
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
def test_repo_markers_and_tags_agree():
    assert check(REPO_ROOT) == []

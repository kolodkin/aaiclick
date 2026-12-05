"""V-model check: layer markers on doc pages and layer tags in tests agree.

See .claude/skills/vmodel/SKILL.md — "Tagging".
"""

import re
from collections import Counter
from pathlib import Path
from typing import NamedTuple

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

LAYER_TEST_ROOTS: dict[str, tuple[str, ...]] = {
    "req": ("aaiclick/", "test_e2e/"),
    "arch": ("aaiclick/", "test_e2e/"),
    "design": ("aaiclick/", "src/"),
}
# The published guide holds only requirements; designs/ holds the other two layers.
PAGE_LAYERS: dict[str, tuple[str, ...]] = {"user_guide": ("req",), "designs": ("arch", "design")}
TEST_GLOBS = (
    "aaiclick/**/test_*.py",
    "test_e2e/**/*.py",
    "test_e2e/**/*.spec.ts",
    "src/**/*.test.ts",
    "src/**/*.test.tsx",
)
MARKER_RE = re.compile(r"^\s*<!--\s*(req|arch|design):\s*(.+?)\s*-->\s*$")
LOOSE_MARKER_RE = re.compile(r"<!--\s*(req|arch|design)\b", re.IGNORECASE)
TAG_RE = re.compile(r"^\s*(?:#|//)\s*(req|arch|design):\s*(.+)$")
SLUG_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")


class Ref(NamedTuple):
    """A marker on a layer page, or a tag in a test file."""

    layer: str
    id: str
    path: Path
    line: int


def find_markers(docs_root: Path) -> tuple[list[Ref], list[str]]:
    markers: list[Ref] = []
    problems: list[str] = []
    for folder, layers in PAGE_LAYERS.items():
        for page in sorted((docs_root / folder).rglob("*.md")):
            prefix = page.relative_to(docs_root).with_suffix("").as_posix()
            for n, text in enumerate(page.read_text().splitlines(), 1):
                match = MARKER_RE.match(text)
                if not match:
                    if LOOSE_MARKER_RE.search(text):
                        problems.append(f"malformed marker at {page}:{n}")
                    continue
                layer, slug = match.groups()
                if layer not in layers:
                    problems.append(f"wrong page for {layer} marker at {page}:{n}")
                elif SLUG_RE.match(slug):
                    markers.append(Ref(layer, f"{prefix}/{slug}", page, n))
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
            if match:
                tags.extend(Ref(match.group(1), i.strip(), path, n) for i in match.group(2).split(",") if i.strip())
    return tags


def check(repo_root: Path) -> list[str]:
    markers, problems = find_markers(repo_root / "docs")
    tags = find_tags(repo_root)
    defined = Counter(m.id for m in markers)
    layer_of = {m.id: m.layer for m in markers}
    tagged = {t.id for t in tags}
    problems += [f"duplicate {i}" for i, count in defined.items() if count > 1]
    problems += [f"untagged {m.id} at {m.path}:{m.line}" for m in markers if m.id not in tagged]
    for tag in tags:
        where = f"{tag.path}:{tag.line}"
        if tag.id not in defined:
            problems.append(f"unknown id {tag.id} at {where}")
        elif tag.layer != layer_of[tag.id]:
            problems.append(f"wrong keyword {tag.layer} for {tag.id} at {where}")
        elif not tag.path.relative_to(repo_root).as_posix().startswith(LAYER_TEST_ROOTS[tag.layer]):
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
    "wrong-keyword": (
        {"docs/designs/d.md": "<!-- arch: a -->\n", "aaiclick/test_x.py": "# design: designs/d/a\n"},
        ["wrong keyword design for designs/d/a"],
    ),
    "shared-page": (
        {
            "docs/designs/d.md": "<!-- arch: a -->\n<!-- design: b -->\n",
            "aaiclick/test_x.py": "# arch: designs/d/a\n# design: designs/d/b\n",
        },
        [],
    ),
    "wrong-page": ({"docs/user_guide/p.md": "<!-- design: a -->\n"}, ["wrong page for design marker"]),
    "bad-slug": ({"docs/user_guide/p.md": "<!-- req: Bad_Slug -->\n"}, ["bad slug"]),
    "messy-tag-list": (
        {
            "docs/designs/d.md": "<!-- design: a -->\n<!-- design: b -->\n",
            "aaiclick/test_x.py": "# design: designs/d/a ,  designs/d/b,\n",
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

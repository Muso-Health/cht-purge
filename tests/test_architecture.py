"""Dependency rules between layers: dependencies point inwards only."""

import ast
import sys
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[1] / "src" / "cht_purge"


def imports_of(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            modules.add(node.module)
    return modules


def modules_in(layer: str) -> list[Path]:
    return sorted((PACKAGE / layer).rglob("*.py"))


@pytest.mark.parametrize("path", modules_in("domain"), ids=lambda p: p.name)
def test_domain_depends_on_standard_library_only(path: Path) -> None:
    for module in imports_of(path):
        top = module.split(".")[0]
        assert top in sys.stdlib_module_names or module.startswith("cht_purge.domain"), module


@pytest.mark.parametrize("path", modules_in("application"), ids=lambda p: p.name)
def test_application_never_depends_on_adapters_or_entry_points(path: Path) -> None:
    for module in imports_of(path):
        top = module.split(".")[0]
        allowed = module.startswith(("cht_purge.domain", "cht_purge.application"))
        assert top in sys.stdlib_module_names or allowed, module


@pytest.mark.parametrize(
    "path",
    [p for p in sorted(PACKAGE.rglob("*.py")) if "postgresql" not in p.parts],
    ids=lambda p: str(p.relative_to(PACKAGE)),
)
def test_psycopg_stays_in_its_adapter(path: Path) -> None:
    assert not any(m.split(".")[0] == "psycopg" for m in imports_of(path))


@pytest.mark.parametrize(
    "path",
    [p for p in sorted(PACKAGE.rglob("*.py")) if p.name != "cloud_storage.py"],
    ids=lambda p: str(p.relative_to(PACKAGE)),
)
def test_google_cloud_stays_in_its_adapter(path: Path) -> None:
    assert not any(m.split(".")[0] == "google" for m in imports_of(path))

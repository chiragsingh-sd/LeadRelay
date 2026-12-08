from pathlib import Path

import pytest


@pytest.mark.unit
def test_no_create_all_in_app_or_alembic() -> None:
    """Unit test: assert create_all never appears in app/ or alembic/."""
    repo_root = Path(__file__).resolve().parents[2]
    offenders: list[str] = []
    for folder in ("app", "alembic"):
        for py_file in (repo_root / folder).rglob("*.py"):
            content = py_file.read_text(encoding="utf-8")
            if "create_all" in content:
                offenders.append(str(py_file.relative_to(repo_root)))
    assert offenders == [], f"Found forbidden create_all usage in: {offenders}"

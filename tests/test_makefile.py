import re
from collections import Counter
from pathlib import Path


def test_no_target_is_defined_twice() -> None:
    """make silently keeps the last definition of a duplicated target."""
    targets = re.findall(r"^([A-Za-z0-9_.-]+):", Path("Makefile").read_text(), flags=re.MULTILINE)
    assert [t for t, n in Counter(targets).items() if n > 1] == []


def test_no_placeholder_targets_left() -> None:
    assert "not implemented yet" not in Path("Makefile").read_text()

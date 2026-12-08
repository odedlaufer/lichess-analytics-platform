import re
from collections import Counter
from pathlib import Path


def test_no_target_is_defined_twice() -> None:
    """make silently keeps the last definition of a duplicated target."""
    targets = re.findall(r"^([A-Za-z0-9_.-]+):", Path("Makefile").read_text(), flags=re.MULTILINE)
    assert [t for t, n in Counter(targets).items() if n > 1] == []


def test_no_placeholder_targets_left() -> None:
    assert "not implemented yet" not in Path("Makefile").read_text()


def recipe(target: str) -> str:
    text = Path("Makefile").read_text()
    body = text.split(f"\n{target}:", 1)[1]
    return body.split("\n\n", 1)[0]


def test_destroy_restarts_other_containers_before_deleting_data() -> None:
    """data/ holds the list of containers make focus stopped: resume must run first."""
    body = recipe("destroy")
    assert body.index("tools.focus resume") < body.index("rm -rf data")


def test_showcase_commands_exist() -> None:
    text = Path("Makefile").read_text()
    for target in ("demo", "open", "status", "stop", "start", "destroy", "help-all"):
        assert re.search(rf"^{target}:", text, flags=re.MULTILINE), target
    assert re.search(r"^stop: unfocus ", text, flags=re.MULTILINE)
    assert re.search(r"^start: focus ", text, flags=re.MULTILINE)

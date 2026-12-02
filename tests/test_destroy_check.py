from pathlib import Path

from tools.destroy_check import leftovers


class FakeDocker:
    def __init__(self, ps: str = "", named: str = "", volumes: str = "", images: str = "") -> None:
        self.ps, self.named, self.volumes, self.images = ps, named, volumes, images

    def __call__(self, *args: str) -> str:
        if args[0] == "ps":
            return self.named if any(a.startswith("name=") for a in args) else self.ps
        if args[0] == "volume":
            return self.volumes
        return self.images


def test_nothing_left(tmp_path: Path) -> None:
    d = FakeDocker(images="alpine:3.20\nhdp/hapi:v8\n")
    assert leftovers(d, tmp_path / "data") == []


def test_reports_every_kind_of_leftover_once(tmp_path: Path) -> None:
    (tmp_path / "data").mkdir()
    d = FakeDocker(
        ps="lichess-clickhouse-1\n",
        named="lichess-clickhouse-1\nlichess-measure-probe\n",
        volumes="lichess_seaweedfs-data\n",
        images="lichess/spark:4.1.1-delta4.4.0\nalpine:3.20\n",
    )
    assert leftovers(d, tmp_path / "data") == [
        "container lichess-clickhouse-1",
        "container lichess-measure-probe",
        "volume lichess_seaweedfs-data",
        "image lichess/spark:4.1.1-delta4.4.0",
        f"folder {tmp_path / 'data'}/",
    ]

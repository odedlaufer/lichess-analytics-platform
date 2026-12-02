from typing import Any

import pytest

from flows.sliced import process_slices, slice_key, wait_for_slice

MONTH = "2026-10"


class FakeStore:
    """Slice manifests appear over time, as the slicer writes them."""

    def __init__(self, n: int, appear_after: int = 0, done: set[int] | None = None) -> None:
        self.n, self.appear_after, self.calls = n, appear_after, 0
        self.done = done or set()
        self.visible = 0

    def get_json(self, key: str) -> dict[str, Any] | None:
        self.calls += 1
        if self.calls > self.appear_after:
            self.visible = self.n
        for k in range(self.visible):
            if key == slice_key(MONTH, k, "_manifest.json"):
                return {"slice": k, "last": k == self.n - 1}
        return None

    def exists(self, key: str) -> bool:
        return any(key == slice_key(MONTH, k, "_done") for k in self.done)


def test_processes_every_slice_in_order_and_skips_done_ones() -> None:
    seen: list[int] = []
    logs: list[str] = []
    n = process_slices(FakeStore(4, done={1}), MONTH, lambda: None, seen.append, logs.append)
    assert n == 4
    assert seen == [0, 2, 3]
    assert logs == [f"SLICE {MONTH}/s01 already done: skipped"]


def test_waits_for_the_slicer() -> None:
    sleeps: list[float] = []
    store = FakeStore(1, appear_after=3)
    m = wait_for_slice(store, MONTH, 0, lambda: None, sleep=sleeps.append, poll_s=5)
    assert m["last"]
    assert sleeps == [5, 5, 5]


def test_slicer_crash_fails_fast() -> None:
    with pytest.raises(RuntimeError, match="slicer exited \\(2\\) before slice 0"):
        wait_for_slice(FakeStore(0), MONTH, 0, lambda: 2, sleep=lambda s: None)


def test_manifest_written_just_before_exit_is_used() -> None:
    store = FakeStore(1, appear_after=1)  # first read misses, the re-read after exit sees it
    assert wait_for_slice(store, MONTH, 0, lambda: 0, sleep=lambda s: None)["slice"] == 0


def test_times_out_without_progress() -> None:
    t = iter(range(0, 10_000, 100))
    with pytest.raises(TimeoutError):
        wait_for_slice(
            FakeStore(0),
            MONTH,
            0,
            lambda: None,
            sleep=lambda s: None,
            clock=lambda: float(next(t)),
            timeout_s=250,
        )


def test_slicer_cmd_passes_every_option_to_make() -> None:
    from flows.sliced import slicer_cmd

    assert slicer_cmd("2013-01", 4, 2, 8) == [
        "make",
        "slice",
        "M=2013-01",
        "SLICE_CHUNKS=4",
        "AHEAD=2",
        "CHUNK_MB=8",
    ]


def test_fresh_start_deletes_only_that_months_raw_prefix() -> None:
    from flows.sliced import start_fresh

    deleted: list[str] = []

    class S:
        def delete_prefix(self, prefix: str) -> int:
            deleted.append(prefix)
            return 7

    assert start_fresh(S(), "2013-01") == 7
    assert deleted == ["raw/2013-01/"]
    with pytest.raises(ValueError, match="YYYY-MM"):
        start_fresh(S(), "2013-01/../")


def test_slicer_cmd_passes_max_slices_only_for_a_sample() -> None:
    from flows.sliced import slicer_cmd

    assert slicer_cmd("2026-10", 1, 2, 256, 1)[-1] == "MAX_SLICES=1"
    assert not [a for a in slicer_cmd("2026-10", 100, 2, 256) if a.startswith("MAX_SLICES")]


def test_a_failed_compaction_is_logged_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    import flows.sliced as sliced

    class Boom:
        def with_options(self, **_: Any) -> "Boom":
            return self

        def __call__(self, *_: Any) -> None:
            raise RuntimeError("make lake-compact exited 2\nmore")

    monkeypatch.setattr(sliced, "run_stage", Boom())
    logs: list[str] = []
    sliced.compact("2026-10", logs.append)
    assert logs == [
        "SLICE 2026-10: lake compaction failed (make lake-compact exited 2); continuing"
    ]

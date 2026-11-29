from flows.pipeline import COMPLETE_JOBS, STAGES, is_complete, key_lines


def test_stage_order() -> None:
    assert STAGES == (
        "download",
        "chunk",
        "bronze",
        "raw-cleanup",
        "silver",
        "annotations",
        "bronze-retire",
        "maintenance",
        "ch-load",
    )


def test_complete_needs_every_job_and_reconciliation() -> None:
    ok = dict.fromkeys(COMPLETE_JOBS, "success")
    assert is_complete(ok, silver_reconciled=True)
    assert not is_complete(ok, silver_reconciled=False)
    assert not is_complete({**ok, "annotations": "failed"}, silver_reconciled=True)
    assert not is_complete({k: v for k, v in ok.items() if k != "maintenance"}, True)


def test_key_lines_split_progress_bars_and_filter_noise() -> None:
    chunk = (
        "26/11/29 INFO SparkContext: noise\n"
        "[Stage 3:>   (1 + 2) / 4]\rPROGRESS bronze-2013-02 1.0 min: stage 3 1/4 tasks\n"
        'BRONZE {"month": "2013-02"}\n'
        "  - other Compose projects running\n"
    )
    assert key_lines(chunk) == [
        "PROGRESS bronze-2013-02 1.0 min: stage 3 1/4 tasks",
        'BRONZE {"month": "2013-02"}',
        "  - other Compose projects running",
    ]

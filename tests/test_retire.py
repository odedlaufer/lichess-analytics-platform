from spark.jobs.retire import can_retire


def test_retire_only_when_silver_reconciled_and_downstream_succeeded() -> None:
    ok = {"bronze": "success", "silver": "success", "annotations": "success"}
    assert can_retire(ok, silver_reconciled=True)
    assert not can_retire(ok, silver_reconciled=False)
    assert not can_retire({**ok, "annotations": "failed"}, silver_reconciled=True)
    assert not can_retire({"silver": "success"}, silver_reconciled=True)

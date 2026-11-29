from tools.preflight import disk_problem, memory_problem, other_projects, spark_problems


def test_other_projects_ignores_ours_and_blanks() -> None:
    assert other_projects(["lichess", "hdp", "", "hdp", "payments-fraud-platform"]) == [
        "hdp",
        "payments-fraud-platform",
    ]


def test_allowed_projects_are_not_reported() -> None:
    labels = ["lichess", "orbital-traffic-platform", "hdp"]
    assert other_projects(labels, {"orbital-traffic-platform"}) == ["hdp"]


def test_memory_threshold() -> None:
    assert memory_problem(6000, 5000) is None
    assert "509 MiB" in (memory_problem(509, 5000) or "")


def test_spark_idle_passes() -> None:
    master = {"workers": [{"state": "ALIVE", "coresused": 0}] * 2, "activeapps": []}
    assert spark_problems(master, 2) == []


def test_spark_busy_or_degraded_fails() -> None:
    master = {
        "workers": [{"state": "ALIVE", "coresused": 2}, {"state": "DEAD", "coresused": 0}],
        "activeapps": [{"name": "annotations-2017-04", "id": "app-1"}],
    }
    problems = spark_problems(master, 2)
    assert "1/2 Spark workers ALIVE" in problems
    assert "2 Spark cores already in use" in problems
    assert any("annotations-2017-04" in p for p in problems)


def test_disk_threshold() -> None:
    assert disk_problem(40.0, 15) is None
    assert "9.5 GiB free" in (disk_problem(9.5, 15) or "")

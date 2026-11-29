from tools.probe_annotations import months_between


def test_months_between_crosses_year() -> None:
    assert months_between("2016-11", "2017-02") == ["2016-11", "2016-12", "2017-01", "2017-02"]


def test_months_between_single() -> None:
    assert months_between("2017-04", "2017-04") == ["2017-04"]

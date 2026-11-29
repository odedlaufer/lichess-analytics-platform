from tools.raw_cleanup import chunk_objects

OBJECTS = [
    ("raw/2016-01/_manifest.json", 3000),
    ("raw/2016-01/chunk-00000.pgn.zst", 100),
    ("raw/2016-01/chunk-00001.pgn.zst", 200),
    ("raw/2016-02/chunk-00000.pgn.zst", 300),
    ("raw/2016-01/notes.txt", 5),
]


def test_only_the_months_chunks_are_selected() -> None:
    assert chunk_objects(OBJECTS, "2016-01") == [
        ("raw/2016-01/chunk-00000.pgn.zst", 100),
        ("raw/2016-01/chunk-00001.pgn.zst", 200),
    ]


def test_manifest_is_never_selected() -> None:
    assert all("_manifest" not in k for k, _ in chunk_objects(OBJECTS, "2016-01"))


def test_other_month_untouched() -> None:
    assert chunk_objects(OBJECTS, "2016-02") == [("raw/2016-02/chunk-00000.pgn.zst", 300)]

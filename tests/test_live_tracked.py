from datetime import date
from pathlib import Path

from live.tracked import ids_by_best_rank, load, parse_leaderboard, save, unique_ids

LEADERBOARD = {
    "users": [
        {
            "id": "chxrnish",
            "username": "ChxrNish",
            "perfs": {"blitz": {"rating": 3003, "progress": 76}},
        },
        {
            "id": "kenkons",
            "username": "kenkons",
            "title": "GM",
            "perfs": {"blitz": {"rating": 2990}},
        },
    ]
}
DAY = date(2026, 11, 30)


def test_parse_leaderboard_ranks_in_order() -> None:
    players = parse_leaderboard("blitz", LEADERBOARD, DAY)
    assert [(p.rank, p.user_id, p.rating, p.title) for p in players] == [
        (1, "chxrnish", 3003, None),
        (2, "kenkons", 2990, "GM"),
    ]


def test_unique_ids_keep_first_occurrence() -> None:
    blitz = parse_leaderboard("blitz", LEADERBOARD, DAY)
    bullet = parse_leaderboard(
        "bullet",
        {
            "users": [
                {"id": "kenkons", "username": "kenkons", "perfs": {"bullet": {"rating": 3100}}}
            ]
        },
        DAY,
    )
    assert unique_ids(blitz + bullet) == ["chxrnish", "kenkons"]


def test_save_and_load_round_trip(tmp_path: Path) -> None:
    players = parse_leaderboard("blitz", LEADERBOARD, DAY)
    save(players, tmp_path / "live" / "tracked.json")
    assert load(tmp_path / "live" / "tracked.json") == players


def test_best_rank_orders_by_any_leaderboard() -> None:
    blitz = parse_leaderboard("blitz", LEADERBOARD, DAY)  # chxrnish 1, kenkons 2
    bullet = parse_leaderboard(
        "bullet",
        {
            "users": [
                {"id": "kenkons", "username": "kenkons", "perfs": {"bullet": {"rating": 3100}}},
                {"id": "other", "username": "other", "perfs": {"bullet": {"rating": 3000}}},
            ]
        },
        DAY,
    )
    assert ids_by_best_rank(blitz + bullet)[:2] == ["chxrnish", "kenkons"]  # both rank 1
    assert ids_by_best_rank(blitz + bullet)[-1] == "other"

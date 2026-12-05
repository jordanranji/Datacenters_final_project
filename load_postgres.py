"""
Load saved Sportradar play-by-play JSON files into PostgreSQL.

Safe to re-run: a game that is already loaded is replaced, not duplicated.

Usage:
    python load_postgres.py                      # every file in data/pbp_json/
    python load_postgres.py data/pbp_json/pbp_<id>.json
"""

import argparse
import glob
import json
import math

import pandas as pd
from psycopg2.extras import Json, execute_values

from db import connect, init_schema


def clean(value):
    """Postgres JSON can't hold NaN, and numpy types aren't JSON-serializable."""
    if hasattr(value, "item") and not isinstance(value, (list, dict)):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def flatten_plays(data):
    """One flat dict per play, in game order, exactly as the worker expects it.

    period_sequence counts periods in order (1, 2 = halves, 3+ = overtimes);
    Sportradar's own period "number" restarts at 1 for overtime.
    """
    pbp = pd.json_normalize(data["periods"], record_path="events",
                            meta=["number", "type", "sequence"], meta_prefix="period_")
    pbp["game_id"] = data["id"]
    return [{k: clean(v) for k, v in play.items()} for play in pbp.to_dict("records")]


def season_of(scheduled):
    """'2023-01-14T...' -> '2022-23' (seasons start in the fall)."""
    ts = pd.Timestamp(scheduled)
    start = ts.year if ts.month >= 8 else ts.year - 1
    return f"{start}-{str(start + 1)[-2:]}"


def load_game(cur, path):
    with open(path) as f:
        data = json.load(f)
    game_id = data["id"]
    home, away = data["home"], data["away"]

    # Replace the game if it's already there (plays cascade-delete with it).
    cur.execute("DELETE FROM games WHERE game_id = %s", (game_id,))
    cur.execute(
        """INSERT INTO games (game_id, season, scheduled, status,
                              home_id, home_name, home_points,
                              away_id, away_name, away_points)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (game_id, season_of(data["scheduled"]), data["scheduled"], data.get("status"),
         home["id"], home.get("market"), home.get("points"),
         away["id"], away.get("market"), away.get("points")),
    )

    rows = []
    for idx, play in enumerate(flatten_plays(data)):
        seq = play.get("sequence")
        rows.append((
            game_id, idx, play.get("period_sequence"), play.get("event_type"), play.get("clock"),
            seq, pd.Timestamp(seq, unit="ms", tz="UTC").to_pydatetime() if seq else None,
            Json(play),
        ))
    execute_values(
        cur,
        """INSERT INTO plays (game_id, play_idx, period, event_type, clock,
                              sequence, wall_clock, payload) VALUES %s""",
        rows,
    )
    return game_id, len(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    files = args.files or sorted(glob.glob("data/pbp_json/*.json"))

    conn = connect()
    init_schema(conn)
    total = 0
    with conn:  # commits on success, rolls back on error
        with conn.cursor() as cur:
            for path in files:
                game_id, n = load_game(cur, path)
                total += n
                print(f"loaded {game_id}: {n} plays")
    conn.close()
    print(f"\nLoaded {len(files)} games, {total} plays.")


if __name__ == "__main__":
    main()

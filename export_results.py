"""
Save finished games from Redis into PostgreSQL, checked against official scores.

Workers call save_final() automatically the moment a game ends. Running this
file by hand re-exports every game currently in Redis (useful as a backfill or
if a worker was down when a game ended).

A score mismatch means the pipeline dropped or double-counted a scoring play,
which is the main thing the Redis locking + Kafka ordering is supposed to prevent.

Usage:
    python export_results.py
"""

import os

import redis
from psycopg2.extras import execute_values

from db import connect, init_schema
from pbp_parsing import game_key
from proto.game_pb2 import GameState

STAT_FIELDS = ["points", "fgm", "fga", "tpm", "tpa", "ftm", "fta",
               "rebounds", "orebounds", "drebounds", "assists",
               "turnovers", "steals", "blocks", "fouls", "plus_minus"]


def save_final(cur, state):
    """Write one game's player and team totals. Returns True if scores match official."""
    game_id = state.game_id
    cur.execute("SELECT home_points, away_points FROM games WHERE game_id = %s", (game_id,))
    row = cur.fetchone()
    if row is None:
        print(f"skip {game_id}: not in the games table (run load_postgres.py)")
        return None
    home_pts, away_pts = row

    players = [
        (game_id, pid, p.team_id, *[getattr(p, f) for f in STAT_FIELDS])
        for pid, p in state.players.items()
    ]
    cur.execute("DELETE FROM player_game_stats WHERE game_id = %s", (game_id,))
    if players:
        execute_values(
            cur,
            f"INSERT INTO player_game_stats (game_id, player_id, team_id, "
            f"{', '.join(STAT_FIELDS)}) VALUES %s",
            players,
        )

    teams = [
        (game_id, state.home.team.team_id, "home", state.home.score, home_pts,
         state.home.score == home_pts),
        (game_id, state.away.team.team_id, "away", state.away.score, away_pts,
         state.away.score == away_pts),
    ]
    cur.execute("DELETE FROM team_game_stats WHERE game_id = %s", (game_id,))
    execute_values(
        cur,
        "INSERT INTO team_game_stats (game_id, team_id, side, pipeline_score, "
        "official_score, matches) VALUES %s",
        teams,
    )
    matches = all(t[5] for t in teams)
    if not matches:
        print(f"MISMATCH {game_id}: pipeline {state.home.score}-{state.away.score}, "
              f"official {home_pts}-{away_pts}")
    return matches


def main():
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=6379)
    conn = connect()
    init_schema(conn)

    ok = bad = 0
    with conn, conn.cursor() as cur:
        for key in r.scan_iter("game:*"):
            state = GameState()
            state.ParseFromString(r.get(key))
            result = save_final(cur, state)
            if result is True:
                ok += 1
            elif result is False:
                bad += 1
    conn.close()
    print(f"\n{ok} games match the official score, {bad} mismatched.")


if __name__ == "__main__":
    main()

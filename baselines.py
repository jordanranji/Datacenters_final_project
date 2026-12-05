"""
Season baselines for the live signals: the main copy lives in PostgreSQL, and each game gets a snapshot
in Redis before tip.

  Layer 1  PostgreSQL  player_baselines, team_baselines    rebuilt nightly from finished games
  Layer 2  Redis       pregame:<game_id> = PreGame protobuf   one snapshot per game, TTL 6 h
  Layer 3  Kafka       plays only                             no season numbers on live messages

What's in a snapshot (proto/game.proto -> PreGame):
  home/away TeamSeasonProfile   paint_share (PAINT norm), paint_fg_pct, fg2/fg3/ft % (expected makes)
  players[player_id]            impact_per_game, impact_sd, games (HOT norm; play-impact model values)
  extra_features                league averages, used when a team has no history yet

Commands (from the project folder):
  python3 baselines.py build --season 2026-27                  nightly job: Postgres plays -> baseline tables
  python3 baselines.py build --season 2026-27 --folder data/pbp_csv_2026     same, from pbp CSVs on disk
  python3 baselines.py build --season 2023-24 --folder data/pbp_csv_2023 --no-db
                                                               offline: writes data/baselines_<season>_*.csv
  python3 baselines.py prestage --date 2026-12-05              ~10 min before tip: cache tonight's games
  python3 baselines.py show <game_id>                          print a game's cached snapshot

signal_service.py calls get_context() at each gamestart: Redis first; on a miss, Postgres (or the
offline CSVs), then it writes the snapshot back to Redis (cache-aside).
"""
import argparse
import glob
import os
from pathlib import Path

import numpy as np
import pandas as pd
from google.protobuf.timestamp_pb2 import Timestamp

import live_model as lm
from proto.game_pb2 import PreGame
from signal_service import GameSignals, team_ids_by_game

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
TTL = 6 * 3600
MIN_PLAYER_GAMES = 3            # HOT signal only uses players with this many games
LEAGUE_DEFAULT = {"2": 0.50, "3": 0.34, "ft": 0.71}


def season_of(ts):
    ts = pd.Timestamp(ts)
    start = ts.year if ts.month >= 8 else ts.year - 1
    return f"{start}-{str(start + 1)[-2:]}"


def key(gid):
    return f"pregame:{gid}"


# ---------------------------------------------------------------- layer 1: compute + store
def plays_from_db(conn, season):
    games = {}
    with conn.cursor() as cur:
        cur.execute("""SELECT g.game_id, g.home_id, g.away_id, p.payload
                       FROM games g JOIN plays p USING (game_id)
                       WHERE g.season = %s ORDER BY g.game_id, p.play_idx""", (season,))
        for gid, h, a, payload in cur:
            games.setdefault(gid, (h, a, []))[2].append(payload)
    return games


def plays_from_folder(folder):
    ids = team_ids_by_game()
    games = {}
    for f in glob.glob(str(Path(folder) / "pbp_*.csv")):
        gid = Path(f).stem[4:]
        d = pd.read_csv(f, low_memory=False)
        if "created" not in d.columns or d.empty or gid not in ids:
            continue
        d = d.sort_values(["created", "sequence"])
        d = d.astype(object).where(d.notna(), None)
        games[gid] = (*ids[gid], d.to_dict("records"))
    return games


def compute(games):
    """games: {game_id: (home_id, away_id, [play dicts])} -> (players DataFrame, teams DataFrame)."""
    coefs = lm.load_coefs(DATA)
    allp = pd.DataFrame([{"event_type": p.get("event_type"), "statistics": p.get("statistics")}
                         for _, _, plays in games.values() for p in plays])
    pct = lm.team_shooting(allp)
    per_player, ids, paint, names, n_games = {}, {}, {}, {}, {}
    for gid, (h, a, plays) in games.items():
        g = GameSignals(gid, h, a, {}, pct, coefs)
        for p in plays:
            g.ingest(p)
        for (player, team), v in g.live.s["players"].items():
            per_player.setdefault((player, team), []).append(v)
            ids.setdefault((player, team), g.player_ids.get((player, team)) or player)
        for tid in (h, a):
            acc = paint.setdefault(tid, np.zeros(3))
            acc += g.paint[tid]
            names[tid] = g.name(tid)
            n_games[tid] = n_games.get(tid, 0) + 1
    players = pd.DataFrame([dict(player_id=ids[k], name=k[0], team_id=k[1], games=len(v),
                                 impact_avg=float(np.mean(v)),
                                 impact_sd=float(np.std(v, ddof=1)) if len(v) > 1 else None)
                            for k, v in per_player.items()])
    league = {k: pct.get(("_league", k), LEAGUE_DEFAULT[k]) for k in LEAGUE_DEFAULT}
    trows = [dict(team_id="_league", name="league average", games=len(games),
                  paint_share=sum(v[0] for v in paint.values()) / max(sum(v[1] for v in paint.values()), 1),
                  paint_fg_pct=sum(v[2] for v in paint.values()) / max(sum(v[0] for v in paint.values()), 1),
                  fg2_pct=league["2"], fg3_pct=league["3"], ft_pct=league["ft"])]
    for tid, (pa, fga, pm) in paint.items():
        trows.append(dict(team_id=tid, name=names[tid], games=n_games[tid],
                          paint_share=pa / fga if fga else None, paint_fg_pct=pm / pa if pa else None,
                          fg2_pct=pct.get((tid, "2")), fg3_pct=pct.get((tid, "3")), ft_pct=pct.get((tid, "ft"))))
    return players, pd.DataFrame(trows)


def save_db(conn, season, players, teams):
    from psycopg2.extras import execute_values
    with conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO player_baselines (season, player_id, team_id, name, games, impact_avg, impact_sd, updated_at)
            VALUES %s ON CONFLICT (season, player_id, team_id) DO UPDATE SET name = EXCLUDED.name,
              games = EXCLUDED.games, impact_avg = EXCLUDED.impact_avg, impact_sd = EXCLUDED.impact_sd,
              updated_at = now()""",
            [(season, r.player_id, r.team_id, r.name, int(r.games), r.impact_avg,
              None if pd.isna(r.impact_sd) else r.impact_sd, pd.Timestamp.now(tz="UTC"))
             for r in players.itertuples()])
        execute_values(cur, """
            INSERT INTO team_baselines (season, team_id, name, games, paint_share, paint_fg_pct, fg2_pct,
                                        fg3_pct, ft_pct, updated_at)
            VALUES %s ON CONFLICT (season, team_id) DO UPDATE SET name = EXCLUDED.name, games = EXCLUDED.games,
              paint_share = EXCLUDED.paint_share, paint_fg_pct = EXCLUDED.paint_fg_pct,
              fg2_pct = EXCLUDED.fg2_pct, fg3_pct = EXCLUDED.fg3_pct, ft_pct = EXCLUDED.ft_pct, updated_at = now()""",
            [(season, r.team_id, r.name, int(r.games), r.paint_share, r.paint_fg_pct, r.fg2_pct, r.fg3_pct,
              r.ft_pct, pd.Timestamp.now(tz="UTC")) for r in teams.itertuples()])


def offline_paths(season):
    return DATA / f"baselines_{season}_players.csv", DATA / f"baselines_{season}_teams.csv"


# ---------------------------------------------------------------- layer 2: per-game snapshot
def load_rows(season, team_ids, conn=None):
    """Baseline rows for two teams (+ league) from Postgres, or the offline CSVs if there's no DB."""
    ids = list(team_ids) + ["_league"]
    if conn is not None:
        players = pd.read_sql("SELECT * FROM player_baselines WHERE season = %(s)s AND team_id = ANY(%(t)s)",
                              conn, params={"s": season, "t": ids})
        teams = pd.read_sql("SELECT * FROM team_baselines WHERE season = %(s)s AND team_id = ANY(%(t)s)",
                            conn, params={"s": season, "t": ids})
        return players, teams
    fp, ft = offline_paths(season)
    if not fp.exists():
        return pd.DataFrame(columns=["team_id"]), pd.DataFrame(columns=["team_id"])
    players, teams = pd.read_csv(fp), pd.read_csv(ft)
    return players[players.team_id.isin(ids)], teams[teams.team_id.isin(ids)]


def build_pregame(gid, season, home_id, away_id, players, teams):
    pg = PreGame(game_id=gid, season=season, schema_version=2)
    ts = Timestamp()
    ts.GetCurrentTime()
    pg.baselines_as_of.CopyFrom(ts)
    trow = {r.team_id: r for r in teams.itertuples()}
    lg = trow.get("_league")
    for k, col in (("2", "fg2_pct"), ("3", "fg3_pct"), ("ft", "ft_pct")):
        val = getattr(lg, col) if lg is not None else None
        pg.extra_features[f"league_{col}"] = float(val) if val is not None and pd.notna(val) else LEAGUE_DEFAULT[k]
    for side, tid in (("home", home_id), ("away", away_id)):
        prof = getattr(pg, side)
        prof.team.team_id = tid
        t = trow.get(tid)
        if t is not None:
            prof.team.name = t.name or ""
            prof.games_played = int(t.games)
            for col in ("paint_share", "paint_fg_pct", "fg2_pct", "fg3_pct", "ft_pct"):
                v = getattr(t, col)
                if v is not None and pd.notna(v):
                    setattr(prof, col, float(v))
        for r in players[players.team_id == tid].itertuples():
            p = prof.players[str(r.player_id)]
            p.player_id, p.name, p.team_id, p.games = str(r.player_id), r.name, tid, int(r.games)
            p.impact_per_game = float(r.impact_avg)
            if r.impact_sd is not None and pd.notna(r.impact_sd):
                p.impact_sd = float(r.impact_sd)
    return pg


def get_context(r, gid, home_id, away_id, season=None, conn=None, refresh=False):
    """Cache-aside: the PreGame snapshot from Redis; on a miss build it from Postgres/CSVs and cache it."""
    raw = None if refresh else r.get(key(gid))
    if raw:
        pg = PreGame()
        pg.ParseFromString(raw)
        return pg, "redis"
    season = season or season_of(pd.Timestamp.now(tz="UTC"))
    players, teams = load_rows(season, (home_id, away_id), conn)
    pg = build_pregame(gid, season, home_id, away_id, players, teams)
    r.set(key(gid), pg.SerializeToString(), ex=TTL)
    return pg, "postgres" if conn is not None else "offline csv"


def norms_from_pregame(pg):
    """PreGame -> the three lookups the live engine uses."""
    player_norms, team_paint, pct = {}, {}, {}
    for prof in (pg.home, pg.away):
        tid = prof.team.team_id
        for p in prof.players.values():
            if p.games >= MIN_PLAYER_GAMES and p.HasField("impact_sd"):
                player_norms[(p.name, tid)] = (p.impact_per_game, p.impact_sd)
        if prof.HasField("paint_share"):
            team_paint[tid] = prof.paint_share
        for k, col in (("2", "fg2_pct"), ("3", "fg3_pct"), ("ft", "ft_pct")):
            if prof.HasField(col):
                pct[(tid, k)] = getattr(prof, col)
    for k, col in (("2", "fg2_pct"), ("3", "fg3_pct"), ("ft", "ft_pct")):
        pct[("_league", k)] = pg.extra_features.get(f"league_{col}", LEAGUE_DEFAULT[k])
    return player_norms, team_paint, pct


def connect_db():
    try:
        from db import connect
        return connect()
    except Exception as e:                     # noqa: BLE001  no Postgres -> offline CSVs
        print(f"Postgres unavailable ({type(e).__name__}); using offline baseline CSVs if present")
        return None


# ---------------------------------------------------------------- commands
def cmd_build(a):
    if a.folder:
        games = plays_from_folder(a.folder)
    else:
        conn = connect_db()
        if conn is None:
            raise SystemExit("no Postgres: pass --folder")
        games = plays_from_db(conn, a.season)
    if not games:
        raise SystemExit("no finished games found")
    players, teams = compute(games)
    print(f"{a.season}: {len(games)} games -> {len(players)} players "
          f"({(players.games >= MIN_PLAYER_GAMES).sum()} with {MIN_PLAYER_GAMES}+ games), {len(teams) - 1} teams")
    if a.no_db:
        fp, ft = offline_paths(a.season)
        players.to_csv(fp, index=False)
        teams.to_csv(ft, index=False)
        print(f"wrote {fp.name}, {ft.name}")
        return
    from db import init_schema
    conn = connect_db()
    init_schema(conn)
    save_db(conn, a.season, players, teams)
    print("upserted into player_baselines / team_baselines")


def redis_client():
    import redis
    return redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=6379)


def cmd_prestage(a):
    s = pd.read_csv(DATA / a.schedule, low_memory=False)
    day = pd.to_datetime(s.scheduled, utc=True).dt.tz_convert("US/Eastern").dt.date.astype(str)
    s = s[day == a.date]
    r, conn = redis_client(), connect_db()
    for g in s.to_dict("records"):
        pg, src = get_context(r, g["id"], g["home.id"], g["away.id"], a.season, conn, refresh=True)
        print(f"  {g['away.name']} @ {g['home.name']}: {len(pg.home.players) + len(pg.away.players)} players, "
              f"paint norms {'yes' if pg.home.HasField('paint_share') and pg.away.HasField('paint_share') else 'missing'}"
              f" ({src})")
    print(f"cached {len(s)} games for {a.date} (TTL {TTL // 3600} h)")


def cmd_show(a):
    raw = redis_client().get(key(a.game_id))
    if not raw:
        raise SystemExit("no snapshot cached for that game")
    pg = PreGame()
    pg.ParseFromString(raw)
    for prof in (pg.away, pg.home):
        top = sorted(prof.players.values(), key=lambda p: -p.impact_per_game)[:3]
        print(f"{prof.team.name}: paint share {prof.paint_share:.0%} ({prof.games_played} games) | top impact: "
              + ", ".join(f"{p.name} {p.impact_per_game:+.1f}" for p in top))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build", "prestage", "show"])
    ap.add_argument("game_id", nargs="?")
    ap.add_argument("--season", default=season_of(pd.Timestamp.now(tz="UTC")))
    ap.add_argument("--folder", help="build from pbp CSVs instead of the Postgres plays table")
    ap.add_argument("--no-db", action="store_true", help="build: write offline CSVs instead of Postgres")
    ap.add_argument("--date", help="prestage: YYYY-MM-DD (US/Eastern)")
    ap.add_argument("--schedule", default="schedule_2026.csv")
    a = ap.parse_args()
    {"build": cmd_build, "prestage": cmd_prestage, "show": cmd_show}[a.cmd](a)


if __name__ == "__main__":
    main()

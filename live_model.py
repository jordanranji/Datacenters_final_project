"""
Live engine: replay play-by-play as if watching the game, checking in at every 5-minute odds snapshot.

Per game:
  1. Start from Vegas: the pregame line (median of DraftKings / BetMGM / FanDuel / Caesars).
  2. Ingest plays one by one (cheap: only accumulates). Each play's stat entries are valued with the
     trained play-impact model (IMPACT_MODEL in play_impact_model.py) and credited to the player who made
     them: shots = k * (points - p * value), plus learned values for rebounds, turnovers, steals, fouls...
  3. At each checkpoint (every 5 min, after all plays up to that snapshot are in) compute:
       model_line     our running line: Vegas pregame + every predicted 5-min move so far
       pred_live      last Vegas live line + our predicted move for the last 5 min
       anomaly        Vegas live line - pred_live  (market moved more/less than the plays justify)
       hot / cold     each player's impact so far vs. his season norm (leave-this-game-out), as excess
                      points and a z-score; weighted 1.0 if on the court, BENCH_W if on the bench, 1.0 if
                      the game has no lineup data. Team hot score = sum over its players.
       hot_diff       home hot score - away hot score; call = "fade" the hotter team if |hot_diff| >= FADE_AT
  4. Backtest: does the rest of the game regress against the hot team relative to the live line?

Run:   python3 live_model.py                 replay every game, save data/live_replay.csv, print backtest
       python3 live_model.py --game <id>     print the live feed for one game
Needs: data/play_impact_coefs.csv (run play_impact_model.py first), pbp_csv/, odds_long.csv,
       pregame_odds.csv, schedule_2022.csv

The LiveGame state is plain JSON (to_dict / from_dict), so the Kafka worker can keep it in Redis:
ingest() on every play, checkpoint() from a 5-minute job that also reads the live line.
"""
import argparse
import ast
import glob
import json
from pathlib import Path

import numpy as np
import pandas as pd

import play_impact_model as pim

BENCH_W = 0.5            # weight on a player's excess while he sits (he will likely return)
FADE_AT = 2.0            # |hot_diff| in spread points that triggers a fade call
MIN_GAMES = 3            # player needs this many other games to have a norm
SD_FLOOR = 1.0           # floor on a player's per-game SD (avoids huge z from tiny samples)
FOUL_STATS = ("personalfoul", "technicalfoul", "flagrantfoul")


# ---------------------------------------------------------------- helpers
def as_list(x):
    if isinstance(x, list):
        return x
    if isinstance(x, str):
        try:
            return ast.literal_eval(x)
        except (ValueError, SyntaxError):
            return []
    return []


def game_seconds(period, clock):
    mm, ss = (float(v) for v in str(clock).split(":")[:2])
    left, per = mm * 60 + ss, int(period)
    return (per - 1) * 1200 + (1200 - left) if per <= 2 else 2400 + (per - 3) * 300 + (300 - left)


def load_coefs(data: Path):
    c = pd.read_csv(data / "play_impact_coefs.csv", index_col=0)[pim.IMPACT_MODEL].dropna()
    return c.to_dict()


def team_shooting(pbp: pd.DataFrame, prior_n=50):
    """p[(team_id, kind)] for kind in 2 / 3 / ft, shrunk toward the league average."""
    rows = []
    for e, s in zip(pbp.event_type, pbp.statistics):
        for x in as_list(s):
            if x.get("type") in ("fieldgoal", "freethrow"):
                kind = "ft" if x["type"] == "freethrow" else ("3" if e.startswith("threepoint") else "2")
                rows.append((x["team"]["id"], kind, bool(x.get("made"))))
    d = pd.DataFrame(rows, columns=["team", "kind", "made"])
    league = d.groupby("kind").made.mean()
    g = d.groupby(["team", "kind"]).made.agg(["sum", "count"]).reset_index()
    g["p"] = (g["sum"] + prior_n * g.kind.map(league)) / (g["count"] + prior_n)
    out = {(r.team, r.kind): r.p for r in g.itertuples()}
    out.update({("_league", k): v for k, v in league.items()})
    return out


# ---------------------------------------------------------------- live state
class LiveGame:
    def __init__(self, game_id, home_id, away_id, home_name, away_name, pregame_spread,
                 coefs, pct, player_norms=None, team_norms=None):
        self.g = dict(game_id=game_id, home_id=home_id, away_id=away_id, home_name=home_name,
                      away_name=away_name, E=-pregame_spread)          # E = pregame expected home margin
        self.coefs, self.pct = coefs, pct
        self.player_norms = player_norms or {}      # (player, team_id) -> (avg, sd)
        self.team_norms = team_norms or {}          # team_id -> avg
        self.s = dict(t=0.0, lead=0, home_pts=0, away_pts=0, pending=0.0,
                      t_last=0.0, lead_last=0, model_line=-pregame_spread, live_last=-pregame_spread,
                      players={}, teams={home_id: 0.0, away_id: 0.0}, on_court={}, n_plays=0)

    # ---- serialization (Redis)
    def to_dict(self):
        s = dict(self.s, players={f"{k[0]}|{k[1]}": v for k, v in self.s["players"].items()},
                 on_court={k: sorted(v) for k, v in self.s["on_court"].items()})
        return {"g": self.g, "s": s}

    @classmethod
    def from_dict(cls, d, coefs, pct, player_norms=None, team_norms=None):
        g = d["g"]
        obj = cls(g["game_id"], g["home_id"], g["away_id"], g["home_name"], g["away_name"], -g["E"],
                  coefs, pct, player_norms, team_norms)
        s = dict(d["s"])
        s["players"] = {tuple(k.split("|", 1)): v for k, v in s["players"].items()}
        s["on_court"] = {k: set(v) for k, v in s["on_court"].items()}
        obj.s = s
        return obj

    # ---- per play: only accumulates
    def stat_value(self, event, x):
        c, t = self.coefs, x.get("type")
        if t in ("fieldgoal", "freethrow"):
            val = 1 if t == "freethrow" else (3 if event.startswith("threepoint") else 2)
            kind = "ft" if t == "freethrow" else str(val)
            p = self.pct.get((x["team"]["id"], kind), self.pct.get(("_league", kind), 0.5))
            return c.get("poe_home", 0) * ((val if x.get("made") else 0) - p * val)
        if t == "rebound":
            return c.get("off_reb" if x.get("rebound_type") == "offensive" else "def_reb", 0)
        if t in ("turnover", "steal", "block", "assist"):
            return c.get(t, 0)
        return 0.0

    def ingest(self, play):
        s, g = self.s, self.g
        event = play.get("event_type", "")
        if play.get("clock") is not None and play.get("period") is not None:
            s["t"] = max(s["t"], game_seconds(play["period"], play["clock"]))
        if pd.notna(play.get("home_points")):
            s["home_pts"], s["away_pts"] = int(play["home_points"]), int(play["away_points"])
            s["lead"] = s["home_pts"] - s["away_pts"]
        for side in ("home", "away"):
            lineup = as_list(play.get(f"on_court.{side}.players"))
            if lineup:
                s["on_court"][g[f"{side}_id"]] = {pl["full_name"] for pl in lineup}

        stats, foul_done = as_list(play.get("statistics")), False
        for x in stats:
            team = x.get("team", {}).get("id")
            if team not in (g["home_id"], g["away_id"]):
                continue
            if x.get("type") in FOUL_STATS:                     # one foul value per play
                if foul_done:
                    continue
                foul_done = True
                key = ("technical" if event in pim.TECH or x["type"] != "personalfoul"
                       else event if event in ("shootingfoul", "offensivefoul") else "personalfoul")
                v = self.coefs.get(key, 0)
            else:
                v = self.stat_value(event, x)
            if not v:
                continue
            sign = 1 if team == g["home_id"] else -1
            s["pending"] += sign * v
            s["teams"][team] = s["teams"].get(team, 0) + v
            player = x.get("player", {}).get("full_name")
            if player:
                s["players"][(player, team)] = s["players"].get((player, team), 0) + v
        s["n_plays"] += 1

    # ---- every 5 minutes
    def checkpoint(self, live_spread=None):
        s, g, c = self.s, self.g, self.coefs
        elapsed = s["t"] - s["t_last"]
        move = (s["pending"] + c.get("drift", 0) * g["E"] * elapsed / 2400
                + c.get("lead_lock", 0) * s["lead_last"] * elapsed / 2400)
        s["model_line"] += move
        pred_live = s["live_last"] + move
        live = -live_spread if live_spread is not None and pd.notna(live_spread) else None

        f = min(max(s["t"] / 2400, 1e-3), 1.0)
        hot = {g["home_id"]: 0.0, g["away_id"]: 0.0}
        flags = []
        for (player, team), imp in s["players"].items():
            norm = self.player_norms.get((player, team))
            if norm is None:
                continue
            avg, sd = norm
            excess = imp - avg * f
            z = excess / (max(sd, SD_FLOOR) * np.sqrt(f))
            lineup = s["on_court"].get(team)
            on = None if lineup is None else player in lineup
            w = 1.0 if on is None or on else BENCH_W
            hot[team] += w * excess
            flags.append((player, team, round(excess, 2), round(z, 2), on))
        hot_diff = hot[g["home_id"]] - hot[g["away_id"]]
        call = None
        if abs(hot_diff) >= FADE_AT:
            call = f"fade {g['home_name'] if hot_diff > 0 else g['away_name']}"
        flags.sort(key=lambda r: -abs(r[3]))

        out = dict(game_id=g["game_id"], minute=round(s["t"] / 60, 1), home_pts=s["home_pts"],
                   away_pts=s["away_pts"], vegas_pregame=round(g["E"], 2),
                   vegas_live=live, model_line=round(s["model_line"], 2), pred_live=round(pred_live, 2),
                   anomaly=None if live is None else round(live - pred_live, 2),
                   hot_home=round(hot[g["home_id"]], 2), hot_away=round(hot[g["away_id"]], 2),
                   hot_diff=round(hot_diff, 2), call=call,
                   team_vs_norm_home=self._team_excess(g["home_id"], f),
                   team_vs_norm_away=self._team_excess(g["away_id"], f),
                   top_flags="; ".join(f"{p} {'on' if o else 'bench' if o is False else ''} z={z:+.1f}"
                                       for p, _, _, z, o in flags[:3]))
        s["pending"], s["t_last"], s["lead_last"] = 0.0, s["t"], s["lead"]
        if live is not None:
            s["live_last"] = live
        return out

    def _team_excess(self, team, f):
        avg = self.team_norms.get(team)
        return None if avg is None else round(self.s["teams"].get(team, 0) - avg * f, 2)


# ---------------------------------------------------------------- replay over the season
def load_all(data: Path):
    pbp = {}
    for fpath in glob.glob(str(data / "pbp_csv" / "pbp_*.csv")):
        gid = Path(fpath).stem.replace("pbp_", "")
        d = pd.read_csv(fpath, low_memory=False)
        if "created" not in d.columns or d.empty:        # extended_boxscore games have no plays
            continue
        d["created"] = pd.to_datetime(d.created, utc=True)
        pbp[gid] = d.sort_values(["created", "sequence"]).reset_index(drop=True)
    sched = pd.read_csv(data / "schedule_2022.csv", low_memory=False).set_index("id")
    pre = pd.read_csv(data / "pregame_odds.csv")
    pre = pre[pre.sportsbook.isin(pim.BOOKS)].groupby("game_id").spread_home.median()
    o = pd.read_csv(data / "odds_long.csv")
    o = o[(o.market == "spreads") & (o.team == o.home_team) & o.book.isin(pim.BOOKS)]
    o["snapshot"] = pd.to_datetime(o.snapshot, utc=True)
    live = o.groupby(["game_id", "snapshot"]).point.median()
    return pbp, sched, pre, live


def run_game(gid, plays, sched, pre_spread, live, coefs, pct, pnorms=None, tnorms=None):
    r = sched.loc[gid]
    game = LiveGame(gid, r["home.id"], r["away.id"], r["home.name"], r["away.name"], pre_spread,
                    coefs, pct, pnorms, tnorms)
    if live is not None and gid in live.index.get_level_values(0):
        snaps = live.loc[gid]
        snaps = snaps[(snaps.index > plays.created.min()) & (snaps.index <= plays.created.max())]
    else:
        snaps = pd.Series(dtype=float)
    out, i, recs = [], 0, plays.to_dict("records")
    for snap, line in snaps.items():
        while i < len(recs) and recs[i]["created"] <= snap:     # load every play from the last 5 min
            game.ingest(recs[i]); i += 1
        row = game.checkpoint(line)
        row["snapshot"] = snap
        out.append(row)
    while i < len(recs):
        game.ingest(recs[i]); i += 1
    return out, game


def norms_leave_one_out(totals: pd.DataFrame, key):
    """totals: rows (game_id, key..., impact). Returns {game_id: {key: (avg, sd)}} excluding that game."""
    res = {}
    g = totals.groupby(key).impact
    s, ss, n = g.transform("sum"), g.transform(lambda v: (v ** 2).sum()), g.transform("count")
    loo_n = n - 1
    loo_mean = (s - totals.impact) / loo_n.replace(0, np.nan)
    loo_var = ((ss - totals.impact ** 2) - loo_n * loo_mean ** 2) / (loo_n - 1).replace(0, np.nan)
    t = totals.assign(avg=loo_mean, sd=np.sqrt(loo_var.clip(lower=0)), n=loo_n)
    t = t[t.n >= MIN_GAMES]
    for r in t.itertuples():
        k = tuple(getattr(r, c) for c in key) if len(key) > 1 else getattr(r, key[0])
        res.setdefault(r.game_id, {})[k] = (r.avg, r.sd)
    return res


def backtest(rep: pd.DataFrame):
    d = rep.dropna(subset=["vegas_live"]).copy()
    d = d[(d.minute >= 5) & (d.minute <= 35)]                  # leave time for regression to happen
    d["rest"] = d.final_margin - d.vegas_live                  # how the rest of the game beat the live line
    X = d.hot_diff.values
    lam = (X * d.rest).sum() / (X * X).sum()
    games = d.game_id.unique()
    rng = np.random.default_rng(0)
    boots = []
    for _ in range(2000):
        b = d[d.game_id.isin(rng.choice(games, len(games)))]
        boots.append((b.hot_diff * b.rest).sum() / (b.hot_diff ** 2).sum())
    print(f"\nRegression test on {len(d)} checkpoints (min 5-35), {len(games)} games")
    print(f"  rest-of-game vs live line = {lam:+.3f} x hot_diff   "
          f"(90% game-bootstrap CI {np.percentile(boots, 5):+.3f} to {np.percentile(boots, 95):+.3f})")
    print("  negative = hot teams regress MORE than the live line expects (fade works)")
    for th in (1, 2, 3, 4):
        m = d[d.hot_diff.abs() >= th]
        win = np.sign(m.rest) == -np.sign(m.hot_diff)
        push = m.rest == 0
        first = m.groupby("game_id").head(1)
        wf = (np.sign(first.rest) == -np.sign(first.hot_diff))[first.rest != 0]
        print(f"  |hot_diff|>={th}: fade every checkpoint {win[~push].mean():.3f} (n={(~push).sum()}) | "
              f"first call per game {wf.mean():.3f} (n={len(wf)})")
    a = d.anomaly.dropna()
    print(f"\nModel vs market: one-step anomaly (live - predicted) mean {a.mean():+.2f}, SD {a.std():.2f}; "
          f"cumulative model_line MAE vs live {np.abs(d.model_line - d.vegas_live).mean():.2f}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(Path(__file__).resolve().parent / "data"))
    ap.add_argument("--game", help="print the live feed for one game id")
    args = ap.parse_args()
    data = Path(args.data)

    coefs = load_coefs(data)
    pbp, sched, pre, live = load_all(data)
    pct = team_shooting(pd.concat(pbp.values()))
    games = [g for g in pbp if g in pre.index and g in sched.index]

    # pass 1: every player's / team's impact per game -> leave-one-game-out norms
    prow, trow = [], []
    for gid in games:
        _, gm = run_game(gid, pbp[gid], sched, pre[gid], None, coefs, pct)
        prow += [(gid, p, t, v) for (p, t), v in gm.s["players"].items()]
        trow += [(gid, t, v) for t, v in gm.s["teams"].items()]
    pnorms = norms_leave_one_out(pd.DataFrame(prow, columns=["game_id", "player", "team", "impact"]),
                                 ["player", "team"])
    tnorms = {gid: {k: v[0] for k, v in d.items()} for gid, d in norms_leave_one_out(
        pd.DataFrame(trow, columns=["game_id", "team", "impact"]), ["team"]).items()}

    # pass 2: live replay with norms
    rows = []
    if args.game and args.game not in games:
        raise SystemExit(f"{args.game}: no pregame line from {pim.BOOKS} (or no play-by-play) for this game")
    for gid in ([args.game] if args.game else games):
        out, _ = run_game(gid, pbp[gid], sched, pre[gid], live, coefs, pct,
                          pnorms.get(gid, {}), tnorms.get(gid, {}))
        final = sched.loc[gid, "home_points"] - sched.loc[gid, "away_points"]
        for r in out:
            r.update(home=sched.loc[gid, "home.name"], away=sched.loc[gid, "away.name"], final_margin=final)
        rows += out
    rep = pd.DataFrame(rows)

    pd.set_option("display.width", 250, "display.max_colwidth", 80)
    if args.game:
        cols = ["minute", "home_pts", "away_pts", "vegas_live", "model_line", "pred_live", "anomaly",
                "hot_home", "hot_away", "call", "top_flags"]
        print(f"{rep.home.iloc[0]} vs {rep.away.iloc[0]} | pregame home margin {rep.vegas_pregame.iloc[0]:+.1f} "
              f"| final {rep.final_margin.iloc[0]:+.0f}   (lines are HOME margin: + = home favored)")
        print(rep[cols].to_string(index=False))
        return
    rep.to_csv(data / "live_replay.csv", index=False)
    print(f"Replayed {rep.game_id.nunique()} games, {len(rep)} checkpoints -> {data / 'live_replay.csv'}")
    backtest(rep)


if __name__ == "__main__":
    main()

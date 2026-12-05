"""
Play-impact model: how much does each play type move the live spread?

Unit of data = one odds window (~5 min of game, between two live-odds snapshots).
Target  y = -(home_spread_after - home_spread_before)   -> spread movement in the HOME team's favor, in points.
Features = (home count - away count) of each play type inside the window, plus a time-decay ("drift") term:
    drift = E * elapsed / 2400, E = pregame expected home margin (= -pregame spread).
    With no scoring, a favorite's edge shrinks as time runs out, so the line drifts toward the underdog.

Three versions:
  A  all plays learned           y ~ drift + every play type (made/missed shots included)
  B  shots = exact points        y - net_points ~ drift + non-shot plays   (misses fixed at 0)
  C  shots = points over expected y - net_(pts - p*val) ~ drift + non-shot plays
                                  made 3 = 3 - 3p, missed 3 = -3p, same for 2s and FTs (p = team's season %)
  B_scaled / C_scaled             same fixed shot values, times ONE learned scale k (the live line only
                                  moves ~0.6 pt per point scored in this data, so k=1 is too strong)
  *_t versions                    k depends on game time: k(f) = k0 + k1 * f, f = fraction of regulation
                                  elapsed at the play (the market discounts early leads: ~0.6/pt early,
                                  ~0.95/pt late). "_t_all" also lets every non-shot play's value vary with f.
                                  Result: k stays ~0.50 all game, R2 does not improve.
  *_lock versions                 add lead_lock = lead at window start x elapsed/2400: the existing lead
                                  "locks in" as time runs (this is where the early-lead discount shows up).
                                  Improves R2; C_scaled_lock is the IMPACT_MODEL.
NOTE: plays_with_odds.csv has no free throws or timeouts (odds_pull.py KEEP list), so FT points are missing.

Scored with 5-fold cross-validation grouped by game (a game's windows never sit in train and test together).

Lines: only the books in BOOKS (DraftKings, BetMGM, FanDuel, Caesars = "williamhill_us"), rebuilt from
odds_long.csv / pregame_odds.csv, so no new API pulls. Override with --books.

Run:  python3 play_impact_model.py           (from the project folder)
Outputs (data/):
  play_impact_results.csv    CV fit for A/B/C + baselines
  play_impact_coefs.csv      points of spread per play, by model
  plays_with_impact.csv      every play with its impact under IMPACT_MODEL (home-team-positive and own-team-positive)
  player_impact.csv          per-player average spread impact per game (IMPACT_MODEL)
  team_impact.csv            per-team average spread impact per game + window volatility
"""
import argparse
import ast
import glob
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.model_selection import GroupKFold

SHOT_VALUE = {"twopointmade": 2, "twopointmiss": 2, "threepointmade": 3, "threepointmiss": 3,
              "freethrowmade": 1, "freethrowmiss": 1}
SHOT_KIND = {"twopointmade": "2", "twopointmiss": "2", "threepointmade": "3", "threepointmiss": "3",
             "freethrowmade": "ft", "freethrowmiss": "ft"}
MADE = {"twopointmade", "threepointmade", "freethrowmade"}
SHOTS = list(SHOT_VALUE)

# play types the model learns (shots only in model A)
NON_SHOT = ["off_reb", "def_reb", "turnover", "steal", "block", "assist",
            "personalfoul", "shootingfoul", "offensivefoul", "technical", "teamtimeout"]
ALL_PLAYS = SHOTS + NON_SHOT
# Books used for the live + pregame lines (Odds API keys). Caesars is listed as "williamhill_us".
BOOKS = ["draftkings", "betmgm", "fanduel", "williamhill_us"]
BOOK_ALIASES = {"caesars": "williamhill_us"}
NON_SHOT_T = [f"{c}_t" for c in NON_SHOT]
PLAY_LEVEL_EXTRA = ["pts_home", "poe_home", "pts_t", "poe_t"] + NON_SHOT_T
IMPACT_MODEL = "C_scaled_lock"  # model used for per-play / player / team impact (best C version in CV)
TECH = {"technicalfoul", "minortechnicalfoul", "flagrantone", "flagranttwo", "clearpathfoul"}


# ---------------------------------------------------------------- data
def parse_stats(s):
    try:
        return ast.literal_eval(s) if isinstance(s, str) else []
    except (ValueError, SyntaxError):
        return []


def book_lines(data: Path, win: pd.DataFrame, books):
    """Replace the all-book consensus with lines from `books` only.

    Window move = median over the chosen books of each book's own (after - before) move, using only
    books that list the game at BOTH snapshots (so a book dropping in/out can't fake a move).
    Pregame line = median of the chosen books' pregame lines. Windows/games none of them list get NaN.
    """
    books = [BOOK_ALIASES.get(b.lower(), b.lower()) for b in books]
    o = pd.read_csv(data / "odds_long.csv")
    o = o[(o.market == "spreads") & (o.team == o.home_team) & o.book.isin(books)]
    o["snapshot"] = pd.to_datetime(o.snapshot, utc=True)
    line = o.groupby(["game_id", "snapshot", "book"]).point.first().reset_index()

    found = sorted(line.book.unique())
    missing = sorted(set(books) - set(found))
    print(f"Books used: {found}" + (f" | NOT in odds data: {missing}" if missing else ""))
    if not found:
        raise SystemExit("None of the requested books have live lines in odds_long.csv")

    w = win[["game_id", "snapshot_before", "snapshot_after"]].drop_duplicates(["game_id", "snapshot_before"]).copy()
    w["sb"] = pd.to_datetime(w.snapshot_before, utc=True)
    w["sa"] = pd.to_datetime(w.snapshot_after, utc=True)
    x = (w.merge(line.rename(columns={"snapshot": "sb", "point": "before"}), on=["game_id", "sb"])
          .merge(line.rename(columns={"snapshot": "sa", "point": "after"}), on=["game_id", "sa", "book"]))
    x["delta"] = x.after - x.before
    print("Windows with a line, per book:", x.groupby("book").size().to_dict())
    delta = x.groupby(["game_id", "snapshot_before"]).delta.median().rename("home_spread_delta")

    pre = pd.read_csv(data / "pregame_odds.csv")
    pre = pre[pre.sportsbook.isin(books)].groupby("game_id").spread_home.median().rename("pregame_home_spread")

    out = (win.drop(columns=["home_spread_delta", "pregame_home_spread"])
              .merge(delta, on=["game_id", "snapshot_before"], how="left")
              .merge(pre, on="game_id", how="left"))
    print(f"Windows kept: {delta.size} of {w.shape[0]} | games with a pregame line: {pre.size}")
    return out


def load_plays(data: Path, books=BOOKS):
    pbp = pd.concat([pd.read_csv(f, low_memory=False) for f in glob.glob(str(data / "pbp_csv" / "*.csv"))])
    win = book_lines(data, pd.read_csv(data / "plays_with_odds.csv"), books)
    sched = pd.read_csv(data / "schedule_2022.csv", low_memory=False)[["id", "home.id", "home.name", "away.name"]]

    p = win[["id", "game_id", "period", "clock", "event_type", "snapshot_before", "home_points", "away_points",
             "home_spread_delta", "pregame_home_spread"]].merge(
        pbp[["id", "attribution.id", "statistics"]], on="id", how="left")
    p = p.merge(sched, left_on="game_id", right_on="id", suffixes=("", "_g")).drop(columns="id_g")
    p["stats"] = p.statistics.map(parse_stats)

    # game seconds elapsed (halves = 1200s, OT = 300s)
    mm, ss = p.clock.str.split(":", expand=True).astype(float).T.values
    left = mm * 60 + ss
    per = p.period.astype(int)
    p["t"] = np.where(per <= 2, (per - 1) * 1200 + (1200 - left), 2400 + (per - 3) * 300 + (300 - left))

    # primary player + their team for each play
    def primary(stats):
        return (stats[0].get("player", {}).get("full_name"), stats[0].get("team", {}).get("id")) if stats else (None, None)
    p[["player", "player_team"]] = pd.DataFrame(p.stats.map(primary).tolist(), index=p.index)
    p["team_id"] = p["attribution.id"].fillna(p.player_team)
    p["sign"] = np.where(p.team_id == p["home.id"], 1, -1)        # +1 home play, -1 away play
    p.loc[p.team_id.isna(), "sign"] = 0
    p["team"] = np.where(p.sign == 1, p["home.name"], p["away.name"])

    # one-hot of play type (a play row can count for several: miss + block, turnover + steal, ...)
    for c in ALL_PLAYS:
        p[c] = 0.0
    for c in SHOTS + ["turnover", "personalfoul", "shootingfoul", "offensivefoul", "teamtimeout"]:
        p.loc[p.event_type == c, c] = 1.0
    p.loc[p.event_type.isin(TECH), "technical"] = 1.0
    reb_type = p.stats.map(lambda s: next((x.get("rebound_type") for x in s if x.get("type") == "rebound"), None))
    p.loc[(p.event_type == "rebound") & (reb_type == "offensive"), "off_reb"] = 1.0
    p.loc[(p.event_type == "rebound") & (reb_type == "defensive"), "def_reb"] = 1.0
    # steals / blocks / assists ride on another team's play -> sign is flipped for the defender
    has = lambda kind: p.stats.map(lambda s: any(x.get("type") == kind for x in s))
    p.loc[has("assist"), "assist"] = 1.0
    p.loc[has("steal"), "steal"] = -1.0          # steal credited to the *other* team of the turnover
    p.loc[has("block"), "block"] = -1.0          # block credited to the *other* team of the miss
    return p.sort_values(["game_id", "t"]).reset_index(drop=True)


def shooting_pct(p, prior_n=50):
    """Team season % for 2s, 3s, FTs, shrunk toward the league average with prior_n attempts."""
    sh = p[p.event_type.isin(SHOTS)].assign(kind=lambda d: d.event_type.map(SHOT_KIND),
                                             made=lambda d: d.event_type.isin(MADE))
    league = sh.groupby("kind").made.mean()
    g = sh.groupby(["team", "kind"]).made.agg(["sum", "count"]).reset_index()
    g["p"] = (g["sum"] + prior_n * g.kind.map(league)) / (g["count"] + prior_n)
    return g.set_index(["team", "kind"]).p, league


def build_windows(p):
    pct, league = shooting_pct(p)
    is_shot = p.event_type.isin(SHOTS)
    val = p.event_type.map(SHOT_VALUE).fillna(0)
    pts = np.where(p.event_type.isin(MADE), val, 0)
    pp = np.array([pct.get((t, SHOT_KIND.get(e)), league.get(SHOT_KIND.get(e), 0))
                   if s else 0.0 for t, e, s in zip(p.team, p.event_type, is_shot)])
    p["pts_home"] = pts * p.sign                         # model B offset, per play
    p["poe_home"] = (pts - pp * val) * p.sign             # model C offset: points over expected
    # time-weighted copies: the play's value times the fraction of regulation elapsed (OT counts as 1)
    p["f"] = np.clip(p.t / 2400, 0, 1)
    p["pts_t"] = p.pts_home * p.f
    p["poe_t"] = p.poe_home * p.f
    for c in NON_SHOT:
        p[f"{c}_t"] = p[c] * p.sign * p.f
    for c in ALL_PLAYS:
        p[c] = p[c] * p.sign                              # home minus away

    p["lead"] = p.home_points - p.away_points                 # running home lead after the play
    p = p.dropna(subset=["home_spread_delta", "pregame_home_spread"])
    key = ["game_id", "snapshot_before"]
    w = p.groupby(key).agg(**{c: (c, "sum") for c in ALL_PLAYS + PLAY_LEVEL_EXTRA},
                           t_end=("t", "max"), spread_delta=("home_spread_delta", "first"),
                           lead_end=("lead", "last"),
                           pregame=("pregame_home_spread", "first")).reset_index()
    w = w.sort_values(["game_id", "t_end"])
    w["elapsed"] = w.groupby("game_id").t_end.diff().fillna(w.t_end)
    w["drift"] = -w.pregame * w.elapsed / 2400            # = E * elapsed / 2400, E = -pregame spread
    # lead lock-in: the market discounts a lead less as time runs out (~0.6/pt early -> ~0.95/pt late),
    # so an existing lead is worth more each minute it survives. Feature = lead at window start x elapsed.
    w["lead_start"] = w.groupby("game_id").lead_end.shift().fillna(0)
    w["lead_lock"] = w.lead_start * w.elapsed / 2400
    w["y"] = -w.spread_delta
    return w, p


# ---------------------------------------------------------------- models
def cv_fit(w, feats, offset, alpha=1.0, folds=5):
    """Ridge on (y - offset). Returns out-of-fold predictions of y and full-data coefficients."""
    y = w.y.values - offset
    pred = np.zeros(len(w))
    for tr, te in GroupKFold(folds).split(w, groups=w.game_id):
        m = Ridge(alpha=alpha).fit(w.iloc[tr][feats], y[tr])
        pred[te] = m.predict(w.iloc[te][feats]) + offset[te]
    full = Ridge(alpha=alpha).fit(w[feats], y)
    return pred, pd.Series(full.coef_, feats), full.intercept_


def score(y, pred):
    return {"R2": 1 - ((y - pred) ** 2).sum() / ((y - y.mean()) ** 2).sum(),
            "MAE": np.abs(y - pred).mean(), "RMSE": np.sqrt(((y - pred) ** 2).mean())}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(Path(__file__).resolve().parent / "data"))
    ap.add_argument("--books", nargs="+", default=BOOKS,
                    help="sportsbooks to use, e.g. --books draftkings fanduel (caesars = williamhill_us)")
    args = ap.parse_args()
    data = Path(args.data)

    plays = load_plays(data, args.books)
    w, p = build_windows(plays)
    zero = np.zeros(len(w))
    specs = {
        "baseline_drift_only":  (["drift"], zero),
        "baseline_points_only": (["drift"], w.pts_home.values),      # B with no learned plays
        "A_all_plays":          (["drift"] + ALL_PLAYS, zero),
        "B_shots=points":       (["drift"] + NON_SHOT, w.pts_home.values),
        "C_shots=pts_over_exp": (["drift"] + NON_SHOT, w.poe_home.values),
        # same fixed shot values, but one learned scale k on them (market moves ~0.6 pt per point)
        "B_scaled":             (["drift", "pts_home"] + NON_SHOT, zero),
        "C_scaled":             (["drift", "poe_home"] + NON_SHOT, zero),
        # k varies with game time
        "B_scaled_t":           (["drift", "pts_home", "pts_t"] + NON_SHOT, zero),
        "C_scaled_t":           (["drift", "poe_home", "poe_t"] + NON_SHOT, zero),
        "C_scaled_t_all":       (["drift", "poe_home", "poe_t"] + NON_SHOT + NON_SHOT_T, zero),
        # existing lead locks in as time runs
        "B_scaled_lock":        (["drift", "lead_lock", "pts_home"] + NON_SHOT, zero),
        "C_scaled_lock":        (["drift", "lead_lock", "poe_home"] + NON_SHOT, zero),
        "C_scaled_t_lock":      (["drift", "lead_lock", "poe_home", "poe_t"] + NON_SHOT, zero),
    }
    rows, coefs = [], {}
    for name, (feats, off) in specs.items():
        pred, coef, icpt = cv_fit(w, feats, off)
        rows.append({"model": name, **score(w.y.values, pred), "intercept": icpt})
        coefs[name] = coef
    res = pd.DataFrame(rows)
    coef_df = pd.DataFrame(coefs)

    # --- per-play impact under IMPACT_MODEL: sum of (coefficient x the play's own feature value)
    cC = coefs[IMPACT_MODEL].drop(["drift", "lead_lock"], errors="ignore")   # game-state terms, not plays
    p["impact_home"] = sum(p[c] * cC[c] for c in cC.index)   # features are home-signed; + = good for home
    k0, k1 = cC["poe_home"], cC.get("poe_t", 0.0)
    print(f"\n[{IMPACT_MODEL}] k = {k0:.3f} + {k1:.3f} * fraction elapsed"
          + (f" | lead lock-in = {coefs[IMPACT_MODEL]['lead_lock']:.3f}" if "lead_lock" in coefs[IMPACT_MODEL] else ""))
    p["impact_own"] = p.impact_home * p.sign               # + = good for the player's own team
    p.loc[p.sign == 0, "impact_own"] = np.nan

    per_game = p.dropna(subset=["player"]).groupby(["player", "team", "game_id"]).impact_own.sum().reset_index()
    player = per_game.groupby(["player", "team"]).impact_own.agg(
        games="count", avg_impact_per_game="mean", sd_per_game="std").reset_index()
    player = player[player.games >= 3].sort_values("avg_impact_per_game", ascending=False)

    team_game = p.groupby(["team", "game_id"]).impact_own.sum().reset_index()
    team = team_game.groupby("team").impact_own.agg(games="count", avg_impact_per_game="mean").reset_index()
    # volatility: SD of the window spread moves that are NOT explained by the model, from each team's side
    w["resid_C"] = w.y - cv_fit(w, specs[IMPACT_MODEL][0], zero)[0]
    g = plays.drop_duplicates("game_id")[["game_id", "home.name", "away.name"]]
    vol = (w.merge(g, on="game_id").melt(id_vars=["game_id", "y", "resid_C"],
                                          value_vars=["home.name", "away.name"], value_name="team")
             .groupby("team").agg(spread_move_sd=("y", "std"), unexplained_sd=("resid_C", "std")).reset_index())
    team = team.merge(vol, on="team").sort_values("avg_impact_per_game", ascending=False)

    pd.set_option("display.width", 200)
    print(f"{w.game_id.nunique()} games, {len(w)} odds windows, {len(p)} plays\n")
    print("Cross-validated fit (target = spread move toward home, points):")
    print(res.round(3).to_string(index=False))
    print("\nPoints of spread per play (home-positive; shots in B/C are fixed, not learned):")
    print(coef_df.round(3).to_string())
    print(f"\nTop / bottom players by avg spread impact per game (model {IMPACT_MODEL}, >=3 games):")
    print(pd.concat([player.head(8), player.tail(5)]).round(2).to_string(index=False))
    print("\nTeams:")
    print(team.round(2).to_string(index=False))

    res.to_csv(data / "play_impact_results.csv", index=False)
    coef_df.to_csv(data / "play_impact_coefs.csv")
    p[["id", "game_id", "period", "clock", "event_type", "player", "team", "impact_home", "impact_own"]].to_csv(
        data / "plays_with_impact.csv", index=False)
    player.to_csv(data / "player_impact.csv", index=False)
    team.to_csv(data / "team_impact.csv", index=False)
    print(f"\nSaved results to {data}")


if __name__ == "__main__":
    main()

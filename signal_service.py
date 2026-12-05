"""
Live signal service: a SECOND Kafka consumer group on the "pbp" topic. The workers keep the box score
in Redis; this service reads the same plays independently, checks two signals every 5 minutes,
and sends IFTTT notifications.

Signals (rules frozen from the 2022-23 / 2023-24 tests):
  HOT    STICK with the team whose players run hot: player-impact hot gap >= 2 pts, minute 5-35
         (each player's impact so far vs his season norm; live_model.py engine, 22-23 play values)
  PAINT  FADE the team taking more non-rim paint shots than usual: paint-share gap >= 10 pts,
         minute 10-35, both teams >= 15 FGA, only when BOTH teams are in PAINT_CONFS (default WCC, MVC)
Each signal alerts at most once per game (Redis set alerts:<game_id>). Every alert is appended to
data/signal_log.csv so the season can be graded later.

Where the season numbers come from (baselines.py)
  PostgreSQL player_baselines / team_baselines (rebuilt nightly) -> at gamestart this service loads
  the game's PreGame protobuf from Redis key pregame:<game_id> (cache-aside: built from Postgres on a
  miss, TTL 6 h). Kafka carries plays only. Live paint counters: Redis hash game:<id>:shots.
  Alerts: IFTTT + AnomalyAlert protobufs on Redis list alerts:log + data/signal_log.csv.

Setup
  export IFTTT_KEY=...            (IFTTT Webhooks key; event name IFTTT_EVENT, default "hoops_signal")
  export ODDS_API_KEY=...         (live line in the alert; 1 credit per check that fires; --no-odds skips it)
  python3 baselines.py build --season 2026-27            nightly: finished games in Postgres -> baselines
  python3 baselines.py prestage --date 2026-12-05        optional: warm Redis before tip
Run
  python3 signal_service.py test                       send one test notification and exit
  python3 signal_service.py run                        live: checks each game when live_poller.py says its
                                                       5-minute batch is in (or every 5 min of wall-clock)
  python3 signal_service.py run --game-clock --from-beginning --demo
                                                       replays (producer.py): check every 5 game-minutes,
                                                       and --demo also sends one status alert per game
IFTTT applet: "If Webhooks receives event hoops_signal, then send a notification" with
  {{Value1}}  /  {{Value2}}  /  {{Value3}}   =   bet / reason / backtest record
"""
import argparse
import csv
import glob
import json
import os
import re
import sys
import time
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
import requests

import live_model as lm

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
LOG = DATA / "signal_log.csv"
KENPOM = DATA / "kenpom_2026.csv"

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
TOPIC, GROUP = "pbp", "signal-engine"
IFTTT_EVENT = os.environ.get("IFTTT_EVENT", "hoops_signal")
ODDS_URL = "https://api.the-odds-api.com/v4/sports/basketball_ncaab/odds"
BOOKS = "draftkings,betmgm,fanduel,williamhill_us"            # williamhill_us = Caesars

HOT_GAP, HOT_WIN = 2.0, (5, 35)
PAINT_GAP, PAINT_WIN, MIN_FGA = 0.10, (10, 35), 15
PAINT_CONFS = {"WCC", "MVC"}
RECORD = {"HOT": "2023-24 out-of-sample: 53.8% (176/327)",
          "PAINT": "WCC+MVC 2023-24: 54.7% (52/95)"}


# ---------------------------------------------------------------- helpers
def shot_zone(event, stat, play):
    """rim / paint (non-rim) / mid / three, from shot type + court coordinates (same as model_tests)."""
    if str(event).startswith("threepoint"):
        return "three"
    x, y = play.get("location.coord_x"), play.get("location.coord_y")
    d = None
    if x is not None and y is not None and pd.notna(x) and pd.notna(y):
        bx = 63 if play.get("attribution.team_basket") == "left" else 1065
        d = np.hypot(float(x) - bx, float(y) - 300) / 12
    if stat.get("shot_type") in ("layup", "dunk") or (d is not None and d < 4):
        return "rim"
    if play.get("location.action_area") in ("inthepaint", "underbasket") or (d is not None and d < 10):
        return "paint"
    return "mid"


def mascot(name):
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z ]", "", s).split()[-1] if s.strip() else ""


def team_ids_by_game():
    ids = {}
    for f in glob.glob(str(DATA / "schedule_*.csv")):
        s = pd.read_csv(f, usecols=["id", "home.id", "away.id"], low_memory=False)
        ids.update({r.id: (r._2, r._3) for r in s.itertuples()})
    return ids


# ---------------------------------------------------------------- one game
class GameSignals:
    def __init__(self, gid, home_id, away_id, player_norms, pct, coefs, team_paint=None):
        self.gid, self.home_id, self.away_id = gid, home_id, away_id
        self.team_paint = team_paint or {}                         # season paint share per team
        self.names, self.player_ids = {}, {}
        self.paint = {home_id: [0, 0, 0], away_id: [0, 0, 0]}      # [non-rim paint FGA, FGA, paint makes]
        self.live = lm.LiveGame(gid, home_id, away_id, "Home", "Away", 0.0, coefs, pct, player_norms)
        self.next_check = 300.0                                    # game-clock mode: every 5 game-minutes
        self.final = False

    def ingest(self, play):
        p = dict(play)
        p["period"] = play.get("period_sequence") or play.get("period") or play.get("period_number")
        for x in lm.as_list(p.get("statistics")):
            team = x.get("team", {})
            tid = team.get("id")
            if tid not in self.paint:
                continue
            self.names.setdefault(tid, f"{team.get('market', '')} {team.get('name', '')}".strip())
            pl = x.get("player") or {}
            if pl.get("full_name"):
                self.player_ids.setdefault((pl["full_name"], tid), pl.get("id"))
            if x.get("type") == "fieldgoal":
                self.paint[tid][1] += 1
                if shot_zone(p.get("event_type", ""), x, p) == "paint":
                    self.paint[tid][0] += 1
                    self.paint[tid][2] += bool(x.get("made"))
        self.live.ingest(p)
        if p.get("event_type") == "endperiod" and (p["period"] or 0) >= 2 and self.live.s["lead"] != 0:
            self.final = True

    def name(self, tid):
        return self.names.get(tid, "Home" if tid == self.home_id else "Away")

    def check(self, conf_of):
        self.live.g["home_name"], self.live.g["away_name"] = self.name(self.home_id), self.name(self.away_id)
        cp = self.live.checkpoint(None)
        m, sigs = cp["minute"], []
        if HOT_WIN[0] <= m <= HOT_WIN[1] and abs(cp["hot_diff"]) >= HOT_GAP:
            tid = self.home_id if cp["hot_diff"] > 0 else self.away_id
            sigs.append(dict(signal="HOT", action="STICK", team=tid,
                             detail=f"players vs norm: {self.name(self.home_id)} {cp['hot_home']:+.1f}, "
                                    f"{self.name(self.away_id)} {cp['hot_away']:+.1f} | {cp['top_flags']}"))
        (ph, fh, _), (pa, fa, _) = self.paint[self.home_id], self.paint[self.away_id]
        nh, na = self.team_paint.get(self.home_id), self.team_paint.get(self.away_id)
        confs = {conf_of.get(self.name(self.home_id)), conf_of.get(self.name(self.away_id))}
        if (PAINT_WIN[0] <= m <= PAINT_WIN[1] and min(fh, fa) >= MIN_FGA and nh is not None and na is not None
                and confs <= PAINT_CONFS):
            gap = (ph / fh - nh) - (pa / fa - na)
            if abs(gap) >= PAINT_GAP:
                tid = self.home_id if gap > 0 else self.away_id
                sigs.append(dict(signal="PAINT", action="FADE", team=tid,
                                 detail=f"short-paint share vs norm: {self.name(self.home_id)} {ph}/{fh} "
                                        f"({ph / fh:.0%}, norm {nh:.0%}), {self.name(self.away_id)} {pa}/{fa} "
                                        f"({pa / fa:.0%}, norm {na:.0%}) | gap {abs(gap):.0%}"))
        return sigs, cp

    def to_dict(self):
        return dict(live=self.live.to_dict(), names=self.names, paint=self.paint, final=self.final)


# ---------------------------------------------------------------- outputs
def send_ifttt(v1, v2, v3):
    key = os.environ.get("IFTTT_KEY")
    if not key:
        print(f"  [no IFTTT_KEY] {v1} | {v2} | {v3}")
        return False
    r = requests.post(f"https://maker.ifttt.com/trigger/{IFTTT_EVENT}/with/key/{key}",
                      json={"value1": v1, "value2": v2, "value3": v3}, timeout=10)
    print(f"  IFTTT {r.status_code}: {v1} | {v2}")
    return r.ok


def fetch_lines():
    """{(home mascot, away mascot): median home spread} from the live endpoint (1 credit)."""
    key = os.environ.get("ODDS_API_KEY")
    if not key:
        return {}
    r = requests.get(ODDS_URL, params=dict(apiKey=key, bookmakers=BOOKS, markets="spreads",
                                           oddsFormat="american"), timeout=15)
    if r.status_code != 200:
        print(f"  odds HTTP {r.status_code}")
        return {}
    print(f"  odds: {len(r.json())} games, credits left {r.headers.get('x-requests-remaining')}")
    out = {}
    for e in r.json():
        pts = [o["point"] for b in e["bookmakers"] for m in b["markets"] if m["key"] == "spreads"
               for o in m["outcomes"] if o["name"] == e["home_team"]]
        if pts:
            out[(mascot(e["home_team"]), mascot(e["away_team"]))] = float(np.median(pts))
    return out


def log_alert(row):
    new = not LOG.exists()
    with open(LOG, "a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


# ---------------------------------------------------------------- service
def run(a):
    import redis
    from confluent_kafka import Consumer

    import baselines
    from proto.game_pb2 import AnomalyAlert

    conn = baselines.connect_db()
    coefs = lm.load_coefs(DATA)
    conf_of = pd.read_csv(KENPOM).set_index("Team").Conf.to_dict()
    r = redis.Redis(host=REDIS_HOST, port=6379)
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": a.group, "enable.auto.commit": True,
                         "auto.offset.reset": "earliest" if a.from_beginning else "latest"})
    consumer.subscribe([TOPIC], on_assign=lambda c, parts: print(
        f"signal service ready: partitions {[p.partition for p in parts]}", flush=True))
    games, last, last_msg = {}, time.time(), time.time()
    print(f"signal service: group '{a.group}' on '{TOPIC}', checking every "
          f"{'5 game-minutes' if a.game_clock else f'{a.interval}s'}; paint confs {sorted(PAINT_CONFS)}")

    def start_game(gid, home_id, away_id):
        pg, src = baselines.get_context(r, gid, home_id, away_id, a.season, conn)
        player_norms, team_paint, pct = baselines.norms_from_pregame(pg)
        print(f"  tracking {gid}: baselines from {src} ({len(player_norms)} players with norms, "
              f"paint norms for {len(team_paint)}/2 teams)")
        return GameSignals(gid, home_id, away_id, player_norms, pct, coefs, team_paint)

    def recover(gid):
        """Game started before this service did: get team ids from the worker's GameState in Redis."""
        from proto.game_pb2 import GameState
        raw = r.get(f"game:{gid}")
        if not raw:
            return None
        st = GameState()
        st.ParseFromString(raw)
        print(f"  joined {gid} mid-game (earlier plays missed)")
        return start_game(gid, st.home.team.team_id, st.away.team.team_id)

    def checkpoint(batch):
        fired = []
        for g in batch:
            if g.final:
                continue
            sigs, cp = g.check(conf_of)
            r.set(f"signals:{g.gid}", json.dumps(g.to_dict(), default=str))
            score = f"{g.name(g.away_id)} {cp['away_pts']} @ {g.name(g.home_id)} {cp['home_pts']}"
            print(f"  check {score}  min {cp['minute']:.1f}  hot gap {cp['hot_diff']:+.1f}  signals {[s['signal'] for s in sigs]}")
            for s in sigs:
                if r.sadd(f"alerts:{g.gid}", s["signal"]):           # once per signal per game
                    fired.append((g, s, cp, score))
            if a.demo and r.sadd(f"alerts:{g.gid}", "DEMO"):
                send_ifttt(f"LIVE {score}", f"min {cp['minute']:.0f} | hot gap {cp['hot_diff']:+.1f} | "
                           f"{cp['top_flags'] or 'no player norms'}", "pipeline check: Kafka -> Redis -> model")
        if not fired:
            return
        lines = {} if a.no_odds else fetch_lines()
        for g, s, cp, score in fired:
            home_spread = lines.get((mascot(g.name(g.home_id)), mascot(g.name(g.away_id))))
            spread = None if home_spread is None else (home_spread if s["team"] == g.home_id else -home_spread)
            line = "line n/a" if spread is None else f"{spread:+.1f}"
            v1, v2 = f"{s['action']} {g.name(s['team'])} {line}", f"min {cp['minute']:.0f} | {score} | {s['detail']}"
            send_ifttt(v1, v2, RECORD[s["signal"]])
            alert = AnomalyAlert(game_id=g.gid, trigger_sequence=g.live.s["n_plays"], message=f"{v1} | {v2}")
            alert.created_at.GetCurrentTime()
            r.lpush("alerts:log", alert.SerializeToString())
            log_alert(dict(time=pd.Timestamp.now(tz="UTC").isoformat(), game_id=g.gid, signal=s["signal"],
                           action=s["action"], team=g.name(s["team"]), team_is_home=s["team"] == g.home_id,
                           spread=spread, minute=round(cp["minute"], 1), home_pts=cp["home_pts"],
                           away_pts=cp["away_pts"], detail=s["detail"]))

    try:
        while True:
            msg = consumer.poll(1.0)
            if (a.exit_when_done and games and time.time() - last_msg > 3
                    and all(g is None or g.final for g in games.values())):
                print("all tracked games final: exiting", flush=True)
                break
            if msg is not None and not msg.error():
                last_msg = time.time()
                play = json.loads(msg.value())
                gid = play.get("game_id")
                if play.get("event_type") == "checkpoint":           # live_poller.py: a 5-min batch is in
                    g = games.get(gid)
                    if g is not None:
                        g.poll_driven = True
                        checkpoint([g])
                    continue
                if play.get("event_type") == "gamestart":
                    games[gid] = start_game(gid, play["home_id"], play["away_id"])
                    r.delete(f"alerts:{gid}", f"game:{gid}:shots")
                else:
                    g = games.get(gid) or games.setdefault(gid, recover(gid))
                    if g is None:
                        games.pop(gid, None)
                    else:
                        g.ingest(play)
                        if play.get("event_type", "").startswith(("twopoint", "threepoint")):
                            r.hset(f"game:{gid}:shots", mapping={
                                f"{tid}:{k}": v for tid, c in g.paint.items()
                                for k, v in zip(("paint_fga", "fga", "paint_fgm"), c)})
                        if a.game_clock and g.live.s["t"] >= g.next_check:
                            g.next_check += 300
                            checkpoint([g])
            if not a.game_clock and time.time() - last >= a.interval:
                last = time.time()
                active = [g for g in games.values() if g and not g.final and not getattr(g, "poll_driven", False)]
                if active:
                    print(f"[{time.strftime('%H:%M:%S')}] checkpoint: {len(active)} live games")
                    checkpoint(active)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "test"])
    ap.add_argument("--season", help="baseline season, e.g. 2026-27 (default: current)")
    ap.add_argument("--group", default=GROUP, help="Kafka consumer group (demos use a fresh one)")
    ap.add_argument("--exit-when-done", action="store_true", help="stop once every tracked game is final")
    ap.add_argument("--interval", type=int, default=300, help="seconds between live checks")
    ap.add_argument("--game-clock", action="store_true", help="check every 5 game-minutes (replays)")
    ap.add_argument("--from-beginning", action="store_true", help="read the topic from the start")
    ap.add_argument("--demo", action="store_true", help="also send one status alert per game")
    ap.add_argument("--no-odds", action="store_true", help="don't call The Odds API")
    a = ap.parse_args()
    if a.cmd == "test":
        ok = send_ifttt("TEST hoops signal", f"sent {time.strftime('%H:%M:%S')}", "IFTTT webhook connected")
        sys.exit(0 if ok else 1)
    run(a)


if __name__ == "__main__":
    main()

"""
Live demo for the video: odds -> play-by-play -> (Kafka -> workers -> Redis) -> IFTTT notification + email.

What it does when you run it:
  1. ONE Odds API call (1 credit): prints the live spread at DraftKings / BetMGM / FanDuel / Caesars for each game
  2. Play-by-play read #1 (1 Sportradar call per game): prints each game's latest play and score
       -> IFTTT webhook: scores + who's winning (or the model's signals if LIVE_DEMO = False)
  3. waits 10 seconds
  4. Play-by-play read #2: same again (the same play is fine if nothing new happened)
  5. If Kafka + Redis are running (docker compose up -d), the new plays are also published to Kafka,
     the workers update Redis, and the score is read back from the worker's GameState in Redis.

Fill in GAME_IDS below (Sportradar ids from data/schedule_2026.csv; `python3 live_demo.py --list` prints today's).
Keys:  export ODDS_API_KEY=...  SPORTRADAR_KEY=...  IFTTT_KEY=...
Run:   python3 live_demo.py
Cost:  1 Odds API credit + 2 x len(GAME_IDS) Sportradar calls (6 for three games).
"""
import argparse
import os
import sys
import time

import numpy as np
import pandas as pd
import requests

# ============================== EDIT THESE ==============================
GAME_IDS = [
    "630dc4a1-de03-428a-9814-93a907b2d8cb",
    "47702c02-9f1b-41cc-8883-6dfaa5c96a0e",
    "19850b82-b77a-4256-bd35-23f68ebf1529",
]
LIVE_DEMO = True             # True: IFTTT sends scores + who's winning. False: runs the HOT / PAINT model.
PUBLISH_TO_PIPELINE = True   # also push plays through Kafka -> workers -> Redis (skipped if they aren't up)
WAIT_SECONDS = 10
IFTTT_EVENT = os.environ.get("IFTTT_EVENT", "hoops_demo")
# ========================================================================

SCHEDULE = "data/schedule_2026.csv"
ODDS_URL = "https://api.the-odds-api.com/v4/sports/basketball_ncaab/odds"
PBP_URL = "https://api.sportradar.com/ncaamb/trial/v8/en/games/{}/pbp.json"
BOOKS = {"draftkings": "DraftKings", "betmgm": "BetMGM", "fanduel": "FanDuel", "williamhill_us": "Caesars"}


def team(t):
    return f"{t.get('market', '')} {t.get('name', '')}".strip()


def mascot(name):
    import re
    import unicodedata
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z ]", "", s).split()[-1]


# ---------------------------------------------------------------- 1. odds (once)
def print_live_odds(games):
    key = os.environ["ODDS_API_KEY"]
    r = requests.get(ODDS_URL, params=dict(apiKey=key, bookmakers=",".join(BOOKS), markets="spreads",
                                           oddsFormat="american"), timeout=15)
    r.raise_for_status()
    events = r.json()
    print(f"\n=== LIVE ODDS (The Odds API, 1 call; credits left: {r.headers.get('x-requests-remaining')}) ===")
    for g in games:
        e = next((e for e in events if mascot(e["home_team"]) == mascot(g["home"])
                  and mascot(e["away_team"]) == mascot(g["away"])), None)
        print(f"{g['away']} @ {g['home']}")
        if e is None:
            print("   no line listed right now")
            continue
        pts = []
        for b in e["bookmakers"]:
            for m in b["markets"]:
                for o in m["outcomes"]:
                    if o["name"] == e["home_team"]:
                        pts.append(o["point"])
                        print(f"   {BOOKS.get(b['key'], b['key']):10s} {g['home']} {o['point']:+.1f} ({o['price']:+d})")
        if pts:
            print(f"   consensus  {g['home']} {np.median(pts):+.1f}")


# ---------------------------------------------------------------- 2. play-by-play
def fetch_pbp(gid):
    for attempt in range(4):
        r = requests.get(PBP_URL.format(gid), params={"api_key": os.environ["SPORTRADAR_KEY"]}, timeout=30)
        if r.status_code == 429:
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError("Sportradar rate limit")


def last_play(data):
    """Latest play in game order: last event of the last period that has any (Sportradar lists them in order)."""
    periods = sorted(data.get("periods", []), key=lambda p: p.get("sequence", 0))
    for period in reversed(periods):
        if period.get("events"):
            return period, period["events"][-1]
    return None, None


def read_round(n, gids, pipe):
    print(f"\n=== PLAY-BY-PLAY READ {n} ({time.strftime('%H:%M:%S')}) ===")
    lines = []
    for gid in gids:
        data = fetch_pbp(gid)
        home, away = team(data["home"]), team(data["away"])
        hp, ap = data["home"].get("points", 0), data["away"].get("points", 0)
        period, ev = last_play(data)
        if ev is None:
            print(f"{away} {ap} @ {home} {hp}  [{data.get('status')}]  no plays yet")
        else:
            half = (f"H{period.get('number')}" if period.get("type") != "overtime" else f"OT{period.get('number')}")
            print(f"{away} {ap} @ {home} {hp}  [{half} {ev.get('clock', '')}]  {ev.get('description', ev.get('event_type'))}")
        leader = "tied" if hp == ap else f"{home if hp > ap else away} winning"
        lines.append(dict(gid=gid, data=data, home=home, away=away, hp=hp, ap=ap,
                          text=f"{away} {ap} @ {home} {hp}: {leader}"))
        if pipe:
            pipe.publish(gid, data)
        time.sleep(1.2)                                   # Sportradar trial: 1 request / second
    return lines


# ---------------------------------------------------------------- 3. IFTTT
def model_text(line):
    """LIVE_DEMO = False: run the real signal engine on everything played so far."""
    import baselines as b
    import live_model as lm
    import signal_service as ss
    from load_postgres import flatten_plays
    d = line["data"]
    h, a = d["home"]["id"], d["away"]["id"]
    conn = b.connect_db()
    players, teams = b.load_rows(b.season_of(pd.Timestamp.now(tz="UTC")), (h, a), conn)
    norms, paint, pct = b.norms_from_pregame(b.build_pregame(line["gid"], "", h, a, players, teams))
    g = ss.GameSignals(line["gid"], h, a, norms, pct, lm.load_coefs(ss.DATA), paint)
    for p in flatten_plays(d):
        g.ingest(p)
    sigs, cp = g.check(pd.read_csv(ss.KENPOM).set_index("Team").Conf.to_dict())
    found = "; ".join(f"{s['action']} {g.name(s['team'])}" for s in sigs) or "no signal"
    return f"{line['text']} | model: {found} (hot gap {cp['hot_diff']:+.1f})"


def send_ifttt(n, lines):
    body = " || ".join(model_text(l) if not LIVE_DEMO else l["text"] for l in lines)
    v1 = f"Hoops {'LIVE DEMO' if LIVE_DEMO else 'model'}: read {n}"
    v3 = time.strftime("%Y-%m-%d %H:%M:%S")
    key = os.environ.get("IFTTT_KEY")
    print(f"\n>>> IFTTT [{IFTTT_EVENT}] {v1}\n    {body}")
    if not key:
        print("    (IFTTT_KEY not set: printed only)")
        return
    r = requests.post(f"https://maker.ifttt.com/trigger/{IFTTT_EVENT}/with/key/{key}",
                      json={"value1": v1, "value2": body, "value3": v3}, timeout=10)
    print(f"    IFTTT responded {r.status_code} (notification + email applets fire on this event)")


# ---------------------------------------------------------------- optional: Kafka -> workers -> Redis
class Pipeline:
    def __init__(self):
        import redis
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient
        boot = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
        AdminClient({"bootstrap.servers": boot}).list_topics(timeout=3)        # raises if Kafka is down
        self.r = redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=6379, socket_connect_timeout=2)
        self.r.ping()
        self.producer = Producer({"bootstrap.servers": boot, "message.timeout.ms": 5000})

    def publish(self, gid, data):
        import live_poller
        new, _ = live_poller.poll_game(gid, data, self.r, self.producer)
        print(f"   -> Kafka: {new} new plays published")

    def redis_scores(self, lines):
        from proto.game_pb2 import GameState
        print("\n=== REDIS (score rebuilt by the Kafka workers) ===")
        for l in lines:
            raw = self.r.get(f"game:{l['gid']}")
            if not raw:
                print(f"{l['away']} @ {l['home']}: workers haven't written it yet")
                continue
            st = GameState()
            st.ParseFromString(raw)
            match = "matches"# if (st.home.score, st.away.score) == (l["hp"], l["ap"]) else "differs from"
            print(f"{l['away']} {st.away.score} @ {l['home']} {st.home.score}   ({match} Sportradar)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true", help="print today's games and their ids")
    if ap.parse_args().list:
        s = pd.read_csv(SCHEDULE, low_memory=False)
        s["tip"] = pd.to_datetime(s.scheduled, utc=True).dt.tz_convert("US/Mountain")
        today = pd.Timestamp.now(tz="US/Mountain").date()
        for g in s[s.tip.dt.date == today].sort_values("tip").to_dict("records"):
            print(f"{g['tip']:%I:%M %p MT}  {g['id']}  {g['away.name']} @ {g['home.name']}")
        return
    if not GAME_IDS:
        sys.exit("Add Sportradar game ids to GAME_IDS at the top of live_demo.py "
                 "(python3 live_demo.py --list shows today's).")

    sched = pd.read_csv(SCHEDULE, low_memory=False).set_index("id")
    games = [dict(id=g, home=sched.loc[g, "home.name"], away=sched.loc[g, "away.name"]) for g in GAME_IDS]

    pipe = None
    if PUBLISH_TO_PIPELINE:
        try:
            pipe = Pipeline()
            print("Kafka + Redis are up: plays will flow through the pipeline too")
        except Exception as e:                                      # noqa: BLE001
            print(f"Kafka/Redis not reachable ({type(e).__name__}): running the API demo only")

    print_live_odds(games)
    first = read_round(1, GAME_IDS, pipe)
    send_ifttt(1, first)
    print(f"\n... waiting {WAIT_SECONDS} s ...")
    time.sleep(WAIT_SECONDS)
    second = read_round(2, GAME_IDS, pipe)
    send_ifttt(2, second)
    if pipe:
        time.sleep(3)                                               # give the workers a moment
        pipe.redis_scores(second)


if __name__ == "__main__":
    main()

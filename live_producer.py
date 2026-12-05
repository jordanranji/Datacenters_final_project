"""
Live Kafka producer: polls Sportradar for games IN PROGRESS and streams each NEW play to the "pbp"
topic, in exactly the same message format as producer.py. worker.py and signal_service.py run unchanged.

How it works
  every --schedule-every s : read today's schedule (US/Eastern date), pick games that are live
                             (inprogress / halftime), full coverage, and match --teams / --conf / --games
  every --poll s           : fetch each watched game's pbp.json, flatten it with load_postgres.flatten_plays
                             (same as replays), send only plays whose Sportradar event id wasn't sent yet
  first time a game is seen: send a "gamestart" message (team ids) so the worker seeds Redis
  game complete / closed   : send the last plays, then stop polling it

Sent event ids are saved to data/live_sent.json, so a restart doesn't resend plays (the worker only
adds stats, so a resent play would be double counted).

Cost: 1 Sportradar call per watched game per poll, plus 1 per schedule refresh. The trial key is
limited to ~1 call/second and a monthly quota, so keep --max-games small.

Usage (Kafka up via docker compose; export SPORTRADAR_KEY=...)
  python3 live_producer.py --conf WCC MVC          # live games involving a WCC or MVC team
  python3 live_producer.py --teams GONZ SMC        # by Sportradar alias
  python3 live_producer.py --games <game_id> ...   # specific games
  python3 live_producer.py --list                  # print today's schedule + status and exit
Then in other terminals:
  docker compose up -d --build                     # Kafka, Redis, Postgres, 3 workers
  python3 signal_service.py run                    # live: checks every 5 min of wall-clock time
"""
import argparse
import json
import os
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from confluent_kafka import Producer

from load_postgres import flatten_plays
from producer import BOOTSTRAP, TOPIC, delivery_report, ensure_topic, to_native

BASE = "https://api.sportradar.com/ncaamb/trial/v8/en"
LIVE = {"inprogress", "halftime"}
DONE = {"complete", "closed"}
DATA = Path(__file__).resolve().parent / "data"
SENT_FILE = DATA / "live_sent.json"


def get(path, key, retries=5):
    for attempt in range(retries):
        r = requests.get(f"{BASE}/{path}", params={"api_key": key}, timeout=20)
        if r.status_code == 429:              # rate limited: back off
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
        time.sleep(1.1)                       # trial key: 1 request / second
        return r.json()
    raise RuntimeError(f"still rate limited: {path}")


def todays_games(key):
    day = datetime.now(ZoneInfo("US/Eastern"))
    return get(f"games/{day:%Y/%m/%d}/schedule.json", key).get("games", [])


def conf_teams(confs):
    """Full team names ('Gonzaga Bulldogs') in the given KenPom conferences."""
    k = pd.read_csv(DATA / "kenpom_2026.csv")
    return set(k[k.Conf.isin(confs)].Team)


def wanted(g, a, teams_in_conf):
    if g.get("coverage") != "full":           # no play-by-play without full coverage
        return False
    if a.games:
        return g["id"] in a.games
    h, w = g["home"], g["away"]
    if a.teams and not ({h.get("alias"), w.get("alias")} & set(a.teams)):
        return False
    if teams_in_conf is not None and not ({h.get("name"), w.get("name")} & teams_in_conf):
        return False
    return True


def load_sent():
    try:
        return {g: set(ids) for g, ids in json.loads(SENT_FILE.read_text()).items()}
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_sent(sent):
    SENT_FILE.write_text(json.dumps({g: sorted(ids) for g, ids in sent.items()}))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--games", nargs="*", help="only these Sportradar game ids")
    ap.add_argument("--teams", nargs="*", help="only games with one of these aliases, e.g. GONZ SMC")
    ap.add_argument("--conf", nargs="*", help="only games with a team in these KenPom conferences, e.g. WCC MVC")
    ap.add_argument("--poll", type=float, default=30, help="seconds between polls of each game")
    ap.add_argument("--schedule-every", type=float, default=300, help="seconds between schedule refreshes")
    ap.add_argument("--max-games", type=int, default=5, help="cap on games polled at once (API quota)")
    ap.add_argument("--list", action="store_true", help="print today's games and exit")
    a = ap.parse_args()

    key = os.environ["SPORTRADAR_KEY"]
    if a.list:
        for g in todays_games(key):
            print(f"{g['id']}  {g['status']:<10} {g.get('coverage', ''):<8} "
                  f"{g['away'].get('alias')} @ {g['home'].get('alias')}  {g['scheduled']}")
        return

    teams_in_conf = conf_teams(a.conf) if a.conf else None
    ensure_topic()
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    sent = load_sent()                         # game_id -> event ids already sent
    watch, finished, last_sched = {}, set(), 0.0

    print(f"live producer -> topic '{TOPIC}', poll {a.poll}s, max {a.max_games} games")
    try:
        while True:
            if time.time() - last_sched >= a.schedule_every:
                last_sched = time.time()
                for g in todays_games(key):
                    gid = g["id"]
                    if (g["status"] in LIVE and gid not in finished and gid not in watch
                            and len(watch) < a.max_games and wanted(g, a, teams_in_conf)):
                        watch[gid] = g
                        print(f"watching {g['away'].get('alias')} @ {g['home'].get('alias')} ({gid})")
                if not watch:
                    print(f"[{time.strftime('%H:%M:%S')}] no matching live games")

            for gid in list(watch):
                data = get(f"games/{gid}/pbp.json", key)
                if not data.get("periods"):
                    continue
                if gid not in sent:            # first sight: seed the game in Redis via the worker
                    start = {"event_type": "gamestart", "game_id": gid,
                             "home_id": data["home"]["id"], "away_id": data["away"]["id"]}
                    producer.produce(TOPIC, key=gid, value=json.dumps(start), callback=delivery_report)
                    sent[gid] = set()

                new = [p for p in flatten_plays(data) if p.get("id") and p["id"] not in sent[gid]]
                for play in new:
                    producer.produce(TOPIC, key=gid, value=json.dumps(play, default=to_native),
                                     callback=delivery_report)
                    sent[gid].add(play["id"])
                producer.poll(0)
                if new:
                    print(f"[{time.strftime('%H:%M:%S')}] {gid}: +{len(new)} plays "
                          f"({data['away'].get('points')}-{data['home'].get('points')}, {data['status']})")
                if data["status"] in DONE:
                    print(f"final {gid}")
                    finished.add(gid)
                    del watch[gid]

            producer.flush()
            save_sent(sent)
            time.sleep(a.poll)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        save_sent(sent)


if __name__ == "__main__":
    main()

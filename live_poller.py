"""
Live producer: polls Sportradar play-by-play every 5 minutes and publishes only NEW plays to Kafka.

One Sportradar call returns the whole game so far, so one call per 5-minute odds window is enough
(about 30 calls per game). Per poll, per game:
  1. GET games/<id>/pbp.json                       (calls spaced >= 1.2 s apart: trial limit is 1/sec)
  2. new plays = events whose id isn't in Redis set pbp:<id>:seen (SADD is atomic, survives restarts);
     each is also indexed in sorted set pbp:<id>:events by wall-clock time (ZRANGEBYSCORE = "plays in window")
  3. publish them to Kafka topic "pbp" in order, keyed by game id (same message format as producer.py)
  4. publish {"event_type": "checkpoint"}  -> signal_service.py checks the signals right then,
     so every check happens after the whole 5-minute batch is in
  5. events Sportradar has since deleted (statistician corrections) are logged to pbp:<id>:deleted
A game stops being polled once Sportradar marks it closed (one final poll picks up corrections).

Usage (SPORTRADAR_KEY set; docker compose up; signal_service.py run in another terminal):
  python3 live_poller.py --games <game_id> <game_id> ...
  python3 live_poller.py --date 2026-12-05 [--confs WCC MVC B10]     every game that day (US/Eastern)
  python3 live_poller.py --games <id> --once                          one poll, then exit (demo)
"""
import argparse
import json
import os
import time
from pathlib import Path

import pandas as pd
import requests

from load_postgres import flatten_plays

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
TOPIC = "pbp"
URL = "https://api.sportradar.com/ncaamb/trial/v8/en/games/{}/pbp.json"
DONE = {"closed", "complete", "cancelled", "postponed"}


def fetch(gid, key):
    for attempt in range(5):
        resp = requests.get(URL.format(gid), params={"api_key": key}, timeout=30)
        if resp.status_code == 429:
            time.sleep(2 ** attempt)
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"rate limited: {gid}")


def publish(producer, gid, msg):
    producer.produce(TOPIC, key=gid, value=json.dumps(msg, default=str))


def poll_game(gid, data, r, producer):
    """Publish this poll's new plays + a checkpoint. Returns (#new plays, status)."""
    # gamestart exactly once per game, even if the poller restarts (a second one would reset the worker's state)
    if r.set(f"pbp:{gid}:started", 1, nx=True, ex=12 * 3600):
        publish(producer, gid, {"event_type": "gamestart", "game_id": gid,
                                "home_id": data["home"]["id"], "away_id": data["away"]["id"]})
    new = 0
    for play in flatten_plays(data):
        pid = play.get("id")
        if not pid or not r.sadd(f"pbp:{gid}:seen", pid):
            continue
        ts = pd.Timestamp(play.get("wall_clock") or play.get("created") or pd.Timestamp.now(tz="UTC"))
        r.zadd(f"pbp:{gid}:events", {pid: ts.timestamp()})
        publish(producer, gid, play)
        new += 1
    deleted = [e.get("id", e) if isinstance(e, dict) else e for e in data.get("deleted_events", []) or []]
    gone = [d for d in deleted if r.sismember(f"pbp:{gid}:seen", d) and r.sadd(f"pbp:{gid}:deleted", d)]
    if gone:
        print(f"  {gid}: {len(gone)} published plays were later deleted by Sportradar (logged in pbp:{gid}:deleted)")
    publish(producer, gid, {"event_type": "checkpoint", "game_id": gid, "status": data.get("status")})
    producer.flush()
    for k in (f"pbp:{gid}:seen", f"pbp:{gid}:events", f"pbp:{gid}:deleted"):
        r.expire(k, 12 * 3600)
    return new, data.get("status")


def games_for(a):
    if a.games:
        return {g: None for g in a.games}
    s = pd.read_csv(DATA / a.schedule, low_memory=False)
    tip = pd.to_datetime(s.scheduled, utc=True)
    s = s[tip.dt.tz_convert("US/Eastern").dt.date.astype(str) == a.date].assign(tip=tip)
    if a.confs:
        conf = pd.read_csv(DATA / "kenpom_2026.csv").set_index("Team").Conf
        s = s[s["home.name"].map(conf).isin(a.confs) | s["away.name"].map(conf).isin(a.confs)]
    print(f"{len(s)} games on {a.date}" + (f" in {a.confs}" if a.confs else ""))
    return dict(zip(s.id, s.tip))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--games", nargs="+", help="Sportradar game ids")
    ap.add_argument("--date", help="YYYY-MM-DD (US/Eastern): every game that day from the schedule")
    ap.add_argument("--schedule", default="schedule_2026.csv")
    ap.add_argument("--confs", nargs="+", help="with --date: only games involving these KenPom conferences")
    ap.add_argument("--interval", type=int, default=300, help="seconds between polls (match the odds cadence)")
    ap.add_argument("--once", action="store_true", help="poll each game once and exit")
    a = ap.parse_args()
    if not a.games and not a.date:
        ap.error("pass --games or --date")

    import redis
    from confluent_kafka import Producer
    key = os.environ["SPORTRADAR_KEY"]
    r = redis.Redis(host=REDIS_HOST, port=6379)
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    games, calls = games_for(a), 0
    team = lambda t: f"{t.get('market', '')} {t.get('name', '')}".strip()

    while games:
        cycle = time.time()
        for gid, tip in list(games.items()):
            if tip is not None and pd.Timestamp.now(tz="UTC") < tip - pd.Timedelta("5min"):
                continue                                         # not started yet
            data = fetch(gid, key)
            calls += 1
            new, status = poll_game(gid, data, r, producer)
            score = f"{data['away'].get('points', 0)}-{data['home'].get('points', 0)}"
            print(f"[{time.strftime('%H:%M:%S')}] {team(data['away'])} @ {team(data['home'])} {score}  "
                  f"{status}  +{new} plays  (Sportradar calls so far: {calls})")
            if status in DONE:
                games.pop(gid)
            time.sleep(1.2)
        if a.once:
            break
        time.sleep(max(0, a.interval - (time.time() - cycle)))
    print(f"done: {calls} Sportradar calls")


if __name__ == "__main__":
    main()

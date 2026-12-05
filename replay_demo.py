"""
Concurrent replay demo of the full system with the real model.

Three 2023-24 games are replayed at the same time, as if they tipped off together:
  Postgres (historical plays) -> producer -> Kafka "pbp", one partition per game
      -> 3 workers (consumer group pbp-workers, one per partition) -> GameState in Redis -> final box in Postgres
      -> signal_service.py (its own consumer group) -> PreGame baselines from Redis/Postgres -> HOT / PAINT
         model every 5 game-minutes -> IFTTT notification + email
Prints: START of each game (with its Kafka partition), every IFTTT ping, FINISH of each game (read back from Redis).

Needs: docker compose up -d (Kafka, Redis, Postgres, 3 workers). IFTTT_KEY set to get real notifications
(IFTTT_EVENT defaults to hoops_demo, the same applets as live_demo.py). No Odds API or Sportradar calls.
Run:   python3 replay_demo.py

Failover test (CRASH_AT): partway through, the worker that owns CRASH_PARTITION crashes on purpose right after
writing a play to Redis but before committing it to Kafka. Kafka notices in ~6 s and hands the partition to a
surviving worker (HANDOVER line), which restarts from the last committed offset; the redelivered play is skipped
via game:<id>:applied. The SUMMARY's "all match" check proves no point was lost or counted twice.
Rebuild the workers after editing worker.py:  docker compose up -d --build
"""
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

# ============================== EDIT THESE ==============================
GAME_IDS = [                                    # 2023-24 games with files in data/pbp_json_2023/
    "882e8299-90cb-4f46-8919-9f1878449f7d",     # Belmont @ Northern Iowa  (HOT + PAINT fire)
    "29b62979-c6fa-4dc2-b11f-8cb62464caa6",     # Northern Iowa @ Evansville (HOT + PAINT fire)
    "87bd64dc-00dc-4944-ab08-028d148a2739",     # Drake @ Valparaiso (HOT fires)
]
SEASON = "2023-24"           # season the baselines come from
PLAY_DELAY = 0.02            # seconds between published plays (all three games interleaved): ~20-30 s total
CRASH_AT = 0.4               # debug: kill the worker on CRASH_PARTITION after 40% of plays are out (None = off)
CRASH_PARTITION = 0          # 0 = first game's worker
# ========================================================================

ROOT = Path(__file__).resolve().parent
PBP_JSON = ROOT / "data" / "pbp_json_2023"
TOPIC = "pbp"
T0 = time.time()


def say(msg):
    print(f"[{time.time() - T0:6.1f}s] {msg}", flush=True)


# ---------------------------------------------------------------- 1. Postgres: games + season baselines
def setup_postgres():
    from db import connect, init_schema
    from load_postgres import load_game
    conn = connect()
    init_schema(conn)
    with conn, conn.cursor() as cur:
        for gid in GAME_IDS:
            _, n = load_game(cur, PBP_JSON / f"pbp_{gid}.json")
        cur.execute("SELECT count(*) FROM team_baselines WHERE season = %s", (SEASON,))
        have_baselines = cur.fetchone()[0] > 0
    say(f"Postgres: {len(GAME_IDS)} games stored in games/plays")
    if not have_baselines:
        say(f"Postgres: building {SEASON} season baselines (one time, ~15 s)...")
        subprocess.run([sys.executable, "baselines.py", "build", "--season", SEASON,
                        "--folder", "data/pbp_csv_2023"], check=True, cwd=ROOT)
    return conn


def game_plays(conn):
    """{game_id: (home, away, home_id, away_id, [plays])} straight from the historical store."""
    out = {}
    with conn.cursor() as cur:
        for gid in GAME_IDS:
            cur.execute("SELECT home_id, away_id, home_name, away_name FROM games WHERE game_id = %s", (gid,))
            hid, aid, home, away = cur.fetchone()
            cur.execute("SELECT payload FROM plays WHERE game_id = %s ORDER BY play_idx", (gid,))
            out[gid] = (home, away, hid, aid, [p for (p,) in cur])
    return out


# ---------------------------------------------------------------- 2. signal service (its own consumer group)
def start_signal_service():
    env = dict(os.environ, IFTTT_EVENT=os.environ.get("IFTTT_EVENT", "hoops_demo"))
    cmd = [sys.executable, "-u", "signal_service.py", "run", "--game-clock", "--season", SEASON,
           "--group", f"signal-demo-{int(time.time())}", "--no-odds", "--exit-when-done"]
    proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    ready = threading.Event()

    def pump():
        for line in proc.stdout:
            line = line.rstrip()
            if "ready" in line:
                ready.set()
                say(f"signal service connected to Kafka ({line.split(': ', 1)[-1]})")
            elif "IFTTT" in line:
                say(f"IFTTT PING   {line.strip()}")
            elif "tracking" in line:
                say(f"signal service: {line.strip()}")
            elif "Error" in line or "Traceback" in line or line.startswith("  File"):
                say(f"signal service: {line}")
    threading.Thread(target=pump, daemon=True).start()
    if not ready.wait(45):
        proc.terminate()
        sys.exit("signal service never connected to Kafka: is `docker compose up -d` running?")
    time.sleep(1)
    return proc


# ---------------------------------------------------------------- 3. producer: three games at once
def replay(games, r):
    from confluent_kafka import Producer
    import pandas as pd
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")})
    timeline = []
    for i, (gid, (home, away, hid, aid, plays)) in enumerate(games.items()):
        t0 = pd.Timestamp(plays[0]["created"])
        for k, p in enumerate(plays):        # time since this game's tip -> all three tip off together
            timeline.append(((pd.Timestamp(p["created"]) - t0).total_seconds(), i, k, gid, p))
        part = i % 3                         # one partition per game -> each game on its own worker

        def started(err, msg, home=home, away=away):
            say(f"START   {away} @ {home}  -> Kafka partition {msg.partition()} (worker {msg.partition() + 1} of 3)")
        producer.produce(TOPIC, key=gid, partition=part, on_delivery=started,
                         value=json.dumps({"event_type": "gamestart", "game_id": gid, "home_id": hid, "away_id": aid}))
    producer.flush()
    timeline.sort(key=lambda x: (x[0], x[1], x[2]))
    crash_at = int(len(timeline) * CRASH_AT) if CRASH_AT is not None else -1
    for n, (_, i, _, gid, p) in enumerate(timeline):
        if n == crash_at:
            owner = (r.get(f"worker:partition:{CRASH_PARTITION}") or b"?").decode()
            say(f"CHAOS   telling worker {owner} (partition {CRASH_PARTITION}) to crash mid-game, "
                f"{n}/{len(timeline)} plays in")
            r.set(f"chaos:crashed:p{CRASH_PARTITION}", owner)
            r.set(f"chaos:crash:p{CRASH_PARTITION}", 1)
        producer.produce(TOPIC, key=gid, partition=i % 3, value=json.dumps(p, default=str))
        producer.poll(0)
        time.sleep(PLAY_DELAY)
    producer.flush()
    say(f"producer: all {len(timeline)} plays from {len(games)} games published")


# ---------------------------------------------------------------- 4. watch partition owners (failover)
def watch_owners(r, done):
    """Workers write worker:partition:<N> = their name (and bump :gen) whenever Kafka assigns them a partition."""
    def owner(p): return (r.get(f"worker:partition:{p}") or b"?").decode()
    def gen(p): return r.get(f"worker:partition:{p}:gen")
    last = {p: owner(p) for p in range(3)}
    crash_gen = gen(CRASH_PARTITION)
    while not done.is_set():
        for p in range(3):
            now = owner(p)
            if now != last[p]:
                say(f"HANDOVER partition {p}: worker {last[p]} -> {now} (resumes from last committed offset)")
                last[p] = now
        g = gen(CRASH_PARTITION)
        if r.exists(f"chaos:crashed:p{CRASH_PARTITION}") and g != crash_gen:
            crash_gen = g                                 # reassigned after the crash, maybe to the same name
            if owner(CRASH_PARTITION) == r.get(f"chaos:crashed:p{CRASH_PARTITION}").decode():
                say(f"REASSIGN partition {CRASH_PARTITION}: Docker restarted the crashed container and Kafka "
                    f"gave it the partition back as a new group member")
        time.sleep(0.3)


# ---------------------------------------------------------------- 5. watch Redis for finals
def watch_finals(r, games, done):
    from proto.game_pb2 import FINAL, GameState
    left = set(games)
    while left:
        for gid in list(left):
            raw = r.get(f"game:{gid}")
            if not raw:
                continue
            st = GameState()
            st.ParseFromString(raw)
            if st.status == FINAL:
                home, away = games[gid][0], games[gid][1]
                winner = home if st.home.score > st.away.score else away
                say(f"FINISH  {away} {st.away.score} @ {home} {st.home.score}  ({winner} win; score from the "
                    f"worker's GameState in Redis)")
                left.discard(gid)
        time.sleep(0.3)
    done.set()


def main():
    import redis
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=6379)
    r.ping()
    for gid in GAME_IDS:                                  # fresh run: clear this demo's keys
        r.delete(f"game:{gid}", f"pregame:{gid}", f"alerts:{gid}", f"game:{gid}:shots",
                 f"game:{gid}:applied", f"game:{gid}:start")
    for p in range(3):
        r.delete(f"chaos:crash:p{p}", f"chaos:crashed:p{p}")   # no leftover crash flag from an earlier run
    if not os.environ.get("IFTTT_KEY"):
        print("note: IFTTT_KEY not set, so pings are printed but not sent")
    conn = setup_postgres()
    games = game_plays(conn)
    sig = start_signal_service()
    done = threading.Event()
    threading.Thread(target=watch_finals, args=(r, games, done), daemon=True).start()
    threading.Thread(target=watch_owners, args=(r, done), daemon=True).start()
    replay(games, r)
    done.wait(120)
    try:
        sig.wait(30)
    except subprocess.TimeoutExpired:
        sig.terminate()

    from proto.game_pb2 import AnomalyAlert
    alerts = []
    for raw in r.lrange("alerts:log", 0, 200):
        a = AnomalyAlert()
        a.ParseFromString(raw)
        if a.game_id in games and a.created_at.seconds >= T0 - 5:      # this run only
            alerts.append(a)
    with conn.cursor() as cur:
        cur.execute("SELECT game_id, bool_and(matches) FROM team_game_stats WHERE game_id = ANY(%s) GROUP BY game_id",
                    (GAME_IDS,))
        saved = dict(cur.fetchall())
    say(f"SUMMARY  {len(alerts)} model alerts stored as AnomalyAlert protobufs in Redis 'alerts:log' | "
        f"final box scores in Postgres for {len(saved)}/{len(GAME_IDS)} games "
        f"({'all match' if saved and all(saved.values()) else 'check'} Sportradar's official finals)")


if __name__ == "__main__":
    main()

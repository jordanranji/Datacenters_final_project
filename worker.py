"""
Kafka worker: consumes plays from the "pbp" topic and updates game state in Redis.
When a game ends, it saves the final box score to PostgreSQL.

Run several copies. They share the consumer group "pbp-workers", so Kafka splits
the topic's partitions between them; each game stays on one partition, so one
worker handles a given game's plays in order.

Usage:
    docker compose up -d --build        # 3 workers in containers (see docker-compose.yml)
    python worker.py                    # or one worker on your laptop
"""

import json
import os
import socket

import redis
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from db import connect, init_schema
from export_results import save_final
from pbp_parsing import applied_key, apply_play, game_key
from proto.game_pb2 import GameState, IN_PROGRESS, FINAL

# Defaults work on the laptop; docker-compose.yml overrides them for containers.
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
TOPIC = "pbp"
PARTITIONS = 3
GROUP = "pbp-workers"
NAME = socket.gethostname()   # container name, so logs show which worker did what


def ensure_topic():
    """Create the topic if needed, so workers can start before the producer."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if TOPIC in admin.list_topics(timeout=30).topics:
        return
    for f in admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS,
                                           replication_factor=1)]).values():
        try:
            f.result()
        except KafkaException:
            pass  # another worker created it first


def seed_game(msg, r, partition, offset):
    """Create a fresh GameState with team IDs before the game's first play.

    A gamestart also clears the game's applied-play set, so the same game can be
    replayed again. The gamestart's own Kafka position is remembered, so if it is
    redelivered after a crash it doesn't wipe a game that is already under way.
    """
    key = game_key(msg["game_id"])
    pos = f"{partition}:{offset}"
    with r.lock(f"lock:{key}", timeout=5):
        if r.get(f"{key}:start") == pos.encode():
            return False                                  # redelivered gamestart: keep the state
        state = GameState(game_id=msg["game_id"], status=IN_PROGRESS, period=1)
        state.home.team.team_id = msg["home_id"]
        state.away.team.team_id = msg["away_id"]
        pipe = r.pipeline(transaction=True)
        pipe.set(key, state.SerializeToString())
        pipe.delete(applied_key(msg["game_id"]))
        pipe.set(f"{key}:start", pos)
        pipe.execute()
    return True


def make_on_assign(r):
    def on_assign(consumer, partitions):
        print(f"[{NAME}] assigned partitions {[p.partition for p in partitions]}", flush=True)
        for p in partitions:                              # who owns what, for replay_demo's handover check
            r.set(f"worker:partition:{p.partition}", NAME)
            r.incr(f"worker:partition:{p.partition}:gen")
    return on_assign


def maybe_crash(r, partition, play):
    """Debug hook: replay_demo.py sets chaos:crash:p<N> to kill the owner of partition N.
    It dies at the worst moment: Redis already has this play, Kafka hasn't committed it."""
    if r.getdel(f"chaos:crash:p{partition}"):
        print(f"[{NAME}] CHAOS: crashing on purpose mid-game (play {play.get('id')} applied, "
              f"offset NOT committed)", flush=True)
        os._exit(1)                                       # hard crash: no consumer.close(), no cleanup


def main():
    r = redis.Redis(host=REDIS_HOST, port=6379)
    pg = connect()
    init_schema(pg)
    ensure_topic()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",   # new group starts at the beginning of the topic
        "enable.auto.commit": False,       # commit only after Redis is updated
        "session.timeout.ms": 6000,        # a dead worker is noticed in ~6 s (default 45 s)
        "heartbeat.interval.ms": 2000,
    })
    consumer.subscribe([TOPIC], on_assign=make_on_assign(r))
    print(f"[{NAME}] started, waiting for plays...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[{NAME}] Kafka error: {msg.error()}", flush=True)
                continue

            play = json.loads(msg.value())
            if play["event_type"] == "gamestart":
                fresh = seed_game(play, r, msg.partition(), msg.offset())
                print(f"[{NAME}] p{msg.partition()} {'started' if fresh else 'already had'} game "
                      f"{play['game_id']}", flush=True)
            else:
                state, applied = apply_play(play, r)
                if not applied:
                    print(f"[{NAME}] p{msg.partition()} skipped redelivered play {play.get('id')} "
                          f"(already in Redis)", flush=True)
                # save even on a redelivered final play: the crash may have hit before the save
                if play["event_type"] == "endperiod" and state.status == FINAL:
                    with pg, pg.cursor() as cur:
                        matches = save_final(cur, state)
                    print(f"[{NAME}] p{msg.partition()} FINAL {state.game_id} "
                          f"{state.home.score}-{state.away.score} "
                          f"(matches official: {matches})", flush=True)
                maybe_crash(r, msg.partition(), play)

            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()  # leave the group cleanly so partitions rebalance
        pg.close()


if __name__ == "__main__":
    main()

"""
Kafka producer: replays saved Sportradar play-by-play files as a live stream.

Each play becomes one Kafka message on the "pbp" topic, keyed by game_id.
Keying by game_id sends every play of a game to the same partition, and Kafka
only guarantees order inside a partition, so plays for a game arrive in order.

Usage:
    python producer.py --from-db                # every game stored in PostgreSQL
    python producer.py --from-db --season 2022-23
    python producer.py data/pbp_json/*.json --delay 0.05   # straight from files
"""

import argparse
import json
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from load_postgres import flatten_plays

BOOTSTRAP = "localhost:9092"
TOPIC = "pbp"
PARTITIONS = 3          # max number of workers that can share the load
DEFAULT_FILE = "data/pbp_json/pbp_de4da002-71da-4b9e-aac8-9dd1fc25ae73.json"


def ensure_topic():
    """Create the topic with several partitions (auto-created topics only get 1)."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    if TOPIC in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1)])
    for f in futures.values():
        f.result()  # raises if creation failed
    print(f"Created topic '{TOPIC}' with {PARTITIONS} partitions")


def to_native(o):
    """json.dumps can't handle numpy types that pandas sometimes leaves behind."""
    return o.item() if hasattr(o, "item") else str(o)


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")


def stream_game(producer, path, delay):
    with open(path) as f:
        data = json.load(f)
    game_id = data["id"]

    # First message seeds the game state (team IDs) so the worker, not the
    # producer, is the only thing that writes to Redis.
    start = {
        "event_type": "gamestart",
        "game_id": game_id,
        "home_id": data["home"]["id"],
        "away_id": data["away"]["id"],
    }
    producer.produce(TOPIC, key=game_id, value=json.dumps(start), callback=delivery_report)

    plays = flatten_plays(data)
    for play in plays:
        producer.produce(TOPIC, key=game_id, value=json.dumps(play, default=to_native),
                         callback=delivery_report)
        producer.poll(0)          # serve delivery callbacks
        if delay:
            time.sleep(delay)     # simulate a live game

    print(f"Sent {len(plays)} plays for game {game_id}")


def stream_from_db(producer, delay, season=None):
    """Replay historical games stored in PostgreSQL (the normal path once loaded)."""
    from db import connect  # only needed in this mode

    conn = connect()
    with conn.cursor() as cur:
        if season:
            cur.execute("SELECT game_id, home_id, away_id FROM games WHERE season = %s "
                        "ORDER BY scheduled", (season,))
        else:
            cur.execute("SELECT game_id, home_id, away_id FROM games ORDER BY scheduled")
        games = cur.fetchall()

        for game_id, home_id, away_id in games:
            start = {"event_type": "gamestart", "game_id": game_id,
                     "home_id": home_id, "away_id": away_id}
            producer.produce(TOPIC, key=game_id, value=json.dumps(start), callback=delivery_report)

            cur.execute("SELECT payload FROM plays WHERE game_id = %s ORDER BY play_idx", (game_id,))
            n = 0
            for (play,) in cur:
                producer.produce(TOPIC, key=game_id, value=json.dumps(play), callback=delivery_report)
                producer.poll(0)
                n += 1
                if delay:
                    time.sleep(delay)
            print(f"Sent {n} plays for game {game_id}")
    conn.close()
    print(f"Streamed {len(games)} games from PostgreSQL")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="*", default=[DEFAULT_FILE])
    parser.add_argument("--delay", type=float, default=0.0, help="seconds between plays")
    parser.add_argument("--from-db", action="store_true", help="read games from PostgreSQL")
    parser.add_argument("--season", help="with --from-db, only this season, e.g. 2022-23")
    args = parser.parse_args()

    ensure_topic()
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    if args.from_db:
        stream_from_db(producer, args.delay, args.season)
    else:
        for path in args.files:
            stream_game(producer, path, args.delay)
    producer.flush()  # block until every message is delivered


if __name__ == "__main__":
    main()

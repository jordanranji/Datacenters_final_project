# Datacenters_final_project
## Live pipeline

| Piece | What it does |
|---|---|
| `live_poller.py` | Calls Sportradar play-by-play once every 5 min per game (~30 calls per game). It publishes only new plays to Kafka (deduplicated in Redis set `pbp:<id>:seen`), then a `checkpoint` message, and logs deleted plays. |
| `worker.py` (×3, consumer group `pbp-workers`) | Keeps the box score as the `GameState` protobuf in Redis `game:<id>` (with locks), and saves finals to Postgres. |
| `signal_service.py` (consumer group `signal-engine`) | Reads the same plays independently. At each checkpoint it runs the HOT and PAINT signals, then sends an IFTTT alert, writes an `AnomalyAlert` protobuf to Redis `alerts:log`, and appends to `data/signal_log.csv`. |
| `baselines.py` | Season baselines. The main copy is in Postgres (`player_baselines`, `team_baselines`), rebuilt nightly. Each game gets a `PreGame` protobuf snapshot in Redis `pregame:<id>` (TTL 6 h), loaded cache-aside at gamestart. |

Libraries required:
pip3 install confluent-kafka redis psycopg2-binary "protobuf>=6.31.1,<7" pandas numpy scikit-learn requests

On night of game:
```
docker compose up -d
python3 baselines.py build --season 2026-27        # nightly
python3 baselines.py prestage --date 2026-12-05
python3 signal_service.py run                      # terminal 1
python3 live_poller.py --date 2026-12-05 --confs WCC MVC B10   # terminal 2
```
Kafka carries plays only. Season numbers travel once per game, inside the `PreGame` snapshot.
To run a demo, you can either replay a game that's saved or run it on live games:
python3 replay_demo.py # will run it on three games, which you can change by selecting their game ID from the schedule csv and replacing it at the top of the file.
python3 live_demo.py --list # will list games and game ids of todays games, select three and add them to the top of the live_demo file and then run again without --list
Note that for live games, you will need an API key from SportRadar which is free, and then you can either just put it in the file or export it and the file will find it.
For replay games, I left 
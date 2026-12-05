"""
Shared PostgreSQL connection + schema for the historical play-by-play store.

Tables
  games              one row per game (teams, official final score)
  plays              one row per play, in order; payload is the flattened play
                     exactly as the worker's handle_play() expects it
  player_game_stats  per-player box score rebuilt by the pipeline (from Redis)
  team_game_stats    per-team final score rebuilt by the pipeline, with a check
                     against Sportradar's official final
"""

import os

import psycopg2

DB_CONFIG = {
    "host": os.environ.get("PGHOST", "localhost"),
    "port": int(os.environ.get("PGPORT", 5432)),
    "dbname": os.environ.get("PGDATABASE", "hoops"),
    "user": os.environ.get("PGUSER", "hoops"),
    "password": os.environ.get("PGPASSWORD", "hoops"),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS games (
    game_id        TEXT PRIMARY KEY,
    season         TEXT,
    scheduled      TIMESTAMPTZ,
    status         TEXT,
    home_id        TEXT NOT NULL,
    home_name      TEXT,
    home_points    INT,
    away_id        TEXT NOT NULL,
    away_name      TEXT,
    away_points    INT
);

CREATE TABLE IF NOT EXISTS plays (
    game_id     TEXT REFERENCES games(game_id) ON DELETE CASCADE,
    play_idx    INT,              -- order within the game
    period      INT,              -- 1, 2 = halves; 3+ = overtimes
    event_type  TEXT,
    clock       TEXT,
    sequence    BIGINT,           -- Sportradar wall clock, ms since epoch
    wall_clock  TIMESTAMPTZ,      -- same, as a timestamp (join key for odds)
    payload     JSONB NOT NULL,   -- full flattened play sent to Kafka
    PRIMARY KEY (game_id, play_idx)
);
CREATE INDEX IF NOT EXISTS plays_wall_clock_idx ON plays (wall_clock);
CREATE INDEX IF NOT EXISTS plays_event_type_idx ON plays (event_type);

CREATE TABLE IF NOT EXISTS player_game_stats (
    game_id     TEXT REFERENCES games(game_id) ON DELETE CASCADE,
    player_id   TEXT,
    team_id     TEXT,
    points INT, fgm INT, fga INT, tpm INT, tpa INT, ftm INT, fta INT,
    rebounds INT, orebounds INT, drebounds INT, assists INT,
    turnovers INT, steals INT, blocks INT, fouls INT, plus_minus INT,
    PRIMARY KEY (game_id, player_id)
);

-- Season baselines for the live signals (baselines.py rebuilds these nightly).
CREATE TABLE IF NOT EXISTS player_baselines (
    season      TEXT,
    player_id   TEXT,
    team_id     TEXT,
    name        TEXT,
    games       INT,
    impact_avg  REAL,         -- play-impact model, spread points per game
    impact_sd   REAL,
    updated_at  TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (season, player_id, team_id)
);

CREATE TABLE IF NOT EXISTS team_baselines (
    season       TEXT,
    team_id      TEXT,        -- '_league' row holds league averages
    name         TEXT,
    games        INT,
    paint_share  REAL,        -- non-rim paint FGA / FGA
    paint_fg_pct REAL,
    fg2_pct      REAL,
    fg3_pct      REAL,
    ft_pct       REAL,
    updated_at   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (season, team_id)
);

CREATE TABLE IF NOT EXISTS team_game_stats (
    game_id         TEXT REFERENCES games(game_id) ON DELETE CASCADE,
    team_id         TEXT,
    side            TEXT,         -- 'home' or 'away'
    pipeline_score  INT,          -- score our workers computed
    official_score  INT,          -- Sportradar's final
    matches         BOOLEAN,      -- did the pipeline drop/duplicate any points?
    PRIMARY KEY (game_id, team_id)
);
"""


def connect():
    return psycopg2.connect(**DB_CONFIG)


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA)
    conn.commit()

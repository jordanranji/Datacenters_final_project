import os, json, sys, time
import pandas as pd
import requests

# Usage:  python3 pulling_pbp_data.py [games_csv] [season_suffix]
#   python3 pulling_pbp_data.py                                    -> data/extra_games_2022.csv into data/pbp_csv/
#   python3 pulling_pbp_data.py data/extra_games_2023.csv 2023     -> into data/pbp_json_2023/ + data/pbp_csv_2023/
GAMES = sys.argv[1] if len(sys.argv) > 1 else "data/extra_games_2022.csv"
SUFFIX = f"_{sys.argv[2]}" if len(sys.argv) > 2 else ""
JSON_DIR, CSV_DIR = f"data/pbp_json{SUFFIX}", f"data/pbp_csv{SUFFIX}"

API_KEY = os.environ["SPORTRADAR_KEY"]   # see note below
os.makedirs(JSON_DIR, exist_ok=True)
os.makedirs(CSV_DIR, exist_ok=True)

df = pd.read_csv(GAMES)
if "priority" in df:                      # pull in priority order so a partial run is still usable
    df = df.sort_values(["priority", "scheduled"])

def get_pbp(game_id, retries=5):
    url = f"https://api.sportradar.com/ncaamb/trial/v8/en/games/{game_id}/pbp.json"
    for attempt in range(retries):
        resp = requests.get(url, params={"api_key": API_KEY}, timeout=30)
        if resp.status_code == 429:          # rate limited: back off and retry
            time.sleep(2 ** attempt)
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"Still rate limited after {retries} tries: {game_id}")

for game_id in df["game_id"]:
    json_path = f"{JSON_DIR}/pbp_{game_id}.json"
    if os.path.exists(json_path):            # already paid for this one
        continue

    data = get_pbp(game_id)
    with open(json_path, "w") as f:
        json.dump(data, f)

    pbp = pd.json_normalize(data["periods"], record_path="events", meta=["number"])
    pbp = pbp.rename(columns={"number": "period"})
    pbp.to_csv(f"{CSV_DIR}/pbp_{game_id}.csv", index=False)
    print(f"saved {game_id}")
    time.sleep(1.2)                          # trial limit: 1 request/sec
import os

import pandas as pd
import requests

API_KEY = os.environ["SPORTRADAR_KEY"]
SEASON = 2026  # 2022 = 2022-23 season

url = f"https://api.sportradar.com/ncaamb/trial/v8/en/games/{SEASON}/REG/schedule.json"
resp = requests.get(url, params={"api_key": API_KEY}, timeout=30)
resp.raise_for_status()

games = pd.json_normalize(resp.json()["games"])
games.to_csv(f"data/schedule_{SEASON}.csv", index=False)
print(f"Saved {len(games)} games to data/schedule_{SEASON}.csv")

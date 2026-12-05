import pandas as pd
import numpy as np

wcc_names = [
    "BYU Cougars", "Gonzaga Bulldogs", "Loyola Marymount Lions", "Pacific Tigers",
    "Pepperdine Waves", "Portland Pilots", "Saint Mary's Gaels", "San Diego Toreros",
    "San Francisco Dons", "Santa Clara Broncos",
]
wcc_aliases = ["BYU", "GONZ", "LMU", "PAC", "PEPP", "PORT", "SMC", "USD", "SF", "SCU"]

cols = ["id", "scheduled", "home.alias", "home_points", "away_points", "away.alias", "home.name",  "away.name"]

def filter_df(df: pd.DataFrame):
    wcc_games = df[df["home.alias"].isin(wcc_aliases)
               & df["away.alias"].isin(wcc_aliases)
               & (df["conference_game"] == True)
               & (df["coverage"] == "full")][cols].copy()

    wcc_games["home_win"] = wcc_games["home_points"] > wcc_games["away_points"]
    wcc_games["away_win"] = wcc_games["home_points"] < wcc_games["away_points"]
    return wcc_games
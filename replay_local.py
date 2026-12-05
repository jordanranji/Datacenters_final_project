
import json, redis, pandas as pd
from proto.game_pb2 import GameState
from pbp_parsing import game_key, handle_play
from load_postgres import flatten_plays

red = redis.Redis(host="localhost", port=6379)


GAME_ID = "de4da002-71da-4b9e-aac8-9dd1fc25ae73" #gonzaga-pepperdine

with open(f"data/pbp_json/pbp_{GAME_ID}.json") as f:
    data = json.load(f)

# seed the state so TeamIDs exist before the first play
state = GameState(game_id=data["id"])
state.home.team.team_id = data["home"]["id"]
state.away.team.team_id = data["away"]["id"]
red.set(game_key(data["id"]), state.SerializeToString())
red.delete(f"{game_key(data['id'])}:applied")   # fresh replay: forget which plays were applied


for play in flatten_plays(data):  # same flattening the producer uses
    handle_play(play, red)

final = GameState()
final.ParseFromString(red.get(game_key(data["id"])))
home_point = 0
away_point = 0
for player_id, player in final.players.items():
    if player.team_id == state.home.team.team_id:
        home_point += player.points
    else:
        away_point += player.points

print(home_point, away_point)
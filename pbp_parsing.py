from proto.game_pb2 import GameState, FINAL


def game_key(game_id): return f"game:{game_id}"

def get_player(player_id, play, state, team_id=None):
    """Return the player's stats entry, tagging player_id/team_id.

    team_id comes from the stat entry itself (always present); the on-court
    lineup is only a fallback, since most games don't track lineups.
    """
    p = state.players[player_id]
    p.player_id = player_id
    if not p.team_id and team_id:
        p.team_id = team_id
    if not p.team_id:
        for side in ("home", "away"):
            players = play.get(f"on_court.{side}.players")
            if isinstance(players, list) and any(pl["id"] == player_id for pl in players):
                p.team_id = getattr(state, side).team.team_id
                break
    return p

# defining functions for each event type
def apply_points(play, state, points):
    scoring_home = play["attribution.id"] == state.home.team.team_id

    if scoring_home:
        state.home.score += points
    else:
        state.away.score += points
    for side, sign in (("home", 1), ("away", -1)):
        players = play.get(f"on_court.{side}.players")
        if not isinstance(players, list):  # game has no lineup tracking: skip plus/minus
            continue
        for pl in players:
            get_player(pl["id"], play, state).plus_minus += points * sign * (1 if scoring_home else -1)

def shot(play, state, three, made):
    for stat in play["statistics"]:
        if "player" not in stat:  # team-level stats (e.g. team rebounds) have no player
            continue
        p = get_player(stat["player"]["id"], play, state, stat.get("team", {}).get("id"))
        stat_type = stat["type"]
        # our only options are fieldgoal or block
        if stat_type == "block":
            p.blocks += 1
        elif stat_type == "assist":
            p.assists += 1
        elif stat_type == "fieldgoal":
            p.fga += 1
            p.tpa += three
            if made:
                p.points += 2 + three
                p.fgm += 1
                p.tpm += three
                apply_points(play, state, 3 if three else 2)

def freethrow(play, state, made):
    for stat in play["statistics"]:
        if "player" not in stat:  # team-level stats (e.g. team rebounds) have no player
            continue
        p = get_player(stat["player"]["id"], play, state, stat.get("team", {}).get("id"))
        p.points += made
        p.ftm += made
        p.fta += 1
        if made:
            apply_points(play, state, 1)

def rebound(play, state):
    for stat in play["statistics"]:
        if "player" not in stat:  # team-level stats (e.g. team rebounds) have no player
            continue
        p = get_player(stat["player"]["id"], play, state, stat.get("team", {}).get("id"))
        p.rebounds += 1
        if stat["rebound_type"] == "defensive":
            p.drebounds += 1
        elif stat["rebound_type"] == "offensive":
            p.orebounds += 1

def foul(play, state):
    # for any foul, we ignore the "fouldrawn" player if it exists and just use any other inputs
    for stat in play["statistics"]:
        if "player" not in stat:  # team-level stats (e.g. team rebounds) have no player
            continue
        if (stat["type"] == 'fouldrawn') or (stat["type"] == "offensivefoul"):
            # offensive fouls always also include a personal foul field, so we would be double counting here
            # offensive fouls are also always followed by a turnover play, so would be double counting there as well
            continue
        p = get_player(stat["player"]["id"], play, state, stat.get("team", {}).get("id"))
        p.fouls += 1
        fouled_home = play["attribution.id"] == state.home.team.team_id
        state.home.team_fouls_this_half += fouled_home
        state.away.team_fouls_this_half += not fouled_home
        if (state.home.team_fouls_this_half > 6):
            state.away.in_bonus = True
        if (state.away.team_fouls_this_half > 6):
            state.home.in_bonus = True


def turnover(play, state):
    for stat in play["statistics"]:
        if "player" not in stat:  # team-level stats (e.g. team rebounds) have no player
            continue
        stat_type = stat["type"]
        p = get_player(stat["player"]["id"], play, state, stat.get("team", {}).get("id"))
        if stat_type == "steal":
            p.steals += 1
        if stat_type == "turnover":
            p.turnovers += 1

def endperiod(play, state):
    """End of a half or overtime.

    Sportradar has no "game over" event, so we infer it: a period ending at the
    end of regulation or later with the score not tied means the game is final
    (a tie means overtime is coming).
    """
    period = play.get("period_sequence") or 0   # 1, 2 = halves; 3+ = overtimes
    state.period = int(period)
    if period == 1:
        # NCAA men's team fouls reset at halftime only; overtime carries over
        # second-half fouls, so the bonus stays.
        state.away.in_bonus = False
        state.home.in_bonus = False
        state.away.team_fouls_this_half = 0
        state.home.team_fouls_this_half = 0
    if period >= 2 and state.home.score != state.away.score:
        state.status = FINAL


HANDLERS = {
    "twopointmiss":   lambda pl, s: shot(pl, s, made=False, three=False),
    "threepointmiss": lambda pl, s: shot(pl, s, made=False, three=True),
    "twopointmade":   lambda pl, s: shot(pl, s, made=True,  three=False),
    "threepointmade": lambda pl, s: shot(pl, s, made=True,  three=True),
    "freethrowmade": lambda pl, s: freethrow(pl, s, made=True),
    "freethrowmiss": lambda pl, s: freethrow(pl, s, made=False),
    "rebound": lambda pl, s: rebound(pl, s),
    "personalfoul": lambda pl, s: foul(pl, s),
    "minortechnicalfoul": lambda pl, s: foul(pl, s),
    "technicalfoul": lambda pl, s: foul(pl, s),
    "shootingfoul": lambda pl, s: foul(pl, s),
    "clearpathfoul": lambda pl, s: foul(pl, s),
    "offensivefoul": lambda pl, s: foul(pl, s),
    "turnover": lambda pl, s: turnover(pl, s),
    "endperiod": lambda pl, s: endperiod(pl, s),
}

def applied_key(game_id): return f"game:{game_id}:applied"


def apply_play(play, r):
    """Apply one play exactly once. Returns (state, applied).

    Kafka is at-least-once: if a worker dies after writing Redis but before
    committing the offset, the next owner of the partition gets the same play
    again. The play's Sportradar id goes into the set game:<id>:applied in the
    same MULTI transaction as the new GameState, so a redelivered play is
    skipped (applied=False) instead of double-counted.
    """
    key = game_key(play["game_id"])
    seen = applied_key(play["game_id"])
    pid = play.get("id")
    with r.lock(f"lock:{key}", timeout=5):
        state = GameState()
        state.ParseFromString(r.get(key) or b"")
        if pid and r.sismember(seen, pid):
            return state, False
        handler = HANDLERS.get(play["event_type"])
        if handler:
            handler(play, state)
        pipe = r.pipeline(transaction=True)      # state + "applied" mark land together or not at all
        pipe.set(key, state.SerializeToString())
        if pid:
            pipe.sadd(seen, pid)
            pipe.expire(seen, 2 * 24 * 3600)
        pipe.execute()
    return state, True


def handle_play(play, r):
    return apply_play(play, r)[0]  # lets the worker react, e.g. save the game when it's final
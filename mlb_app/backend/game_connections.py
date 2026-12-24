"""
Builds the game Connections popup: for one player in a game, which OTHER
players on that game's roster share a birthplace, a team, a high school or
a college with them.

SQL Server supplies the roster (queries.GAME_ROSTER); Neo4j supplies the
evidence (graph_queries.GAME_ROSTER_CONNECTIONS). This module just turns
that evidence into readable connections, so the rules live in one place:

  birthplace   same city (+ state + country)          strongest
               same state/province (+ country)
               same country -- only outside the USA, since "both born in
               the USA" would connect most of the roster
  hometown     same rules, on home_city / home_state / home_country: where
               the player lived when drafted (from dim_draft). Undrafted
               players (most international signings) have no home town.
  teams        teammates: same club + affiliate with overlapping dates
               both played for a club in different years
               (a club both are on in THIS game only counts at its minor-
               league affiliates -- see graph_queries.py)
  high_school  attended the same high school
  college      attended the same college
"""
from __future__ import annotations

KINDS = ("birthplace", "hometown", "teams", "high_school", "college")
KIND_LABELS = {
    "birthplace": "Birthplace",
    "hometown": "Home town",
    "teams": "Teams",
    "high_school": "High school",
    "college": "College",
}

_USA = {"usa", "us", "united states", "united states of america"}


def _norm(v) -> str:
    return " ".join(str(v).lower().split()) if v not in (None, "") else ""


def _place(*parts) -> str:
    return ", ".join(str(p) for p in parts if p not in (None, ""))


def _place_match(a: dict, b: dict, prefix: str, kind: str, verb: str) -> dict | None:
    """City, else state/province, else (non-USA) country match on
    <prefix>_city / <prefix>_state / <prefix>_country."""
    keys = (f"{prefix}_city", f"{prefix}_state", f"{prefix}_country")
    city, state, country = (_norm(a.get(k)) for k in keys)
    b_city, b_state, b_country = (_norm(b.get(k)) for k in keys)
    same_country = country == b_country  # both blank counts as same here

    if city and city == b_city and state == b_state and same_country:
        where = _place(*(a.get(k) for k in keys))
        return {"kind": kind, "strength": 3, "label": f"{verb} {where}"}
    if state and state == b_state and same_country:
        where = _place(a.get(keys[1]), a.get(keys[2]))
        return {"kind": kind, "strength": 2, "label": f"{verb} {where}"}
    if country and country == b_country and country not in _USA:
        return {"kind": kind, "strength": 1, "label": f"{verb} {a.get(keys[2])}"}
    return None


def birthplace_match(a: dict, b: dict) -> dict | None:
    return _place_match(a, b, "birth", "birthplace", "Both born in")


def hometown_match(a: dict, b: dict) -> dict | None:
    # "home town when drafted" -- dim_draft's home_city/state/country
    return _place_match(a, b, "home", "hometown", "Both from")


def _span(seasons: list[int]) -> str:
    if not seasons:
        return ""
    if len(seasons) == 1:
        return str(seasons[0])
    contiguous = seasons[-1] - seasons[0] + 1 == len(seasons)
    return f"{seasons[0]}–{seasons[-1]}" if contiguous else ", ".join(map(str, seasons))


def team_matches(together: list[dict], shared_clubs: list[dict]) -> list[dict]:
    out = []
    groups: dict[tuple, dict] = {}
    for row in together or []:
        key = (row.get("team_id"), row.get("team"))
        g = groups.setdefault(key, {"row": row, "seasons": set(), "levels": set()})
        if row.get("season") is not None:
            g["seasons"].add(int(row["season"]))
        if row.get("level"):
            g["levels"].add(row["level"])

    together_clubs = set()
    for g in sorted(groups.values(), key=lambda g: min(g["seasons"] or {9999})):
        row = g["row"]
        together_clubs.add(row.get("team_id"))
        team = row.get("team") or row.get("club") or "the same team"
        levels = sorted(g["levels"] - {"MLB"})
        level = f" ({', '.join(levels)})" if levels else ""
        when = _span(sorted(g["seasons"]))
        out.append({"kind": "teams", "strength": 3,
                    "label": f"Teammates on {team}{level}{' ' + when if when else ''}"})

    seen = set()
    for c in shared_clubs or []:
        tid = c.get("team_id")
        if tid in together_clubs or tid in seen:
            continue
        seen.add(tid)
        club = c.get("club") or c.get("abbr") or f"team {tid}"
        out.append({"kind": "teams", "strength": 1,
                    "label": f"Both played for {club} (different times)"})
    return out


def _school_level(s: dict) -> str:
    level = (s.get("level") or "").strip()
    if level:
        return level
    cls = (s.get("school_class") or "").upper()
    return "High School" if cls.startswith("HS") else "College" if cls else "School"


def school_matches(schools: list[dict]) -> list[dict]:
    out, seen = [], set()
    for s in schools or []:
        name = s.get("name")
        if not name or _norm(name) in seen:
            continue
        seen.add(_norm(name))
        level = _school_level(s)
        kind = "high_school" if level.lower().startswith("high") else "college"
        where = _place(s.get("city"), s.get("state"))
        out.append({"kind": kind, "strength": 3,
                    "label": f"{'High school' if kind == 'high_school' else 'College'}: "
                             f"{name}{f' ({where})' if where else ''}"})
    return out


def build(player: dict, me: dict, roster: list[dict], graph_rows: list[dict]) -> dict:
    """
    player      the selected player's birthplace row from Neo4j (or None)
    me          the selected player's GAME_ROSTER row
    roster      GAME_ROSTER rows for everyone else in the game
    graph_rows  GAME_ROSTER_CONNECTIONS rows
    """
    by_id = {int(r["player_id"]): r for r in roster}
    found_ids = set()
    people = []
    for g in graph_rows:
        pid = int(g["person_id"])
        found_ids.add(pid)
        r = by_id.get(pid, {})
        conns = []
        for match in (birthplace_match(player or {}, g), hometown_match(player or {}, g)):
            if match:
                conns.append(match)
        conns += team_matches(g.get("together"), g.get("shared_clubs"))
        conns += school_matches(g.get("schools"))
        if not conns:
            continue
        conns.sort(key=lambda c: (KINDS.index(c["kind"]), -c["strength"]))
        people.append({
            "player_id": pid,
            "full_name": g.get("full_name") or r.get("player_name"),
            "team_name": r.get("team_name"),
            "same_team": r.get("team_id") == me.get("team_id"),
            "birthplace": _place(g.get("birth_city"), g.get("birth_state"), g.get("birth_country")) or None,
            "hometown": _place(g.get("home_city"), g.get("home_state"), g.get("home_country")) or None,
            "kinds": sorted({c["kind"] for c in conns}, key=KINDS.index),
            "score": sum(c["strength"] for c in conns),
            "connections": [{"kind": c["kind"], "label": c["label"]} for c in conns],
        })
    people.sort(key=lambda p: (-p["score"], p["full_name"] or ""))

    counts = {k: sum(1 for p in people if k in p["kinds"]) for k in KINDS}
    return {
        "player": {
            "player_id": int(me["player_id"]),
            "full_name": (player or {}).get("full_name") or me.get("player_name"),
            "team_name": me.get("team_name"),
            "birthplace": (_place(*[player.get(k) for k in ("birth_city", "birth_state", "birth_country")]) or None)
            if player else None,
            "hometown": (_place(*[player.get(k) for k in ("home_city", "home_state", "home_country")]) or None)
            if player else None,
            "in_graph": player is not None,
        },
        "roster_size": len(roster),
        "not_in_graph": len(set(by_id) - found_ids),
        "kinds": [{"kind": k, "label": KIND_LABELS[k], "count": counts[k]} for k in KINDS],
        "people": people,
    }

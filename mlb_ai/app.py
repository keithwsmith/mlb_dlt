"""
MLB AI query server -- Cube semantic layer edition (rewrite, Nov 2026).

A question goes through five steps:

  1. ROUTE    pick a topic (and its cubes) from the question. Season-level
              questions go to the gold cubes first (gold_player_season_batting,
              gold_player_season_pitching, gold_team_season, gold_league_season,
              gold_game_summary, gold_batter_pitcher_*, gold_umpire_season,
              gold_data_quality_summary). Questions gold can't answer --
              draft, per-game splits, as-of-date standings, pitch arsenal, awards, people --
              go to the silver cubes that can.
  2. PROMPT   build a short prompt: shared JSON rules + topic notes + the
              cubes' members (names, types and descriptions taken from Cube's
              own /v1/meta, or the cube YAML files) + worked examples.
  3. GENERATE ask Ollama for a Cube REST API JSON query.
  4. REPAIR + VALIDATE
              fix mechanical mistakes in code (operator spelling, members in
              the wrong container, bare member names, state/division/school
              value formats, ...) and reject real mistakes with a precise hint
              for the next attempt.
  5. EXECUTE  POST {CUBE_REST_API_URL}/load (polls "Continue wait"), tidy the
              rows, attach warnings.

Only Cube's REST (JSON) API is used. The SQL-API path, the SQL validators and
the ChromaDB/BM25 example retrieval from the previous app.py are gone: the JSON
path was the only one that worked reliably against this deployment, and the
saved examples were SQL-shaped.

Environment (.env is loaded automatically):
  CUBE_REST_API_URL   default http://localhost:4000/cubejs-api/v1
  CUBEJS_API_SECRET   signs the Cube JWT (not needed when CUBEJS_DEV_MODE=true)
  CUBES_DIR           optional: cube YAML folder. Used for member descriptions
                      Cube's /meta leaves out, and as a fallback catalog when
                      Cube can't be reached at startup.
  OLLAMA_BASE_URL     default http://10.0.0.54:11434
  OLLAMA_MODEL        default qwen2.5-coder:7b
  LLM_TIMEOUT_SECONDS default 180     MAX_RETRIES  default 3
  CUBE_TIMEOUT_SECONDS default 120    ROW_LIMIT    default 100
  EXAMPLES_FILE       default metadata/cube_examples.json
  AUTO_SAVE_EXAMPLES  default 0 (1 = save every clean, non-empty answer)

Run:  uvicorn app:app --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

from dotenv import load_dotenv
load_dotenv()

import asyncio
import base64
import difflib
import hashlib
import hmac
import json
import logging
import os
import random
import re
import threading
import time
import unicodedata
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

try:
    import yaml
except ImportError:  # only needed for CUBES_DIR
    yaml = None


# ============================================================================
# CONFIG
# ============================================================================

def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


CUBE_REST_API_URL = os.environ.get("CUBE_REST_API_URL", "http://localhost:4000/cubejs-api/v1").rstrip("/")
CUBE_API_SECRET = os.environ.get("CUBEJS_API_SECRET", "")
CUBES_DIR = os.environ.get("CUBES_DIR", "")

OLLAMA_BASE_URL = os.environ.get("OLLAMA_BASE_URL", "http://10.0.0.54:11434").rstrip("/")
OLLAMA_MODEL = os.environ.get("OLLAMA_MODEL", "qwen2.5-coder:7b")
LLM_TIMEOUT_SECONDS = _env_int("LLM_TIMEOUT_SECONDS", 180)
LLM_NUM_CTX = _env_int("LLM_NUM_CTX", 8192)
LLM_NUM_PREDICT = _env_int("LLM_NUM_PREDICT", 700)

MAX_RETRIES = _env_int("MAX_RETRIES", 3)
LLM_BUDGET_SECONDS = _env_int("LLM_BUDGET_SECONDS", 420)   # total model time per question (< REQUEST_TIMEOUT)
LLM_UNREACHABLE_BACKOFF_SECONDS = 5
APP_VERSION = "2026.12.04-review3"   # bump when answers change; client.py keys its cache on it
CUBE_TIMEOUT_SECONDS = _env_int("CUBE_TIMEOUT_SECONDS", 120)
CUBE_RESOURCE_RETRY_TIMEOUT_SECONDS = 20     # budget for the one same-query retry
ROW_LIMIT = _env_int("ROW_LIMIT", 100)        # default limit when the model sets none
MAX_ROW_LIMIT = 5000
REQUEST_TIMEOUT_SECONDS = 590                 # just under client.py's 600s

EXAMPLES_FILE = os.environ.get("EXAMPLES_FILE", os.path.join("metadata", "cube_examples.json"))
AUTO_SAVE_EXAMPLES = os.environ.get("AUTO_SAVE_EXAMPLES", "0") == "1"

logging.basicConfig(
    filename="mlb_agent.log", level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S", filemode="a", encoding="utf-8")
logger = logging.getLogger("mlb_ai")
logging.getLogger("httpx").setLevel(logging.WARNING)


# ============================================================================
# CUBE AUTH
# ============================================================================

def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def cube_token(secret: str = CUBE_API_SECRET, ttl_seconds: int = 24 * 3600) -> str:
    """HS256 JWT signed with CUBEJS_API_SECRET (same as `cubejs-cli token`)."""
    if not secret:
        return ""
    now = int(time.time())
    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64url(json.dumps({"iat": now, "exp": now + ttl_seconds}, separators=(",", ":")).encode())
    sig = hmac.new(secret.encode(), f"{header}.{body}".encode(), hashlib.sha256).digest()
    return f"{header}.{body}.{_b64url(sig)}"


def cube_headers() -> dict:
    token = cube_token()
    return {"Authorization": token} if token else {}


# ============================================================================
# CATALOG -- what cubes and members exist (from /v1/meta, YAML as backup)
# ============================================================================

@dataclass
class Member:
    name: str              # "cube.field"
    cube: str
    short: str             # "field"
    kind: str              # "dimension" | "measure"
    type: str              # dimension: string/number/time/boolean; measure: count/sum/number/...
    title: str = ""
    description: str = ""
    format: str = ""
    primary_key: bool = False


@dataclass
class CubeInfo:
    name: str
    title: str = ""
    description: str = ""
    dimensions: Dict[str, Member] = field(default_factory=dict)
    measures: Dict[str, Member] = field(default_factory=dict)
    joins: List[str] = field(default_factory=list)
    component: Optional[int] = None

    def member(self, short: str) -> Optional[Member]:
        return self.dimensions.get(short) or self.measures.get(short)


class Catalog:
    def __init__(self, cubes: Dict[str, CubeInfo], source: str):
        self.cubes = cubes
        self.source = source
        if source == "yaml":
            self._compute_components()
        else:
            self._fill_missing_components()

    # ---- lookups ------------------------------------------------------------
    def member(self, full: str) -> Optional[Member]:
        if not isinstance(full, str) or "." not in full:
            return None
        cube, short = full.split(".", 1)
        info = self.cubes.get(cube)
        return info.member(short) if info else None

    def find_short(self, short: str, cubes: Optional[List[str]] = None) -> List[Member]:
        out = []
        for name in (cubes or list(self.cubes)):
            info = self.cubes.get(name)
            if info and info.member(short):
                out.append(info.member(short))
        return out

    def is_time(self, full: str) -> bool:
        m = self.member(full)
        return bool(m and m.kind == "dimension" and m.type == "time")

    def same_component(self, cube_names: List[str]) -> bool:
        comps = {self.cubes[c].component for c in cube_names if c in self.cubes}
        return len(comps) <= 1

    # ---- prompt text ----------------------------------------------------------
    def schema_text(self, spec: Dict[str, Optional[List[str]]]) -> str:
        """spec: cube -> None (all members) or a list of member names to show."""
        lines = []
        for cube_name, only in spec.items():
            info = self.cubes.get(cube_name)
            if not info:
                continue
            desc = _first_sentence(info.description, 260)
            lines.append(f"\nCUBE {cube_name}" + (f" -- {desc}" if desc else ""))
            dims = [m for m in info.dimensions.values() if only is None or m.short in only]
            meas = [m for m in info.measures.values() if only is None or m.short in only]
            if dims:
                lines.append("  dimensions (group by / filter / show):")
                lines += [f"    {m.name} ({m.type}){_member_note(m)}" for m in dims]
            if meas:
                lines.append("  measures (aggregated numbers):")
                lines += [f"    {m.name} ({m.type}{', percent 0-1' if m.format == 'percent' else ''}){_member_note(m)}"
                          for m in meas]
        return "\n".join(lines)

    # ---- connected components ---------------------------------------------------
    def _fill_missing_components(self):
        """Cube's /meta leaves connectedComponent out for a cube that has no
        joins at all (dim_person, dim_zone, gold_data_quality_summary, ...).
        The old code then recomputed EVERY cube's component from `joins`, which
        /meta doesn't provide -- so every cube ended up alone and any two-cube
        query (dim_draft + dim_school) failed NO_JOIN_PATH. Keep Cube's own
        components and give each cube without one a component of its own."""
        used = [c.component for c in self.cubes.values() if c.component is not None]
        next_id = (max(used) + 1) if used else 1
        for c in self.cubes.values():
            if c.component is None:
                c.component = next_id
                next_id += 1

    def _compute_components(self):
        """YAML fallback: components from the cubes' own joins."""
        adj: Dict[str, set] = {n: set() for n in self.cubes}
        for n, c in self.cubes.items():
            for j in c.joins:
                if j in adj:
                    adj[n].add(j)
                    adj[j].add(n)
        comp = 0
        seen = set()
        for start in self.cubes:
            if start in seen:
                continue
            stack = [start]
            while stack:
                n = stack.pop()
                if n in seen:
                    continue
                seen.add(n)
                self.cubes[n].component = comp
                stack.extend(adj[n] - seen)
            comp += 1


def _first_sentence(text: str, limit: int) -> str:
    text = " ".join((text or "").split())
    if not text:
        return ""
    m = re.match(r"(.+?[.!?])(\s|$)", text)
    s = m.group(1) if m else text
    return s if len(s) <= limit else s[:limit - 3].rstrip() + "..."


def _member_note(m: Member) -> str:
    note = _first_sentence(m.description, 120)
    if not note and m.title and m.title.lower().replace(" ", "_") != m.short:
        note = m.title
    if note and note.lower().rstrip(".") == m.short.replace("_", " "):
        note = ""
    return f" - {note}" if note else ""


def load_catalog_from_meta(timeout: float = 15.0) -> Catalog:
    resp = httpx.get(f"{CUBE_REST_API_URL}/meta", headers=cube_headers(), timeout=timeout)
    body = resp.json()
    if resp.status_code != 200 or "error" in body:
        raise RuntimeError(f"Cube /meta failed (HTTP {resp.status_code}): {str(body.get('error', body))[:800]}")
    cubes: Dict[str, CubeInfo] = {}
    for c in body.get("cubes", []):
        if c.get("type", "cube") != "cube":
            continue  # views could be added later; this app queries cubes
        info = CubeInfo(name=c["name"], title=c.get("title", ""), description=c.get("description", "") or "",
                        component=c.get("connectedComponent"))
        for d in c.get("dimensions", []):
            short = d["name"].split(".", 1)[1]
            info.dimensions[short] = Member(d["name"], c["name"], short, "dimension", d.get("type", "string"),
                                            d.get("shortTitle") or d.get("title", ""), d.get("description", "") or "",
                                            d.get("format", "") or "", bool(d.get("primaryKey")))
        for m in c.get("measures", []):
            short = m["name"].split(".", 1)[1]
            info.measures[short] = Member(m["name"], c["name"], short, "measure",
                                          m.get("aggType") or m.get("type", "number"),
                                          m.get("shortTitle") or m.get("title", ""), m.get("description", "") or "",
                                          m.get("format", "") or "")
        cubes[info.name] = info
    if not cubes:
        raise RuntimeError("Cube /meta returned no cubes")
    return Catalog(cubes, "meta")


def load_catalog_from_yaml(cubes_dir: str) -> Catalog:
    if yaml is None:
        raise RuntimeError("pyyaml is not installed (pip install pyyaml)")
    raw: Dict[str, dict] = {}
    for path in sorted(Path(cubes_dir).glob("*.y*ml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for c in doc.get("cubes", []) or []:
            raw[c["name"]] = c
    if not raw:
        raise RuntimeError(f"No cube YAML found in {cubes_dir}")

    def inherited(name: str, key: str, seen=None) -> list:
        seen = seen or set()
        c = raw.get(name)
        if not c or name in seen:
            return []
        seen.add(name)
        own = c.get(key) or []
        if own or not c.get("extends"):
            return own
        return inherited(c["extends"], key, seen)

    cubes: Dict[str, CubeInfo] = {}
    for name, c in raw.items():
        base = raw.get(c.get("extends") or "", {})
        info = CubeInfo(name=name, title=c.get("title") or base.get("title", ""),
                        description=c.get("description") or base.get("description", "") or "")
        for d in inherited(name, "dimensions"):
            if d.get("public") is False:
                continue
            info.dimensions[d["name"]] = Member(f"{name}.{d['name']}", name, d["name"], "dimension",
                                                d.get("type", "string"), d.get("title", ""),
                                                d.get("description", "") or "", d.get("format", "") or "",
                                                bool(d.get("primary_key")))
        for m in inherited(name, "measures"):
            if m.get("public") is False:
                continue
            info.measures[m["name"]] = Member(f"{name}.{m['name']}", name, m["name"], "measure",
                                              m.get("type", "number"), m.get("title", ""),
                                              m.get("description", "") or "", m.get("format", "") or "")
        info.joins = [j["name"] for j in inherited(name, "joins")]
        cubes[name] = info
    return Catalog(cubes, "yaml")


def merge_yaml_descriptions(cat: Catalog, yaml_cat: Catalog) -> None:
    """Cube's /meta drops descriptions on some versions; fill gaps from YAML."""
    for name, info in cat.cubes.items():
        y = yaml_cat.cubes.get(name)
        if not y:
            continue
        info.description = info.description or y.description
        for short, m in list(info.dimensions.items()) + list(info.measures.items()):
            ym = y.member(short)
            if ym:
                m.description = m.description or ym.description
                m.format = m.format or ym.format


# ============================================================================
# REFERENCE VALUES (used by the router and the value repairs)
# ============================================================================

MLB_TEAMS = {
    # nickname -> stored full name
    "diamondbacks": "Arizona Diamondbacks", "d-backs": "Arizona Diamondbacks", "dbacks": "Arizona Diamondbacks",
    "braves": "Atlanta Braves", "orioles": "Baltimore Orioles", "red sox": "Boston Red Sox",
    "cubs": "Chicago Cubs", "white sox": "Chicago White Sox", "reds": "Cincinnati Reds",
    "guardians": "Cleveland Guardians", "rockies": "Colorado Rockies", "tigers": "Detroit Tigers",
    "astros": "Houston Astros", "royals": "Kansas City Royals", "angels": "Los Angeles Angels",
    "dodgers": "Los Angeles Dodgers", "marlins": "Miami Marlins", "brewers": "Milwaukee Brewers",
    "twins": "Minnesota Twins", "mets": "New York Mets", "yankees": "New York Yankees",
    "athletics": "Athletics", "a's": "Athletics", "phillies": "Philadelphia Phillies",
    "pirates": "Pittsburgh Pirates", "padres": "San Diego Padres", "giants": "San Francisco Giants",
    "mariners": "Seattle Mariners", "cardinals": "St. Louis Cardinals", "rays": "Tampa Bay Rays",
    "rangers": "Texas Rangers", "blue jays": "Toronto Blue Jays", "nationals": "Washington Nationals",
}
TEAM_FULL_NAMES = set(MLB_TEAMS.values())
_TEAM_RE = re.compile(r"(?<![\w'])(" + "|".join(sorted((re.escape(k) for k in MLB_TEAMS), key=len, reverse=True))
                      + r")(?![\w])", re.IGNORECASE)

DIVISIONS = ["American League East", "American League Central", "American League West",
             "National League East", "National League Central", "National League West"]
DIVISION_ALIASES = {}
for _d in DIVISIONS:
    _lg, _dir = ("AL" if _d.startswith("American") else "NL"), _d.split()[-1]
    for _k in (_d, f"{_lg} {_dir}", f"{_d.split()[0]} {_dir}", f"{_lg} {_dir} Division", f"{_d} Division"):
        DIVISION_ALIASES[_k.lower()] = _d
LEAGUE_ALIASES = {"al": "American League", "american": "American League", "american league": "American League",
                  "nl": "National League", "national": "National League", "national league": "National League"}

US_STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado",
    "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii", "ID": "Idaho",
    "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana",
    "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota",
    "MS": "Mississippi", "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada",
    "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York", "NC": "North Carolina",
    "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
    "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee", "TX": "Texas",
    "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
    "WI": "Wisconsin", "WY": "Wyoming", "DC": "District of Columbia",
}
US_STATE_ABBR = {v.lower(): k for k, v in US_STATES.items()}
# dim_draft stores states in two formats; a wrong format silently returns 0 rows.
STATE_FULL_NAME_MEMBERS = {"dim_draft.home_state"}
STATE_CODE_MEMBERS = {"dim_draft.school_state", "dim_draft.person_birth_state_province", "dim_school.school_state"}

SCHOOL_TYPES = {"High School", "Junior College", "University/College"}
SCHOOL_TYPE_ALIASES = {
    "junior college": "Junior College", "jc": "Junior College", "juco": "Junior College",
    "community college": "Junior College", "high school": "High School", "hs": "High School",
    "university": "University/College", "college": "University/College", "4-year college": "University/College",
    "four-year college": "University/College", "university/college": "University/College",
}

HAND_MEMBERS = {"pitcher_hand", "batter_side", "bat_side", "pitch_hand"}
HAND_CODES = {"left": "L", "l": "L", "lefty": "L", "lhp": "L", "lhb": "L", "left-handed": "L", "left handed": "L",
              "right": "R", "r": "R", "righty": "R", "rhp": "R", "rhb": "R", "right-handed": "R",
              "right handed": "R", "switch": "S", "s": "S"}
RUN_STATUS_ALIASES = {"fail": ["error", "fail"], "failed": ["error", "fail"], "failure": ["error", "fail"],
                      "error": ["error", "fail"], "errored": ["error", "fail"], "ok": ["success"],
                      "succeeded": ["success"], "passed": ["success", "pass"]}

POSITION_MEMBERS = {"dim_draft.person_primary_position_name", "dim_player_stats.position_name"}
POSITION_ALIASES = {
    "outfielder": "Outfielder", "outfielders": "Outfielder", "outfield": "Outfield", "of": "Outfielder",
    "left fielder": "Outfielder", "left field": "Outfielder", "center fielder": "Outfielder",
    "center field": "Outfielder", "right fielder": "Outfielder", "right field": "Outfielder",
    "catcher": "Catcher", "catchers": "Catcher", "c": "Catcher",
    "pitcher": "Pitcher", "pitchers": "Pitcher", "p": "Pitcher",
    "infielder": "Infield", "infielders": "Infield", "infield": "Infield",
    "shortstop": "Shortstop", "shortstops": "Shortstop", "ss": "Shortstop",
    "first baseman": "First Base", "first basemen": "First Base", "1b": "First Base",
    "second baseman": "Second Base", "second basemen": "Second Base", "2b": "Second Base",
    "third baseman": "Third Base", "third basemen": "Third Base", "3b": "Third Base",
    "designated hitter": "Designated Hitter", "dh": "Designated Hitter",
    "pinch hitter": "Pinch Hitter", "pinch runner": "Pinch Runner",
    "two-way player": "Two-Way Player", "two way player": "Two-Way Player", "utility": "Utility",
}
OUTFIELD_VARIANTS = ["Outfielder", "Outfield"]   # both spellings are stored for the same position

# MLB statsapi game_type codes (gold_game_summary.game_type)
POSTSEASON_GAME_TYPES = ["F", "D", "L", "W"]   # wild card, division series, LCS, World Series

# Statcast pitch type codes (mart_pitcher_arsenal.pitch_type_code). Codes are
# filtered instead of descriptions because description spellings vary
# ("4-Seam Fastball" / "Four-Seam Fastball", "Split-Finger" / "Splitter").
PITCH_TYPE_CODES = {
    "four-seam": ["FF"], "four seam": ["FF"], "4-seam": ["FF"], "4 seam": ["FF"], "four-seamer": ["FF"],
    "four-seam fastball": ["FF"], "4-seam fastball": ["FF"], "ff": ["FF"],
    "sinker": ["SI"], "two-seam": ["SI"], "two seam": ["SI"], "2-seam": ["SI"], "two-seam fastball": ["SI"], "si": ["SI"],
    "cutter": ["FC"], "cut fastball": ["FC"], "fc": ["FC"],
    "slider": ["SL"], "sl": ["SL"], "sweeper": ["ST"], "st": ["ST"], "slurve": ["SV"], "sv": ["SV"],
    "curveball": ["CU", "KC"], "curve": ["CU", "KC"], "cu": ["CU"], "knuckle curve": ["KC"], "knuckle-curve": ["KC"],
    "kc": ["KC"], "changeup": ["CH"], "change-up": ["CH"], "change": ["CH"], "ch": ["CH"],
    "splitter": ["FS"], "split-finger": ["FS"], "split finger": ["FS"], "fs": ["FS"], "forkball": ["FO"],
    "knuckleball": ["KN"], "screwball": ["SC"], "eephus": ["EP"],
}
PITCH_CATEGORIES = {"fastball": "Fastball", "fastballs": "Fastball", "breaking": "Breaking", "breaking ball": "Breaking",
                    "breaking balls": "Breaking", "offspeed": "Offspeed", "off-speed": "Offspeed", "other": "Other"}

PLAYER_NAME_ALIASES = {   # plain spelling in questions -> stored spelling
    "julio rodriguez": "Julio Rodríguez", "andres gimenez": "Andrés Giménez",
    "ronald acuna jr.": "Ronald Acuña Jr.", "ronald acuna jr": "Ronald Acuña Jr.",
    "ronald acuna": "Ronald Acuña Jr.", "luis garcia": "Luis García",
    "eugenio suarez": "Eugenio Suárez", "jose ramirez": "José Ramírez",
    "teoscar hernandez": "Teoscar Hernández", "yandy diaz": "Yandy Díaz",
    "adolis garcia": "Adolis García",
}
# Name filters are sent with every spelling we know (accented, plain, alias): the
# warehouse is accent-sensitive, and spellings differ between tables ("Jose Altuve"
# in dim_player_stats, "José Ramírez" elsewhere). contains with several values = OR.


def strip_accents(s: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def teams_in(text: str) -> List[str]:
    """Full names of MLB teams mentioned in the text (by nickname or full name)."""
    found = []
    for m in _TEAM_RE.finditer(text):
        full = MLB_TEAMS[m.group(1).lower()]
        if full not in found:
            found.append(full)
    return found


_NAME_STOP = {"how", "what", "which", "who", "list", "show", "find", "compare", "name", "rank", "when",
              "where", "why", "give", "top", "the", "in", "for", "of", "and", "did", "does", "was", "is",
              "american", "national", "league", "east", "west", "central", "al", "nl", "mlb", "world",
              "series", "regular", "season", "april", "may", "june", "july", "august", "september",
              "october", "march", "opening", "day", "all", "star", "game", "games", "cy", "young",
              "gold", "glove", "silver", "slugger", "rookie", "year", "most", "valuable", "player"}


_TEAM_CITIES = {t.rsplit(" ", 1)[0] for t in TEAM_FULL_NAMES if " " in t} | {"Los Angeles", "New York", "St. Louis",
                                                                           "San Francisco", "San Diego", "Tampa Bay",
                                                                           "Kansas City", "Oakland", "Sacramento"}
_PLACE_RE = re.compile(r"\b(" + "|".join(re.escape(p) for p in sorted(_TEAM_CITIES | set(US_STATES.values()),
                                                                     key=len, reverse=True)) + r")\b")


def person_names_in(question: str) -> List[str]:
    """Runs of 2+ capitalized words that aren't team names or stop words --
    a heuristic for player/pitcher names ("Aaron Judge", "Ronald Acuna Jr.")."""
    text = re.sub(r"[’']s\b", "", question)
    text = re.sub(r"(?<=s)[’'](?=\s|$|[,.?!])", "", text)
    for full in sorted(TEAM_FULL_NAMES, key=len, reverse=True):
        text = re.sub(re.escape(full), " | ", text, flags=re.IGNORECASE)
    text = _TEAM_RE.sub(" | ", text)
    text = _PLACE_RE.sub(" | ", text)
    names = []
    for m in re.finditer(r"\b[A-Z][\w.\-'’]*(?:\s+(?:de|De|del|la|La|van|Van|von)?\s*[A-Z][\w.\-'’]*)+", text):
        tokens = m.group(0).split()
        while tokens and tokens[0].lower().strip(".") in _NAME_STOP:
            tokens = tokens[1:]
        while tokens and (tokens[-1].lower().strip(".") in _NAME_STOP
                          or (tokens[-1].isupper() and len(tokens[-1]) > 1 and tokens[-1] not in ("II", "III", "IV"))):
            tokens = tokens[:-1]   # trailing stop words and stat abbreviations (WHIP, ERA, OPS)
        if tokens and tokens[-1] in ("Stadium", "Park", "Field", "Ballpark", "Center", "Coliseum", "Grounds"):
            continue   # a venue, not a person
        if len(tokens) >= 2 and not all(t.lower().strip(".") in _NAME_STOP for t in tokens):
            names.append(" ".join(tokens))
    return names


# ============================================================================
# TOPICS -- which cubes answer which kind of question
# ============================================================================

@dataclass
class Topic:
    name: str
    cubes: Dict[str, Optional[List[str]]]      # cube -> None (all members) or members to show
    notes: str
    examples: List[Tuple[str, dict]] = field(default_factory=list)

    @property
    def primary(self) -> str:
        return next(iter(self.cubes))


GENERAL_RULES = """Write ONE Cube REST API query as a JSON object. Allowed keys: "measures", "dimensions", "filters", "timeDimensions", "order", "limit".
RULES
- Every member is "cube.member", copied exactly from the CUBES list. Never invent a member or a cube.
- "measures" may only hold members listed as measures; "dimensions" only members listed as dimensions. Filters and order can use either.
- Filter: {"member": "cube.member", "operator": "<op>", "values": ["..."]}. Values are ALWAYS strings, also numbers: "2025", "1".
- Operators (exact spelling): equals, notEquals, contains, notContains, startsWith, endsWith, gt, gte, lt, lte, set, notSet, inDateRange, beforeDate, afterDate. "equals" with several values means IN/OR; there is no "in" operator.
- Either-or across two members: {"or": [filter, filter]}.
- A numeric range is two filters (gte low, lte high). Dates are "YYYY-MM-DD"; a date range is one filter with operator inDateRange and values [start, end].
- Team names are stored in full ("New York Yankees"; the A's are just "Athletics"): for a nickname use contains ("Yankees"). Player names: contains with the name as written.
- Filter only on what the question states. No season/year filter unless the question names a year or range.
- "Which/who ... most/best/lowest": the name dimension goes in "dimensions", "order" sorts by the stat ("desc" for most/best, "asc" for fewest/lowest), "limit" = how many were asked for (if not said: 1 for a singular "which player", 10 for a plural "which players").
- "How many / total" needs a measure. "Each/every/all" means the full list: no small limit.
- Every dimension splits the answer into more rows: only add dimensions the question asks to see."""


TOPICS: Dict[str, Topic] = {}


def _topic(name, cubes, notes, examples=()):
    TOPICS[name] = Topic(name, cubes, notes.strip(), list(examples))


_topic("player_batting", {"gold_player_season_batting": None}, """
gold_player_season_batting: one row per player per REGULAR season (no postseason; no splits by opponent, month, home/away or position -- those are a different topic).
- Counting stats are MEASURES: games, plate_appearances, at_bats, runs, hits, doubles, triples, home_runs, rbi, walks, strikeouts, stolen_bases, total_bases, hit_by_pitch, sac_flies, left_on_base. strikeout_pct, walk_pct and babip are computed measures.
- Rates are DIMENSIONS stored per player-season (never summed): batting_avg, on_base_pct, slugging_pct, ops, ops_plus, isolated_power, singles, avg_exit_velo, avg_launch_angle, hard_hit_pct, barrel_pct, whiff_pct, chase_pct, swing_pct. For a rate, put player_name and the rate in "dimensions" and order by the rate.
- A rate leaderboard ("best batting average", "highest OPS") means qualified hitters: add the filter {"member": "gold_player_season_batting.qualified_players", "operator": "equals", "values": ["1"]}.
- last_team_name = the team the player FINISHED the season with ("which team did X finish the season with": last_team_name in dimensions, filter player_name and season).
- season is a NUMBER, not a date: a range of seasons is two filters (gte, lte), never inDateRange.
- "Most X each season": season and player_name in dimensions, order season asc then the stat desc. Cube can't keep only the top player per season, so every player is returned per season.""", [
    ("Which player hit the most home runs in 2025?", {
        "measures": ["gold_player_season_batting.home_runs"],
        "dimensions": ["gold_player_season_batting.player_name"],
        "filters": [{"member": "gold_player_season_batting.season", "operator": "equals", "values": ["2025"]}],
        "order": {"gold_player_season_batting.home_runs": "desc"}, "limit": 1}),
    ("Top 5 qualified hitters by OPS in 2025", {
        "dimensions": ["gold_player_season_batting.player_name", "gold_player_season_batting.ops"],
        "filters": [{"member": "gold_player_season_batting.season", "operator": "equals", "values": ["2025"]},
                    {"member": "gold_player_season_batting.qualified_players", "operator": "equals", "values": ["1"]}],
        "order": {"gold_player_season_batting.ops": "desc"}, "limit": 5}),
    ("What was Aaron Judge's batting average, home runs and RBI in 2025?", {
        "measures": ["gold_player_season_batting.home_runs", "gold_player_season_batting.rbi"],
        "dimensions": ["gold_player_season_batting.player_name", "gold_player_season_batting.batting_avg"],
        "filters": [{"member": "gold_player_season_batting.player_name", "operator": "contains", "values": ["Aaron Judge"]},
                    {"member": "gold_player_season_batting.season", "operator": "equals", "values": ["2025"]}]}),
])

_topic("player_pitching", {"gold_player_season_pitching": None}, """
gold_player_season_pitching: one row per pitcher per REGULAR season (no postseason, no opponent/month/home-away splits).
- MEASURES: games, wins, losses, saves, outs_recorded, hits_allowed, runs_allowed, earned_runs, walks, strikeouts, home_runs_allowed, hit_batters, batters_faced, total_pitches, and the computed rates era, whip, strikeouts_per_9, walks_per_9, home_runs_per_9, strikeout_to_walk, pitches_per_inning.
- DIMENSIONS stored per pitcher-season (never summed): fip, innings_pitched (baseball notation, 6.2 = 6 2/3), innings_decimal, csw_pct, whiff_pct, chase_pct, zone_pct, strike_pct, first_pitch_strike_pct, avg_velo, avg_spin_rate, pitcher_hand.
- ERA / WHIP / FIP / K-per-9 leaders mean qualified pitchers: add {"member": "gold_player_season_pitching.qualified_players", "operator": "equals", "values": ["1"]}. Lowest ERA/WHIP = order "asc".""", [
    ("Which qualified pitcher had the lowest ERA in 2025?", {
        "measures": ["gold_player_season_pitching.era"],
        "dimensions": ["gold_player_season_pitching.player_name"],
        "filters": [{"member": "gold_player_season_pitching.season", "operator": "equals", "values": ["2025"]},
                    {"member": "gold_player_season_pitching.qualified_players", "operator": "equals", "values": ["1"]}],
        "order": {"gold_player_season_pitching.era": "asc"}, "limit": 1}),
    ("How many strikeouts did Gerrit Cole record in 2025?", {
        "measures": ["gold_player_season_pitching.strikeouts"],
        "filters": [{"member": "gold_player_season_pitching.player_name", "operator": "contains", "values": ["Gerrit Cole"]},
                    {"member": "gold_player_season_pitching.season", "operator": "equals", "values": ["2025"]}]}),
])

_topic("team_season", {"gold_team_season": None}, """
gold_team_season: one row per team per REGULAR season.
- MEASURES: games, wins, losses, ties, runs_scored, runs_allowed, pythag_wins, home_wins, home_losses, away_wins, away_losses, one_run_wins, one_run_losses, interleague_wins, interleague_losses, day_wins, day_losses, night_wins, night_losses, shutouts_thrown, home_attendance, avg_home_attendance, and computed win_pct (0-1), runs_per_game, runs_allowed_per_game.
- DIMENSIONS stored per team-season: run_differential, division_rank (1 = first), games_back, pythag_win_pct, luck, league_name, division_name, abbreviation.
- league_name is "American League" or "National League". division_name is the full name, e.g. "American League East", "National League West". Division winner: division_rank equals "1"; last place: division_rank equals "5" (five teams per division).
- Games of a kind = wins + losses: "how many home games" needs home_wins AND home_losses; "most one-run games" needs one_run_wins AND one_run_losses.""", [
    ("Which team had the best run differential in 2025?", {
        "dimensions": ["gold_team_season.team_name", "gold_team_season.run_differential"],
        "filters": [{"member": "gold_team_season.season", "operator": "equals", "values": ["2025"]}],
        "order": {"gold_team_season.run_differential": "desc"}, "limit": 1}),
    ("What was the Dodgers' record in 2025?", {
        "measures": ["gold_team_season.wins", "gold_team_season.losses", "gold_team_season.win_pct"],
        "dimensions": ["gold_team_season.team_name"],
        "filters": [{"member": "gold_team_season.team_name", "operator": "contains", "values": ["Dodgers"]},
                    {"member": "gold_team_season.season", "operator": "equals", "values": ["2025"]}]}),
    ("List the American League East standings for 2025", {
        "measures": ["gold_team_season.wins", "gold_team_season.losses"],
        "dimensions": ["gold_team_season.team_name", "gold_team_season.division_rank", "gold_team_season.games_back"],
        "filters": [{"member": "gold_team_season.season", "operator": "equals", "values": ["2025"]},
                    {"member": "gold_team_season.division_name", "operator": "equals", "values": ["American League East"]}],
        "order": {"gold_team_season.division_rank": "asc"}}),
])

_topic("league_season", {"gold_league_season": None}, """
gold_league_season: one row per REGULAR season, MLB-wide.
- batting_avg, on_base_pct, slugging_pct, ops, strikeout_pct, walk_pct, era, whip, fip_constant are DIMENSIONS (one value per season).
- games, team_games, runs, at_bats, hits, home_runs, walks, strikeouts, outs_recorded, earned_runs are MEASURES; runs_per_team_game and home_runs_per_team_game are computed measures.""", [
    ("What was the league-wide ERA and batting average each season since 2020?", {
        "dimensions": ["gold_league_season.season", "gold_league_season.era", "gold_league_season.batting_avg"],
        "filters": [{"member": "gold_league_season.season", "operator": "gte", "values": ["2020"]}],
        "order": {"gold_league_season.season": "asc"}}),
])

_topic("games", {"gold_game_summary": None}, """
gold_game_summary: one row per FINAL game, every game type (regular season and postseason).
- game_type codes: "R" regular season; postseason is "F" (wild card), "D" (division series), "L" (LCS), "W" (World Series). game_type_desc holds the readable name.
- For games a team played on either side use {"or": [{"member": "gold_game_summary.home_team_name", "operator": "contains", "values": ["Braves"]}, {"member": "gold_game_summary.away_team_name", "operator": "contains", "values": ["Braves"]}]}.
- run_margin is the absolute run difference; winning_team_name / losing_team_name / winning_pitcher_name / losing_pitcher_name / save_pitcher_name are names.
- MEASURES: count (games), attendance, total_home_runs and total_away_runs (runs, not home runs), home_hits, away_hits, one_run_game_count, shutout_count, tie_count.
- game_date is a date: filter with inDateRange; show it by adding it to "dimensions".
- The cube also holds spring training: add game_type "R" for the regular season, ["F","D","L","W"] for the postseason.
- Shutouts / ties: shutout_count, tie_count. Total attendance: attendance. Runs by home teams: total_home_runs.""", [
    ("What was the score of every Braves game in April 2025?", {
        "dimensions": ["gold_game_summary.game_date", "gold_game_summary.score_line", "gold_game_summary.winning_team_name"],
        "filters": [{"or": [{"member": "gold_game_summary.home_team_name", "operator": "contains", "values": ["Braves"]},
                            {"member": "gold_game_summary.away_team_name", "operator": "contains", "values": ["Braves"]}]},
                    {"member": "gold_game_summary.game_date", "operator": "inDateRange", "values": ["2025-04-01", "2025-04-30"]}],
        "order": {"gold_game_summary.game_date": "asc"}}),
    ("How many one-run games were there in the 2025 regular season?", {
        "measures": ["gold_game_summary.one_run_game_count"],
        "filters": [{"member": "gold_game_summary.season", "operator": "equals", "values": ["2025"]},
                    {"member": "gold_game_summary.game_type", "operator": "equals", "values": ["R"]}]}),
])

_topic("matchup", {"gold_batter_pitcher_season": None, "gold_batter_pitcher_career": None}, """
Batter vs pitcher head-to-head. gold_batter_pitcher_season = one row per batter x pitcher x regular season; gold_batter_pitcher_career = the same pair across all seasons (use it when no season is named).
- Counts (plate_appearances, at_bats, hits, home_runs, strikeouts, walks, ...) AND rates (batting_avg, on_base_pct, slugging_pct, ops, strikeout_pct, whiff_pct, ...) are MEASURES here.
- Filter batter_name and pitcher_name with contains. Samples are small: when ranking pairs, add a plate_appearances gte filter (e.g. "20").
- Use ONE of the two cubes per query, never both.
- The BATTER named in the question goes in a batter_name filter; the PITCHER goes in a pitcher_name filter. "Which pitchers ... does <batter> ..." = pitcher_name in dimensions with a batter_name filter; "which batters ... against <pitcher>" = batter_name in dimensions with a pitcher_name filter.
- "At least N plate appearances" = {"member": "<cube>.plate_appearances", "operator": "gte", "values": ["N"]}.
- Handedness: batter_side "L"/"R" (the side the batter hit from), pitcher_hand "L"/"R".
- Double plays: gidp = times the batter grounded into a double play against that pitcher. "<pitcher> got <batter> to ground into a double play": pitcher_name = the pitcher, batter_name = the batter.""", [
    ("How has Aaron Judge done against Gerrit Cole in his career?", {
        "measures": ["gold_batter_pitcher_career.plate_appearances", "gold_batter_pitcher_career.hits",
                     "gold_batter_pitcher_career.home_runs", "gold_batter_pitcher_career.strikeouts",
                     "gold_batter_pitcher_career.batting_avg", "gold_batter_pitcher_career.ops"],
        "filters": [{"member": "gold_batter_pitcher_career.batter_name", "operator": "contains", "values": ["Aaron Judge"]},
                    {"member": "gold_batter_pitcher_career.pitcher_name", "operator": "contains", "values": ["Gerrit Cole"]}]}),
    ("Against which pitchers with at least 20 career plate appearances does Bryce Harper have the lowest batting average?", {
        "measures": ["gold_batter_pitcher_career.batting_avg", "gold_batter_pitcher_career.plate_appearances"],
        "dimensions": ["gold_batter_pitcher_career.pitcher_name"],
        "filters": [{"member": "gold_batter_pitcher_career.batter_name", "operator": "contains", "values": ["Bryce Harper"]},
                    {"member": "gold_batter_pitcher_career.plate_appearances", "operator": "gte", "values": ["20"]}],
        "order": {"gold_batter_pitcher_career.batting_avg": "asc"}, "limit": 10}),
    ("Which batters had the hardest average exit velocity against Hunter Greene in 2025?", {
        "measures": ["gold_batter_pitcher_season.avg_exit_velo", "gold_batter_pitcher_season.batted_ball_events"],
        "dimensions": ["gold_batter_pitcher_season.batter_name"],
        "filters": [{"member": "gold_batter_pitcher_season.pitcher_name", "operator": "contains", "values": ["Hunter Greene"]},
                    {"member": "gold_batter_pitcher_season.season", "operator": "equals", "values": ["2025"]}],
        "order": {"gold_batter_pitcher_season.avg_exit_velo": "desc"}, "limit": 10}),
])

_topic("umpires", {"gold_umpire_season": None}, """
gold_umpire_season: one row per home-plate umpire per regular season. missed_calls and net_favor_pitcher are DIMENSIONS (positive net_favor_pitcher = pitcher-friendly). Measures: games_behind_plate, called_strikes_outside_zone, missed_calls_favor_pitcher, missed_calls_favor_batter, challenges, overturned_challenges, upheld_challenges, and computed missed_call_rate, overturn_rate, called_strikes_outside_zone_per_game.""", [
    ("Which umpire had the highest missed call rate in 2025?", {
        "measures": ["gold_umpire_season.missed_call_rate"],
        "dimensions": ["gold_umpire_season.umpire_name"],
        "filters": [{"member": "gold_umpire_season.season", "operator": "equals", "values": ["2025"]}],
        "order": {"gold_umpire_season.missed_call_rate": "desc"}, "limit": 1}),
])

_topic("data_quality", {"gold_data_quality_summary": None}, """
gold_data_quality_summary: one row per dbt model -- latest pipeline run and test results. health is "red", "amber" or "green".
- model_layer is the layer ("gold", "silver", ...): "gold models" = model_layer equals "gold". last_run_at is when the model last ran; last_run_status its result.
- Tests: tests_total, tests_passed, tests_failed, tests_warned are measures.""", [
    ("Which models are unhealthy right now?", {
        "dimensions": ["gold_data_quality_summary.model_name", "gold_data_quality_summary.health",
                       "gold_data_quality_summary.last_run_status"],
        "filters": [{"member": "gold_data_quality_summary.health", "operator": "notEquals", "values": ["green"]}]}),
    ("When did each gold model last run and what was its status?", {
        "dimensions": ["gold_data_quality_summary.model_name", "gold_data_quality_summary.last_run_at",
                       "gold_data_quality_summary.last_run_status"],
        "filters": [{"member": "gold_data_quality_summary.model_layer", "operator": "equals", "values": ["gold"]}],
        "order": {"gold_data_quality_summary.model_name": "asc"}}),
])

_topic("draft", {"dim_draft": None, "dim_school": ["school_type", "school_name"]}, """
dim_draft: one row per draft pick. team_name, school_name and the location fields are already on it.
- Year is dim_draft.person_draft_year (a STRING: "2026"). pick_number is the overall pick. For a ROUND ("first round" -> "1", "first 5 rounds" -> lte "5") filter round_pick_number; the server moves it to the cube's round column (round_pick_number itself is the pick number within its round).
- Three location groups, never mix them: school_* = where the SCHOOL is; home_* = where the player is FROM; person_birth_* = birth record ("born in").
- State format: home_state is the full name ("California"); school_state and person_birth_state_province are two-letter codes ("CA").
- School type: dim_school.school_type, exactly "High School", "Junior College" or "University/College" (community college = "Junior College"). Only filter it when the question asks about the kind of school.
- Position is dim_draft.person_primary_position_name. Outfielders are stored as both "Outfielder" and "Outfield": filter equals ["Outfielder", "Outfield"].
- "How many players" -> distinct_players_drafted; "how many picks" -> count. "Drafted more than once": dim_draft.person_full_name in dimensions, dim_draft.count in measures, and the filter dim_draft.count gt "1".
- Reached the majors / made the MLB debut: {"member": "dim_draft.person_mlb_debut_date", "operator": "set"}. It is a DATE: never compare it to a year or a number. Years from draft to debut: dim_draft.years_to_mlb_debut.
- Default order for pick lists: dim_draft.pick_number asc.""", [
    ("Name, pick and school of junior college picks in 2026", {
        "dimensions": ["dim_draft.person_full_name", "dim_draft.pick_number", "dim_draft.school_name"],
        "filters": [{"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]},
                    {"member": "dim_school.school_type", "operator": "equals", "values": ["Junior College"]}],
        "order": {"dim_draft.pick_number": "asc"}}),
    ("Count of first round picks by position since 2010", {
        "measures": ["dim_draft.count"],
        "dimensions": ["dim_draft.person_primary_position_name"],
        "filters": [{"member": "dim_draft.round_pick_number", "operator": "equals", "values": ["1"]},
                    {"member": "dim_draft.person_draft_year", "operator": "gte", "values": ["2010"]}],
        "order": {"dim_draft.count": "desc"}}),
    ("How many junior college players were drafted in the first round of 2026?", {
        "measures": ["dim_draft.distinct_players_drafted"],
        "filters": [{"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]},
                    {"member": "dim_draft.round_pick_number", "operator": "equals", "values": ["1"]},
                    {"member": "dim_school.school_type", "operator": "equals", "values": ["Junior College"]}]}),
    ("How many players drafted since 2015 reached the majors?", {
        "measures": ["dim_draft.distinct_players_drafted"],
        "filters": [{"member": "dim_draft.person_draft_year", "operator": "gte", "values": ["2015"]},
                    {"member": "dim_draft.person_mlb_debut_date", "operator": "set"}]}),
])

_topic("player_games", {
    "dim_player_stats": None,
    "opponent_teams": ["division_name", "league_name"],
    "dim_teams": ["division_name", "league_name"],
    "dim_team_standings": ["is_interleague", "day_night"],
}, """
dim_player_stats: one row per player per game (regular season AND postseason). Use it for splits and anything inside a season: against an opponent, home/road, a month or date range, postseason, position played, fielding, and team totals of player stats.
- Stats are total_* MEASURES (total_batting_home_runs, total_batting_hits, total_pitching_strikeouts, total_fielding_errors, ...); total_batting_avg and total_fielding_pct are computed. count = games played; distinct_players = headcount. No ERA/WHIP/OPS here.
- opponent_team_name is the opponent (contains "Astros"); is_home equals "1" (home) / "0" (road); game_type_desc "Regular Season" vs postseason rounds (postseason: notEquals "Regular Season"); position_name values like "Shortstop", "Designated Hitter", "Outfielder"; is_division_game equals "1" for games against the player's own division.
- Opponent's division/league: opponent_teams.division_name / opponent_teams.league_name. The player's own team's division/league: dim_teams.division_name / dim_teams.league_name. Interleague: dim_team_standings.is_interleague equals "1".
- Dates: filter dim_player_stats.game_date with inDateRange. Month-by-month: "timeDimensions": [{"dimension": "dim_player_stats.game_date", "granularity": "month"}].
- A team's total ("how many home runs did the Dodgers hit"): filter team_name, no player_name dimension.
- Season totals and leaders: add game_type_desc equals "Regular Season" unless the question is about the postseason.
- League/division leaders: filter dim_teams.league_name ("American League"/"National League") or dim_teams.division_name.
- Team fielding ("errors did the Dodgers commit"): total_fielding_errors with a team_name filter, no player_name.
- A threshold inside ONE game ("in a game", "a game with 15 hits", "how many games did X hit more than 5 home runs"): filter the stat MEASURE (total_batting_home_runs gt "5") and put in "dimensions" only the name the question asks about (player_name, or team_name for "which teams"). Do NOT add game_date or a count: the server adds the game grain and counts the games itself.
- Combined for both teams in one game: no team_name and no player_name dimension.
- start_hour is the local start hour as a number 0-23 ("start_hour of 19" = equals "19"; "before 12" = lt "12"). "Which start_hour" or two hours compared: start_hour in "dimensions".
- position_name is the position played IN THAT GAME: "catchers", "shortstops", "second basemen" = a position_name filter ("Catcher", "Shortstop", "Second Base", "First Base", "Third Base", "Outfielder", "Designated Hitter").
- Player-games = count; distinct players = distinct_players; "most distinct positions" = distinct_positions with player_name in "dimensions".
- A pitcher's walks/hits/home runs ISSUED or ALLOWED are total_pitching_* measures, never total_batting_*. A team's earned runs or outs = total_pitching_earned_runs / total_pitching_outs_recorded with a team_name filter.
- Division values are full names ("American League East"). The player's own team's division = dim_teams.division_name; "against <division> opponents" = opponent_teams.division_name.
- Month-by-month or "which month": dimension dim_player_stats.game_month ("2025-04"); a per-game list: dim_player_stats.game_day ("2025-04-15").""", [
    ("Did Juan Soto have more RBI in games with a start_hour of 19 or a start_hour of 13 in 2025?", {
        "measures": ["dim_player_stats.total_batting_rbi"],
        "dimensions": ["dim_player_stats.start_hour"],
        "filters": [{"member": "dim_player_stats.player_name", "operator": "contains", "values": ["Juan Soto"]},
                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_player_stats.start_hour", "operator": "equals", "values": ["19", "13"]}]}),
    ("How many total RBI did AL Central hitters have combined against AL West opponents in 2025?", {
        "measures": ["dim_player_stats.total_batting_rbi"],
        "filters": [{"member": "dim_teams.division_name", "operator": "equals", "values": ["American League Central"]},
                    {"member": "opponent_teams.division_name", "operator": "equals", "values": ["American League West"]},
                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_player_stats.game_type_desc", "operator": "equals", "values": ["Regular Season"]}]}),
    ("How many errors did the Dodgers commit in the 2025 postseason?", {
        "measures": ["dim_player_stats.total_fielding_errors"],
        "filters": [{"member": "dim_player_stats.team_name", "operator": "contains", "values": ["Dodgers"]},
                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_player_stats.game_type_desc", "operator": "notEquals", "values": ["Regular Season"]}]}),
    ("How many games did the Braves hit more than 5 home runs in 2025?", {
        "measures": ["dim_player_stats.total_batting_home_runs"],
        "filters": [{"member": "dim_player_stats.team_name", "operator": "contains", "values": ["Braves"]},
                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_player_stats.game_type_desc", "operator": "equals", "values": ["Regular Season"]},
                    {"member": "dim_player_stats.total_batting_home_runs", "operator": "gt", "values": ["5"]}]}),
    ("How many hits did Corey Seager have against the Houston Astros in 2025?", {
        "measures": ["dim_player_stats.total_batting_hits"],
        "filters": [{"member": "dim_player_stats.player_name", "operator": "contains", "values": ["Corey Seager"]},
                    {"member": "dim_player_stats.opponent_team_name", "operator": "contains", "values": ["Astros"]},
                    {"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]}]}),
    ("Which team hit the most home runs in 2025?", {
        "measures": ["dim_player_stats.total_batting_home_runs"],
        "dimensions": ["dim_player_stats.team_name"],
        "filters": [{"member": "dim_player_stats.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_player_stats.game_type_desc", "operator": "equals", "values": ["Regular Season"]}],
        "order": {"dim_player_stats.total_batting_home_runs": "desc"}, "limit": 1}),
])

_topic("team_games", {
    "dim_team_standings": None,
    "dim_teams": ["division_name", "league_name"],
    "opponent_teams": ["division_name", "league_name"],
}, """
dim_team_standings: one row per team per completed game. Use it for team results inside a season: against an opponent, in a month or date range, series, doubleheaders, specific games.
- Totals: total_wins, total_losses, total_ties, win_pct, total_runs_scored, total_runs_allowed, run_differential, one_run_games, count (games). Never count rows filtered on result to get wins.
- opponent_team_name is the opponent (contains "Astros"); is_home "1"/"0"; day_night "day"/"night"; is_interleague "1"; double_header "Y"/"N"; team_score/opponent_score are per-game dimensions.
- Dates: filter game_date with inDateRange; show game_date by adding it to "dimensions".
- Division/league: dim_teams.division_name (full name, e.g. "National League West") or opponent_teams.division_name for the opponent's.
- Series: distinct_series = series played; series_won_count = series won; series_win_pct.
- "Losing record against" = win_pct lt "0.5"; "winning record" = win_pct gt "0.5" (win_pct is a measure, so it can be filtered). Cube can't compare two measures to each other (no "total_wins < total_losses").
- Games between two teams: team_name = one team, opponent_team_name = the other (never two team_name filters).
- Doubleheader games: double_header notEquals "N" ("Y" traditional, "S" split).
- Runs allowed against an opponent = total_runs_allowed with an opponent filter.""", [
    ("What was the Rangers' record against the Astros in 2025?", {
        "measures": ["dim_team_standings.total_wins", "dim_team_standings.total_losses"],
        "filters": [{"member": "dim_team_standings.team_name", "operator": "contains", "values": ["Rangers"]},
                    {"member": "dim_team_standings.opponent_team_name", "operator": "contains", "values": ["Astros"]},
                    {"member": "dim_team_standings.season", "operator": "equals", "values": ["2025"]}]}),
    ("Which teams did the Brewers have a losing record against in 2025?", {
        "measures": ["dim_team_standings.total_wins", "dim_team_standings.total_losses", "dim_team_standings.win_pct"],
        "dimensions": ["dim_team_standings.opponent_team_name"],
        "filters": [{"member": "dim_team_standings.team_name", "operator": "contains", "values": ["Brewers"]},
                    {"member": "dim_team_standings.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_team_standings.win_pct", "operator": "lt", "values": ["0.5"]}],
        "order": {"dim_team_standings.win_pct": "asc"}}),
    ("How many series did the Phillies win against the Braves in 2025?", {
        "measures": ["dim_team_standings.series_won_count", "dim_team_standings.distinct_series"],
        "filters": [{"member": "dim_team_standings.team_name", "operator": "contains", "values": ["Phillies"]},
                    {"member": "dim_team_standings.opponent_team_name", "operator": "contains", "values": ["Braves"]},
                    {"member": "dim_team_standings.season", "operator": "equals", "values": ["2025"]}]}),
])

_topic("standings_by_date", {"dim_team_standings_by_date": None}, """
dim_team_standings_by_date: one row per team per date with the running record AS OF that date.
- "As of / through / by <date>": the *_season_to_date measures (wins_season_to_date, losses_season_to_date, games_played_season_to_date, win_pct_season_to_date) with game_date filtered lte the date. No game_date dimension needed.
- total_wins / total_losses / total_games_played are DAILY figures: use them only to add up a date range ("wins in May").
- Always filter season. "Most recent / latest / as of the most recent date": the *_season_to_date measures with a season filter, dimension game_day, order {"<cube>.game_day": "desc"}, limit 1.
- order is ALWAYS a map of member -> "asc"/"desc", e.g. {"dim_team_standings_by_date.game_day": "desc"}.""", [
    ("What is the Dodgers' record to date as of the latest date in 2026?", {
        "measures": ["dim_team_standings_by_date.wins_season_to_date", "dim_team_standings_by_date.losses_season_to_date",
                     "dim_team_standings_by_date.win_pct_season_to_date"],
        "dimensions": ["dim_team_standings_by_date.game_day"],
        "filters": [{"member": "dim_team_standings_by_date.team_name", "operator": "contains", "values": ["Dodgers"]},
                    {"member": "dim_team_standings_by_date.season", "operator": "equals", "values": ["2026"]}],
        "order": {"dim_team_standings_by_date.game_day": "desc"}, "limit": 1}),
    ("What was the Yankees' record as of July 4, 2025?", {
        "measures": ["dim_team_standings_by_date.wins_season_to_date", "dim_team_standings_by_date.losses_season_to_date"],
        "filters": [{"member": "dim_team_standings_by_date.team_name", "operator": "contains", "values": ["Yankees"]},
                    {"member": "dim_team_standings_by_date.season", "operator": "equals", "values": ["2025"]},
                    {"member": "dim_team_standings_by_date.game_date", "operator": "lte", "values": ["2025-07-04"]}]}),
])

_topic("arsenal", {"mart_pitcher_arsenal": None}, """
mart_pitcher_arsenal: one row per pitcher per pitch type per REGULAR season -- pitch mix, velocity, movement, spin and results by pitch.
- Pick the pitch with pitch_type_code: FF four-seam, SI sinker, FC cutter, SL slider, ST sweeper, CU curveball, KC knuckle curve, CH changeup, FS splitter, SV slurve. pitch_type_description is the readable name. pitch_category is "Fastball", "Breaking", "Offspeed" or "Other".
- Measures: total_thrown (pitches of that type), swings, whiffs, chases, strikes, in_zone, avg_velo, max_velo, min_velo, avg_spin_rate, avg_ivb (induced vertical break), avg_h_break, avg_v_break, avg_extension, and rates whiff_pct, chase_pct, zone_pct, strike_pct (0-1).
- usage_pct is a DIMENSION (share of the pitcher's pitches that season): show it only with pitcher_name and pitch type, never sum it.
- All *_pct values are fractions 0-1: "more than 40 percent" = gt "0.4".
- Leaderboards across pitchers: add a minimum sample, e.g. total_thrown gte "100" (or the number the question gives).
- season is a NUMBER: a range of seasons is gte/lte filters.""", [
    ("What pitches did Paul Skenes throw in 2025 and how often did he use each one?", {
        "measures": ["mart_pitcher_arsenal.total_thrown"],
        "dimensions": ["mart_pitcher_arsenal.pitch_type_description", "mart_pitcher_arsenal.usage_pct"],
        "filters": [{"member": "mart_pitcher_arsenal.pitcher_name", "operator": "contains", "values": ["Paul Skenes"]},
                    {"member": "mart_pitcher_arsenal.season", "operator": "equals", "values": ["2025"]}],
        "order": {"mart_pitcher_arsenal.total_thrown": "desc"}}),
    ("Which pitcher had the highest whiff rate on his slider in 2025 with at least 300 sliders thrown?", {
        "measures": ["mart_pitcher_arsenal.whiff_pct", "mart_pitcher_arsenal.total_thrown"],
        "dimensions": ["mart_pitcher_arsenal.pitcher_name"],
        "filters": [{"member": "mart_pitcher_arsenal.season", "operator": "equals", "values": ["2025"]},
                    {"member": "mart_pitcher_arsenal.pitch_type_code", "operator": "equals", "values": ["SL"]},
                    {"member": "mart_pitcher_arsenal.total_thrown", "operator": "gte", "values": ["300"]}],
        "order": {"mart_pitcher_arsenal.whiff_pct": "desc"}, "limit": 1}),
    ("What was Emmanuel Clase's average cutter velocity each season since 2022?", {
        "measures": ["mart_pitcher_arsenal.avg_velo"],
        "dimensions": ["mart_pitcher_arsenal.season"],
        "filters": [{"member": "mart_pitcher_arsenal.pitcher_name", "operator": "contains", "values": ["Emmanuel Clase"]},
                    {"member": "mart_pitcher_arsenal.pitch_type_code", "operator": "equals", "values": ["FC"]},
                    {"member": "mart_pitcher_arsenal.season", "operator": "gte", "values": ["2022"]}],
        "order": {"mart_pitcher_arsenal.season": "asc"}}),
])

_topic("awards", {"dim_award_recipient": None}, """
dim_award_recipient: one row per player per award per season. award_name values vary ("AL MVP", "NL Cy Young", ...): filter award_name with contains ("MVP", "Cy Young", "Gold Glove", "Silver Slugger", "Rookie of the Year"). distinct_players counts players.""", [
    ("Who won the Cy Young awards in 2024?", {
        "dimensions": ["dim_award_recipient.player_name", "dim_award_recipient.award_name"],
        "filters": [{"member": "dim_award_recipient.award_name", "operator": "contains", "values": ["Cy Young"]},
                    {"member": "dim_award_recipient.season", "operator": "equals", "values": ["2024"]}]}),
])

_topic("people", {
    "dim_person": None,
    "dim_player": ["full_name", "jersey_number", "position_name", "status_description", "is_current", "level",
                   "affiliate_team_name", "effective_season", "count", "distinct_players"],
    "dim_teams": ["team_name", "season", "level", "league_name", "division_name", "parent_org_name"],
}, """
People and rosters. dim_person: one row per person (players, coaches, managers) with is_player / is_coach / is_manager flags ("1"/"0"), birth_date, mlb_debut_date.
dim_player: one row per player VERSION -- add is_current equals "1" for current data. level is "MLB", "AAA", "AA", "High-A", "Single-A" or "Rookie". Team via dim_teams.team_name.
- Roles ALWAYS come from the flags, never from a date: "coaches" = is_coach equals "1"; "managers" = is_manager equals "1"; "players" = is_player equals "1".
- "Coaches or managers" = {"or": [is_coach equals "1", is_manager equals "1"]}. "Players who became coaches" = is_player equals "1" AND the coach flag.
- "Since <year>" for players = mlb_debut_date afterOrOnDate "<year>-01-01".""", [
    ("How many coaches are in the data?", {
        "measures": ["dim_person.count"],
        "filters": [{"member": "dim_person.is_coach", "operator": "equals", "values": ["1"]}]}),
    ("How many players who debuted since 1990 became coaches or managers?", {
        "measures": ["dim_person.count"],
        "filters": [{"member": "dim_person.is_player", "operator": "equals", "values": ["1"]},
                    {"or": [{"member": "dim_person.is_coach", "operator": "equals", "values": ["1"]},
                            {"member": "dim_person.is_manager", "operator": "equals", "values": ["1"]}]},
                    {"member": "dim_person.mlb_debut_date", "operator": "afterOrOnDate", "values": ["1990-01-01"]}]}),
])


# ============================================================================
# ROUTER
# ============================================================================

def _rx(*words: str) -> re.Pattern:
    return re.compile("|".join(words), re.IGNORECASE)


R_DRAFT = _rx(r"\bdraft", r"\bpicks?\b.*\b(round|school|college|juco)\b", r"\b(round|juco|junior college)\b.*\bpicks?\b",
              r"\bpicked\b.*\bround\b")
R_AWARD = _rx(r"\bawards?\b", r"\bmvp\b", r"\bcy young\b", r"\bgold glove", r"\bsilver slugger", r"\brookie of the year\b",
              r"\bmanager of the year\b", r"\bhank aaron award\b", r"\broberto clemente\b", r"\breliever of the year\b")
R_QUALITY = _rx(r"\bdata quality\b", r"\bpipeline\b", r"\bdbt\b", r"\btests? (failed|failing|passed)\b",
                r"\bmodel(s)? (health|run|failed|failing)\b", r"\bunhealthy\b", r"\bhealth (flag|status)\b",
                r"\b(gold|silver|bronze|staging|mart) models?\b", r"\bmodels?\b.*\b(last ran|last run|run status|status|tests?)\b",
                r"\blast run\b")
# Left/right splits live on the batter-vs-pitcher cubes (batter_side, pitcher_hand)
R_HANDEDNESS = _rx(r"\bbatting (left|right)[- ]handed\b", r"\b(left|right)[- ]handed (batters?|hitters?|pitchers?)\b",
                   r"\bfrom (each|both) sides?\b", r"\b(lefties|righties)\b")
# Pitch-type vocabulary -> mart_pitcher_arsenal
R_ARSENAL = _rx(r"\b(four|4|two|2)[- ]seam", r"\bsliders?\b", r"\bsweepers?\b", r"\bchange-?ups?\b", r"\bcurve ?balls?\b",
                r"\bknuckle[- ]?curves?\b", r"\bsplitters?\b", r"\bsplit-finger", r"\bsinkers?\b", r"\bcutters?\b",
                r"\bslurves?\b", r"\bpitch (types?|mix|usage|arsenal)\b", r"\barsenal\b", r"\beach (of his )?pitch(es)?\b",
                r"\busage (rate|percentage|pct|%)\b", r"\binduced vertical break\b", r"\bivb\b", r"\bextension\b",
                r"\bbreaking (ball|balls|pitches|category)\b", r"\boff-?speed\b", r"\bspin direction\b",
                r"\bfastest pitch\b", r"\bfastball (velo|velocity|usage|spin)", r"\bpitches did\b")
R_UMPIRE = _rx(r"\bumpires?\b", r"\bumps?\b", r"\bmissed calls?\b", r"\bbehind the plate\b")
R_LEAGUE = _rx(r"\bleague[- ]wide\b", r"\bleague average\b", r"\bmlb[- ]wide\b", r"\bacross (mlb|the league|baseball)\b",
               r"\bfip constant\b", r"\bleague (era|batting average|ops|obp|whip|slugging)\b",
               r"\b(era|batting average|ops) (for|of|across) (the )?(league|mlb)\b")
# "faced" alone is NOT a matchup signal: "Which pitcher faced the most batters" is
# a season pitching stat. It only counts together with a named player (below).
R_MATCHUP = _rx(r"\bmatch-?ups?\b", r"\bhead[- ]to[- ]head\b.*\bpitcher\b", r"\bbatter(s)? (vs\.?|versus|against) pitcher",
                r"\bcareer (numbers |stats )?(against|vs\.?|versus)\b", r"\boff (of )?(pitcher )?[A-Z]",
                r"\bbatter[- ]pitcher\b", r"\bpitcher[- ]batter\b",
                r"\b(a |one |a single |single )(pitcher|batter|hitter)\b(?! (in|per|for) (a|one|each) (game|season))")
# A named player + a head-to-head verb: "Cole struck out Devers", "pitches Judge saw
# from Cole", "which pitcher struck out Judge the most", "when did Trout first face X".
R_MATCHUP_VERB = _rx(r"\bstr(uck|ike|ikes) out\b", r"\bfaced?\b", r"\bfacing\b", r"\bseen from\b", r"\bsaw from\b",
                     r"\bwalked\b", r"\bretired\b", r"\ballowed\b.*\bto [A-Z]", r"\bheld [A-Z]",
                     # "has Kershaw gotten Goldschmidt to ground into a double play", "induced"
                     r"\b(gotten|got|get|gets|made|induced?|induces)\b [A-Z][a-z]+.*\bto (ground|hit|pop|fly|line|strike)\b",
                     r"\bground(ed|s)? into (a )?double plays?\b", r"\bgidp\b")
R_MATCHUP_OTHER_SIDE = _rx(r"\b(which|what|who)\b.*\b(pitchers?|batters?|hitters?)\b", r"\bpitchers?\b.*\bto [A-Z]")
R_AS_OF = _rx(r"\bas of\b", r"\bseason[- ]to[- ]date\b", r"\bcumulative\b",
              r"\b(by|through|thru) (jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.? \d{1,2}\b",
              r"\bon (jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.? \d{1,2}\b.*\brecord\b",
              r"\bstandings on\b")
R_GAME_LEVEL = _rx(r"\bscore of\b", r"\bfinal score\b", r"\bscores\b", r"\bwinning pitcher\b", r"\blosing pitcher\b",
                   r"\battendance at\b", r"\bweather\b", r"\btemperature\b", r"\bvenue\b", r"\bballpark\b", r"\bstadium\b",
                   r"\bgame (duration|length)\b", r"\blongest games?\b", r"\bshortest games?\b", r"\bwalk-?offs?\b",
                   r"\bone-run games?\b(?!.*\brecord\b)", r"\bshutouts?\b(?=.*\bgames?\b)", r"\bworld series games?\b",
                   r"\bplayoff games\b", r"\bpostseason games\b", r"\bopening day\b", r"\bhome-plate umpire\b",
                   r"\bwhich games?\b", r"\blist (every|all|each) games?\b(?!.*\b[A-Z][a-z]+ [A-Z])",
                   # "Which 2025 regular season games had the largest run margin", "which 2026 game had ..."
                   r"\b(which|what) (\d{4} )?((regular[- ]season|postseason|playoff|world series|spring training) )?games?\b"
                   r"(?! did\b)",
                   r"\brun margin\b", r"\bshutouts?\b", r"\bended in a tie\b", r"\btie(d|s)? games?\b",
                   r"\bgames (were|was) played\b", r"\b(total )?attendance (for|of|at|in) the\b",
                   r"\bmost combined (hits|runs)\b", r"\b(home|away|visiting|road) teams?\b")
R_SPLIT = _rx(r"\bagainst (the )?(" + "|".join(re.escape(k) for k in MLB_TEAMS) + r")\b",
              r"\bagainst\b.*\b(opponents?|teams?|division|rivals|lefties|righties)\b", r"\bvs\.? (the )?[A-Z]", r"\bversus\b",
              r"\bhome games?\b", r"\broad games?\b", r"\baway games?\b", r"\bat home\b", r"\bon the road\b",
              r"\b(in|during|for) (january|february|march|april|may|june|july|august|september|october|november|december)\b",
              r"\bmonth[- ]by[- ]month\b", r"\bby month\b", r"\beach month\b", r"\bevery game\b", r"\beach game\b",
              r"\bper game\b(?!.*\baverage\b)", r"\bpostseason\b", r"\bplayoffs?\b", r"\bworld series\b",
              r"\bdivision series\b", r"\bwild card\b", r"\bstart(ing)? (time|hour)\b", r"\bbefore \d{1,2} ?(pm|am)\b",
              r"\bafter \d{1,2} ?(pm|am)\b", r"\bday games?\b", r"\bnight games?\b", r"\binterleague\b",
              r"\bdivision (games|rivals|opponents)\b", r"\bown division\b", r"\bat (first|second|third) base\b",
              r"\bat (shortstop|catcher|short)\b", r"\b(in|at|as a|as the) (left|center|right) field(er)?\b",
              r"\bas (a |the )?(designated hitter|dh|catcher|shortstop|pitcher)\b", r"\bpositions? did\b",
              r"\bbetween (jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)", r"\bseries\b", r"\bdoubleheaders?\b",
              r"\b\d{4}-\d{2}-\d{2}\b", r"\bsince (jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)",
              r"\bbeat\b", r"\blost to\b", r"\blose to\b", r"\blosses to\b", r"\bbeaten by\b", r"\bswept\b",
              r"\bopponents?\b",
              r"\bstart[_ ]?(hour|time)s?\b", r"\bmonths?\b", r"\beach other\b")
R_FIELDING = _rx(r"\bputouts?\b", r"\bassists?\b", r"\bfielding\b", r"\berrors?\b", r"\bchances\b")
R_PITCHING = _rx(r"\bera\b", r"\bwhip\b", r"\bfip\b", r"\binnings?\b", r"\bsaves?\b", r"\bpitch(er|ers|ing|ed)\b",
                 r"\bstarters?\b", r"\brelievers?\b", r"\bk/9\b", r"\bk per 9\b", r"\bstrikeouts? per\b",
                 r"\bearned runs?\b", r"\ballow(ed|s)?\b", r"\bgave up\b", r"\bissued?\b", r"\bouts recorded\b",
                 r"\bcsw\b", r"\bspin rate\b", r"\bvelo(city)?\b(?!.*\bexit\b)", r"\bwins?\b.*\bpitcher\b",
                 r"\bstrikeouts? did [A-Z][\w.]+ [A-Z][\w.]+ (record|have|throw|get|strike)",
                 r"\bstrikeouts? did .* record\b", r"\bstruck out the most\b", r"\bno-?hitters?\b", r"\bquality starts?\b",
                 r"\bstrike (pct|percentage|%|rate)\b", r"\bzone (pct|percentage|%|rate)\b", r"\bfirst[- ]pitch strike",
                 r"\bhit the most batters\b", r"\bhit batters?\b", r"\bbatters faced\b", r"\bfaced the most batters\b")
R_BATTING = _rx(r"\bhome runs?\b(?!.*\ballow)", r"\bhomers?\b", r"\bbatting\b", r"\bbatting average\b", r"\bops\b", r"\bobp\b",
                r"\bon-base\b", r"\bslugging\b", r"\brbis?\b", r"\bruns batted in\b", r"\bhits\b(?!.*\ballow)", r"\bdoubles\b",
                r"\btriples\b", r"\bstolen bases?\b", r"\bsteals?\b", r"\bat-?bats?\b", r"\bplate appearances\b",
                r"\bwalks\b(?!.*\b(issue|allow))", r"\bbabip\b", r"\bbarrels?\b", r"\bexit velo", r"\bhard-?hit\b",
                r"\blaunch angle\b", r"\bops\+", r"\bisolated power\b", r"\bhitters?\b", r"\bbatters?\b",
                r"\bstrike(s)? out at the plate\b", r"\bstruck out\b(?!.*\bthe most\b)")
R_TEAM_RECORD = _rx(r"\brecord\b", r"\bstandings?\b", r"\bwins\b", r"\blosses\b", r"\bwin(ning)? (pct|percentage|%)\b",
                    r"\bwon\b", r"\blost\b", r"\bdivision (title|winner|winners|leader|rank|champion)", r"\bgames back\b",
                    r"\brun differential\b", r"\bpythag", r"\bruns scored\b", r"\bruns allowed\b", r"\battendance\b",
                    r"\bluck\b", r"\bfinished (first|last|second)\b", r"\bplace\b", r"\bone-run record\b",
                    r"\bruns did the\b.*\b(allow|score)\b", r"\bshutouts?\b", r"\bties\b")
R_TEAM_WORD = _rx(r"\bteams?\b", r"\bfranchises?\b", r"\bclubs?\b", r"\bdivision\b", r"\bleague\b")
R_PLAYER_WORD = _rx(r"\bplayers?\b", r"\bwho\b", r"\bleaders?\b", r"\bleague leader", r"\bqualified\b", r"\bhitters?\b",
                    r"\bbatters?\b", r"\bpitchers?\b", r"\bcatchers?\b", r"\bshortstops?\b", r"\boutfielders?\b")
R_LEAGUE_OR_DIVISION = _rx(r"\b(american|national) league\b", r"\b(al|nl)\b", r"\bdivision\b")
R_HEADCOUNT = _rx(r"\bhow many (distinct |different |unique )?players\b", r"\bplayers? (appeared|used)\b")
R_TEAM_GOLD_SPLIT = _rx(r"\bat home\b", r"\bhome (games?|record|wins?|losses)\b", r"\bon the road\b",
                        r"\b(road|away) (games?|record|wins?|losses)\b", r"\bday games?\b", r"\bnight games?\b",
                        r"\binterleague\b", r"\bone-run\b")
R_PEOPLE = _rx(r"\bcoach(es)?\b", r"\bmanagers?\b", r"\bborn\b", r"\bbirth", r"\bdebut", r"\bjersey\b", r"\brosters?\b",
               r"\bminor leagu", r"\baffiliate", r"\btriple-a\b", r"\baaa\b", r"\bdouble-a\b", r"\bprospects?\b",
               r"\bactive (\w+ )?players\b", r"\bdied\b", r"\bdeath\b")
# A threshold reached inside ONE game ("in a game", "a game with 15 hits",
# "how many games did the Braves hit more than 5 home runs").
R_PER_GAME = _rx(r"\bin (a|one|a single) game\b", r"\ba game with\b", r"\bmultiple games\b",
                 r"\bgames? (with|where) (at least|more than|over|\d)", r"\bin (which|how many) (\d{4} )?games\b",
                 r"\bwhich (\d{4} )?games\b.*\b(more than|at least|or more|over)\b",
                 r"\bhow many games did\b.*\b(more than|at least|or more|over)\b")
R_PER_GAME_PLAYER_STAT = _rx(r"\bhome runs?\b", r"\bhomers?\b", r"\bstrikeouts?\b", r"\bstruck out\b", r"\btriples?\b",
                             r"\bdoubles?\b", r"\bwalks\b", r"\berrors?\b", r"\bassists?\b", r"\bputouts?\b",
                             r"\bstolen bases?\b", r"\bsteals?\b", r"\brbis?\b")
R_GAMES_LIST = _rx(r"\b(in )?which (\d{4} )?games\b", r"\blist (the |all |every )?games\b", r"\bwhat games\b")
R_HOME_AWAY_TEAM = _rx(r"\b(home|away|visiting|road) teams?\b")

# start_hour is only on the game-level cubes (dim_player_stats, dim_team_standings).
# "start_hour" was missed by R_SPLIT's "start hour" pattern, so these went to the
# gold season cubes and the start_hour part of the question was silently dropped.
R_START_HOUR = _rx(r"\bstart[_ ]?(hour|time)s?\b", r"\bstarting at\b")
# Fielding positions as a GROUP of players ("catchers", "second basemen"). position_name
# exists only on dim_player_stats rows, so these must never go to the gold/league cubes.
R_POSITION_GROUP = re.compile(r"\b(catchers?|shortstops?|(first|second|third)[- ]base(man|men)?|outfielders?|"
                              r"designated hitters?|DHs?)\b", re.IGNORECASE)
# Counts of rows in the game-level table, and position counts.
R_PLAYER_GAMES = _rx(r"\bplayer[- ]games?\b", r"\bdistinct positions\b", r"\bmost positions\b",
                     r"\bpositions? (did|has|have|played)\b",
                     # "Which position had the highest combined batting average" went to the per-player cube
                     r"\b(which|what|each|every|by) positions?\b")
# Team pitching totals that gold_team_season doesn't have (earned runs, outs).
R_STAFF_STAT = _rx(r"\bearned runs?\b", r"\b(pitching )?outs\b", r"\bpitching staff\b", r"\bstaff\b")
R_EACH_OTHER = _rx(r"\b(against|versus|vs\.?) each other\b", r"\bagainst one another\b")
R_MONTH_BREAKDOWN = _rx(r"\bwhich month\b", r"\bby month\b", r"\beach month\b", r"\bmonth[- ]by[- ]month\b",
                        r"\bper month\b", r"\bmonthly\b")
# "Most players with at least 20 home runs": a count of players over a threshold
# (two aggregation levels) -- answered by a fixed query + Python rollup.
R_PLAYERS_WITH = re.compile(
    r"\bplayers? with (?:(at least|more than|over|\d+\+)\s*)?(\d+)?\s*\+?\s*"
    r"(home runs?|homers|hrs?|stolen bases|steals|rbis?|hits|doubles|triples|walks)\b", re.IGNORECASE)


@dataclass
class Route:
    topic: str
    reason: str
    persons: List[str] = field(default_factory=list)
    teams: List[str] = field(default_factory=list)


def route_question(question: str) -> Route:
    q = question
    persons = person_names_in(q)
    teams = teams_in(q)

    def r(topic: str, reason: str) -> Route:
        return Route(topic, reason, persons, teams)

    if R_QUALITY.search(q):
        return r("data_quality", "data-quality vocabulary")
    if R_DRAFT.search(q):
        return r("draft", "draft vocabulary")
    if R_AWARD.search(q):
        return r("awards", "award vocabulary")
    if R_UMPIRE.search(q):
        return r("umpires", "umpire vocabulary")
    # These must come before the league-wide and gold checks: "across MLB",
    # "catchers" or "start_hour" sent questions to cubes that can't answer them.
    stat_any = bool(R_PITCHING.search(q) or R_BATTING.search(q) or R_FIELDING.search(q))
    if R_PLAYERS_WITH.search(q):
        return r("player_games", "count of players over a stat threshold")
    if R_HEADCOUNT.search(q) and (teams or R_TEAM_WORD.search(q)):
        return r("player_games", "player headcount for a team")
    if R_PLAYER_GAMES.search(q):
        return r("player_games", "player-games / positions played")
    if R_POSITION_GROUP.search(q) and stat_any:
        return r("player_games", "stat for a fielding position (position_name is only on player game rows)")
    if R_START_HOUR.search(q):
        if stat_any or persons or not R_TEAM_RECORD.search(q):
            return r("player_games", "start_hour split (game-level player stats)")
        return r("team_games", "start_hour split (game-level team results)")
    if teams and R_STAFF_STAT.search(q) and not R_AS_OF.search(q):
        return r("player_games", "team pitching total (earned runs / outs are on player game rows)")
    if R_LEAGUE.search(q):
        return r("league_season", "league-wide vocabulary")
    if R_ARSENAL.search(q) and not re.search(r"\b(batters?|hitters?)\b", q, re.I):
        return r("arsenal", "pitch-type / arsenal vocabulary")
    if R_MATCHUP.search(q) or (persons and not teams and re.search(r"\b(against|off|vs\.?|versus|facing|faced)\b", q, re.I)
                               and re.search(r"\b(pitchers?|batters?|hitters?)\b", q, re.I)) \
            or (persons and R_HANDEDNESS.search(q)):
        return r("matchup", "batter-vs-pitcher matchup (named player + pitchers/batters + against/off)")
    # "How many times has Cole struck out Devers", "pitches Judge has seen from Cole",
    # "Which pitcher struck out Judge the most", "When did Trout first face Verlander":
    # these went to the gold season cubes and filtered last_team_name = 'Rafael Devers'.
    if persons and not teams and R_MATCHUP_VERB.search(q) and (len(persons) >= 2 or R_MATCHUP_OTHER_SIDE.search(q)):
        return r("matchup", "batter-vs-pitcher matchup (named player + struck out / faced / allowed to)")
    if (len(persons) >= 2 and re.search(r"\b(against|vs\.?|versus|off)\b", q, re.I)
                               and not teams and not R_SPLIT.search(re.sub(r"\b(against|vs\.?|versus)\b", "", q, flags=re.I))):
        return r("matchup", "batter-vs-pitcher matchup")
    if R_AS_OF.search(q):
        return r("standings_by_date", "as-of-date standings")
    if R_PER_GAME.search(q):
        # gold_game_summary has per-game hits/runs per side; anything else
        # (home runs, strikeouts, errors, a team's own total) is summed per
        # game from dim_player_stats.
        if R_HOME_AWAY_TEAM.search(q) and not R_PER_GAME_PLAYER_STAT.search(q):
            return r("games", "per-game threshold on a home/away side (gold_game_summary)")
        if R_PER_GAME_PLAYER_STAT.search(q) or persons or teams or R_TEAM_WORD.search(q) \
                or R_PLAYER_WORD.search(q):
            return r("player_games", "per-game threshold (summed per game from player game stats)")
        return r("games", "per-game threshold (gold_game_summary)")
    team_record = bool(R_TEAM_RECORD.search(q))
    about_players = bool(persons) or bool(R_PLAYER_WORD.search(q))
    about_teams = bool(teams) or bool(R_TEAM_WORD.search(q))
    if R_GAME_LEVEL.search(q) and not persons and not (about_teams and team_record):
        return r("games", "game-level details (scores, pitchers of record, venue, ...)")
    if R_HEADCOUNT.search(q) and about_teams:
        return r("player_games", "player headcount for a team")

    split = bool(R_SPLIT.search(q)) or bool(teams and re.search(r"\b(against|vs\.?|versus|facing|off)\b", q, re.I)
                                            and (persons or R_PLAYER_WORD.search(q) or len(teams) >= 2
                                                 or R_TEAM_RECORD.search(q)))
    # home/road, day/night, interleague and one-run records are columns on gold_team_season
    team_split = bool(R_SPLIT.search(R_TEAM_GOLD_SPLIT.sub(" ", q))) or bool(
        teams and re.search(r"\b(against|vs\.?|versus|beat|lost to)\b", q, re.I) and (len(teams) >= 2 or team_record))
    pitching = len(R_PITCHING.findall(q))
    batting = len(R_BATTING.findall(q))
    fielding = bool(R_FIELDING.search(q))
    stat_words = pitching + batting

    # Player-level stats
    # Fielding stats (errors, assists, putouts) exist only on dim_player_stats,
    # for players AND team totals -- never on the team cubes.
    if about_players or (stat_words and not team_record) or fielding:
        if R_PEOPLE.search(q) and not stat_words and not fielding:
            return r("people", "people/roster vocabulary")
        if persons and not stat_words and re.search(
                r"\b(team|club)\b|\bplay(s|ed)? for\b|\bfinish(ed)?\b.*\bseason\b", q, re.I):
            return r("player_batting", "which team a player played for / finished with (last_team_name)")
        if split or fielding:
            return r("player_games", "player stats inside a season (split, opponent, dates, postseason, fielding)")
        if stat_words and R_LEAGUE_OR_DIVISION.search(q):
            return r("player_games", "player stats filtered by league/division (not on the gold player cubes)")
        if about_teams and not persons and stat_words and not re.search(
                r"\b(which|what) (\w+ )?(player|hitter|batter|pitcher|starter|reliever)s?\b|\bwho\b", q, re.I):
            return r("player_games", "team total of a player stat")
        if pitching > batting:
            return r("player_pitching", "player season pitching (gold)")
        if stat_words:
            return r("player_batting", "player season batting (gold)")

    # Team-level
    if about_teams or team_record:
        if stat_words and not team_record:
            return r("player_games", "team total of a player stat")
        if team_split:
            return r("team_games", "team results inside a season (opponent, dates, series)")
        return r("team_season", "team season record (gold)")

    if R_PEOPLE.search(q):
        return r("people", "people/roster vocabulary")
    if R_GAME_LEVEL.search(q):
        return r("games", "game-level details")
    return r("player_batting", "default (no strong signal)")


# ============================================================================
# SAVED EXAMPLES (verified question -> query pairs, used as few-shots/cache)
# ============================================================================

_examples_lock = threading.Lock()


def _norm_q(q: str) -> str:
    return " ".join(re.sub(r"[^\w\s]", " ", strip_accents(q.lower())).split())


def load_examples() -> List[dict]:
    try:
        with open(EXAMPLES_FILE, encoding="utf-8") as fh:
            data = json.load(fh)
        return [e for e in data.get("examples", []) if e.get("question") and isinstance(e.get("query"), dict)]
    except FileNotFoundError:
        return []
    except Exception as e:
        logger.error(f"Could not read {EXAMPLES_FILE}: {e}")
        return []


def save_example(question: str, topic: str, query: dict) -> bool:
    with _examples_lock:
        examples = load_examples()
        if any(_norm_q(e["question"]) == _norm_q(question) for e in examples):
            return False
        examples.append({"question": question, "topic": topic, "query": query,
                         "saved_at": datetime.now().isoformat(timespec="seconds")})
        os.makedirs(os.path.dirname(EXAMPLES_FILE) or ".", exist_ok=True)
        with open(EXAMPLES_FILE, "w", encoding="utf-8") as fh:
            json.dump({"examples": examples}, fh, indent=2, ensure_ascii=False)
    return True


def similar_examples(question: str, topic: str, k: int = 2, min_ratio: float = 0.55) -> List[Tuple[float, dict]]:
    nq = _norm_q(question)
    scored = []
    for e in load_examples():
        if e.get("topic") and e["topic"] != topic:
            continue
        ratio = difflib.SequenceMatcher(None, nq, _norm_q(e["question"])).ratio()
        if ratio >= min_ratio:
            scored.append((ratio, e))
    scored.sort(key=lambda x: x[0], reverse=True)
    return scored[:k]


# ============================================================================
# PROMPT
# ============================================================================

def topic_schema_text(catalog: Catalog, topic: Topic) -> str:
    return catalog.schema_text(topic.cubes)


R_CLOCK = re.compile(r"\b(after|before|by|at|from|until)\s+(\d{1,2})(?::(\d{2}))?\s*(a\.?m\.?|p\.?m\.?)", re.IGNORECASE)
R_PERCENT = re.compile(r"\b(\d+(?:\.\d+)?)\s*(percent|%|pct)", re.IGNORECASE)


def question_hints(question: str) -> str:
    """Deterministic conversions the small model tends to get wrong."""
    hints = []
    for m in R_CLOCK.finditer(question):
        h = int(m.group(2)) % 12 + (12 if m.group(4).lower().startswith("p") else 0)
        word = m.group(1).lower()
        if word in ("after", "from"):
            hints.append(f'"{m.group(0)}" = start hour {h} or later on a 24-hour clock (a {m.group(2)}:10 '
                         f'{m.group(4)} start counts): use gte with hour {h}, not gt.')
        elif word in ("before", "until", "by"):
            hints.append(f'"{m.group(0)}" = start hour earlier than {h} on a 24-hour clock: use lt with hour {h}.')
        else:
            hints.append(f'"{m.group(0)}" = hour {h} on a 24-hour clock.')
    for m in R_PERCENT.finditer(question):
        v = float(m.group(1))
        if 1 < v <= 100:
            hints.append(f'"{m.group(0)}": rates/percentages are stored as fractions, so use "{v / 100:g}".')
    return ("\nNOTES FOR THIS QUESTION\n- " + "\n- ".join(hints)) if hints else ""


def build_prompt(catalog: Catalog, question: str, topic: Topic, error_hint: str = "") -> str:
    shots = [(q, x) for q, x in topic.examples]
    for _, e in similar_examples(question, topic.name):
        shots.insert(0, (e["question"], e["query"]))
    shot_text = "\n\n".join(f"Question: {q}\n{json.dumps(x)}" for q, x in shots[:6])
    # The prompt ends inside a ```json block on an open brace: these models
    # are completion models, and a concrete continuation point gets a far
    # more reliable answer than a bare instruction (see extract_json_object).
    return f"""{GENERAL_RULES}

TOPIC NOTES
{topic.notes}

CUBES{topic_schema_text(catalog, topic)}

EXAMPLES
{shot_text}

Question: {question}{question_hints(question)}{error_hint}
Return only the JSON object.

```json
{{"""


# ============================================================================
# LLM
# ============================================================================

class LLMError(RuntimeError):
    pass


_UNREACHABLE_RE = re.compile(r"unreachable|connection refused|actively refused|ConnectError|WinError 100(61|65)|"
                             r"Name or service not known|getaddrinfo", re.IGNORECASE)


def call_llm(prompt: str) -> str:
    try:
        resp = httpx.post(
            f"{OLLAMA_BASE_URL}/api/generate",
            json={"model": OLLAMA_MODEL, "prompt": prompt, "raw": True, "stream": False, "keep_alive": "30m",
                  "options": {"temperature": 0, "num_ctx": LLM_NUM_CTX, "num_predict": LLM_NUM_PREDICT}},
            timeout=LLM_TIMEOUT_SECONDS)
        resp.raise_for_status()
        return resp.json().get("response", "")
    except httpx.HTTPError as e:
        raise LLMError(f"LLM request failed: {e}") from e


def extract_json_object(completion: str) -> str:
    """The prompt already emitted '{', so prepend it and cut at the brace
    that balances it (string-aware), dropping trailing chatter/fences."""
    text = "{" + completion
    depth, in_str, esc = 0, False, False
    for i, ch in enumerate(text):
        if in_str:
            esc = (ch == "\\") and not esc
            if ch == '"' and not esc:
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[:i + 1]
    return text


def parse_json_query(raw: str) -> dict:
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        pass
    fixed = re.sub(r",(\s*[}\]])", r"\1", raw)          # trailing commas
    fixed = re.sub(r"//[^\n]*", "", fixed)              # // comments
    fixed = fixed.replace("'", '"') if fixed.count('"') == 0 else fixed
    try:
        return json.loads(fixed)
    except json.JSONDecodeError as e:
        raise QueryError("MALFORMED_JSON", f"Output was not valid JSON ({e}). Return one JSON object.") from e


# ============================================================================
# QUERY HELPERS
# ============================================================================

class QueryError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


VALID_OPERATORS = {"equals", "notEquals", "contains", "notContains", "startsWith", "notStartsWith", "endsWith",
                   "notEndsWith", "gt", "gte", "lt", "lte", "set", "notSet", "inDateRange", "notInDateRange",
                   "beforeDate", "beforeOrOnDate", "afterDate", "afterOrOnDate", "measureFilter"}
OPERATOR_ALIASES = {
    "in": "equals", "=": "equals", "==": "equals", "eq": "equals", "is": "equals", "equal": "equals",
    "not in": "notEquals", "notin": "notEquals", "!=": "notEquals", "<>": "notEquals", "not equals": "notEquals",
    "ne": "notEquals", "neq": "notEquals", "notequal": "notEquals", "not equal": "notEquals",
    "like": "contains", "ilike": "contains", "includes": "contains", "not contains": "notContains",
    "does not contain": "notContains", "not like": "notContains", "starts with": "startsWith",
    "ends with": "endsWith", ">": "gt", ">=": "gte", "<": "lt", "<=": "lte", "greater than": "gt",
    "greaterthan": "gt", "less than": "lt", "lessthan": "lt", "greater_than": "gt", "less_than": "lt",
    "greater than or equal": "gte", "less than or equal": "lte", "is not null": "set", "is set": "set",
    "not null": "set", "is null": "notSet", "is not set": "notSet", "null": "notSet",
    "in date range": "inDateRange", "indaterange": "inDateRange", "daterange": "inDateRange",
    "before": "beforeDate", "after": "afterDate", "before date": "beforeDate", "after date": "afterDate",
}
QUERY_KEYS = ("measures", "dimensions", "filters", "timeDimensions", "order", "limit")
KEY_ALIASES = {"measure": "measures", "dimension": "dimensions", "filter": "filters", "where": "filters",
               "time_dimensions": "timeDimensions", "timedimensions": "timeDimensions",
               "timeDimension": "timeDimensions", "orderBy": "order", "order_by": "order", "sort": "order"}
YEAR_MEMBERS = {"season", "person_draft_year", "effective_season", "first_season", "last_season", "first_year_of_play"}
GRANULARITIES = {"second", "minute", "hour", "day", "week", "month", "quarter", "year"}

R_YEAR = re.compile(r"\b(18|19|20)\d{2}\b")
R_RELATIVE_YEAR = re.compile(r"\b(this|last|current|past|previous|recent|next) (season|year|seasons|years)\b"
                             r"|\bsince\b|\bbefore\b|\bafter\b|\bbetween\b|\bthrough\b|\bcareer\b|\ball[- ]time\b",
                             re.IGNORECASE)
R_BREAKDOWN = re.compile(r"\bby (day|date|week|month|year|season)\b|\beach (day|date|week|month|year|season)\b"
                         r"|\bper (day|week|month|season|year)\b|\bmonth[- ]by[- ]month\b|\bevery (game|day|date|month)\b"
                         r"|\beach game\b|\blist (every|each|all)\b.*\bgames?\b|\bdaily\b|\bweekly\b|\bmonthly\b"
                         r"|\bwhich (month|day|date)\b|\bwhen\b|\bdates?\b|\btrend\b|\bover time\b", re.IGNORECASE)
R_EVERY = re.compile(r"\b(each|every|all)\b(?:\s+\S+){0,4}?\s+(teams?|players?|pitchers?|hitters?|games?|umpires?|"
                     r"seasons?|picks?|divisions?)\b", re.IGNORECASE)
R_TOP_N = re.compile(r"\btop\s+(\d+)\b|\b(\d+)\s+(best|worst|most|highest|lowest)\b|\bfirst\s+(\d+)\b", re.IGNORECASE)
R_WHICH = re.compile(r"\b(which|what|who)\s+(\w+\s+)?(player|team|pitcher|hitter|batter|catcher|umpire|club|franchise|"
                     r"starter|reliever|shortstop|outfielder|infielder|rookie|division|school|college|model)s?\b"
                     r"|^\s*who\b|\bwho (had|has|hit|led|leads|threw|won|recorded|allowed|struck)\b", re.IGNORECASE)
R_LEADER = re.compile(r"\b(led|leads?|leaders?|most|fewest|best|worst|highest|lowest)\b", re.IGNORECASE)
R_HOW_MANY = re.compile(r"\bhow many\b|\bnumber of\b(?<!pick number of)|\btotal\b|\bcount of\b", re.IGNORECASE)
NAME_MEMBER_SUFFIXES = ("player_name", "batter_name", "pitcher_name", "person_full_name", "full_name",
                        "umpire_name", "winning_pitcher_name", "losing_pitcher_name", "save_pitcher_name")
TEAM_MEMBER_SUFFIXES = ("team_name", "last_team_name", "opponent_team_name", "home_team_name", "away_team_name",
                        "winning_team_name", "losing_team_name", "affiliate_team_name", "parent_org_name")


def iter_filters(filters: list):
    """Leaf filters, descending into {"or": [...]} / {"and": [...]}."""
    for f in filters or []:
        if isinstance(f, dict) and ("or" in f or "and" in f):
            yield from iter_filters(f.get("or") or f.get("and") or [])
        elif isinstance(f, dict):
            yield f


def query_members(query: dict) -> List[str]:
    out = list(query.get("measures", [])) + list(query.get("dimensions", []))
    out += [f.get("member") for f in iter_filters(query.get("filters", [])) if f.get("member")]
    out += [td.get("dimension") for td in query.get("timeDimensions", []) if td.get("dimension")]
    out += list((query.get("order") or {}).keys())
    return [m for m in out if isinstance(m, str)]


def filter_values_text(query: dict) -> str:
    return " | ".join(strip_accents(str(v)).lower() for f in iter_filters(query.get("filters", []))
                      for v in f.get("values", []) or [])


# ============================================================================
# REPAIRS -- fix mechanical mistakes in code instead of spending a retry
# ============================================================================

@dataclass
class Context:
    catalog: Catalog
    topic: Topic
    question: str
    route: Route
    # Python steps run on the rows after Cube answers (see apply_post): things one
    # Cube JSON query can't express, e.g. home_wins + home_losses = home games.
    post: List[Tuple[str, dict]] = field(default_factory=list)
    opening_day: Optional[str] = None   # resolved from gold_game_summary before generation

    @property
    def cubes(self) -> List[str]:
        return list(self.topic.cubes)

    @property
    def per_game(self) -> bool:
        """A threshold inside one game, answered from player game rows.
        "How many distinct players appeared in a game for the Angels" is a
        headcount, not a per-game threshold (it used to come back as 162 games)."""
        return (self.topic.name == "player_games" and bool(R_PER_GAME.search(self.question))
                and not R_HEADCOUNT.search(self.question))

    @property
    def rollup(self) -> bool:
        """Count the qualifying games in Python (Cube can't count rows of an
        aggregate), unless the question wants the list of games itself."""
        return self.per_game and not R_GAMES_LIST.search(self.question)


def _resolve_member(name: Any, ctx: Context) -> Any:
    if isinstance(name, dict):   # {"member": "cube.x"} / {"name": ...} written where a name belongs
        name = next((name[k] for k in ("member", "name", "dimension", "measure", "id")
                     if isinstance(name.get(k), str)), name)
    if not isinstance(name, str):
        return name
    name = name.strip().strip("`\"'")
    if name.count(".") > 1:   # "dim_player_stats.opponent_teams.division_name" -> "opponent_teams.division_name"
        parts = name.split(".")
        tail = ".".join(parts[-2:])
        if ctx.catalog.member(tail):
            name = tail
    short = name.split(".")[-1]
    if ctx.catalog.member(name):
        if name.split(".")[0] in ctx.topic.cubes:
            return name
        hits = ctx.catalog.find_short(short, ctx.cubes)   # real member, but on a cube this topic doesn't use
        return hits[0].name if len(hits) == 1 else name
    hits = ctx.catalog.find_short(short, ctx.cubes)
    if len(hits) == 1:
        return hits[0].name
    if len(hits) > 1:
        return hits[0].name if hits[0].cube == ctx.topic.primary else name
    # e.g. "gold_player_season_batting.hr" -> nothing; leave it for the validator
    return name


def _order_direction(o: dict) -> str:
    """Direction of a sort item written as a dict: desc: true, direction/order/sort/dir: "desc"."""
    if o.get("desc") is True or str(o.get("desc", "")).lower() == "true":
        return "desc"
    for k in ("direction", "order", "sort", "dir"):
        if str(o.get(k, "")).lower().startswith("desc"):
            return "desc"
    return "asc"


def _as_list(v) -> list:
    if v is None:
        return []
    return v if isinstance(v, list) else [v]


def _str_value(v) -> str:
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def _fix_value_formats(f: dict, ctx: Context) -> None:
    member, op = f.get("member", ""), f.get("operator")
    short = member.split(".")[-1]
    vals = f.get("values") or []

    # "more than 40 percent" written as 40 against a 0-1 fraction returns 0 rows
    mem = ctx.catalog.member(member)
    if mem and op in ("gt", "gte", "lt", "lte", "equals", "notEquals") and (
            mem.format == "percent" or short in PCT_FRACTION_SHORTS
            or (mem.cube == "mart_pitcher_arsenal" and short.endswith("_pct"))):
        new = []
        for v in vals:
            try:
                x = float(str(v).rstrip("%"))
            except ValueError:
                new.append(v)
                continue
            new.append(f"{x / 100:g}" if 1 < x <= 100 else v)
        f["values"] = new
        return

    if short.endswith(TEAM_MEMBER_SUFFIXES) and op in ("equals", "notEquals", "contains", "notContains"):
        new = []
        for v in vals:
            low = v.strip().lower()
            if low in ("oakland athletics", "oakland a's", "a's"):
                v = "Athletics"
            elif op in ("equals", "notEquals") and v not in TEAM_FULL_NAMES:
                if low in MLB_TEAMS:
                    v = MLB_TEAMS[low]
                else:
                    full = next((t for t in TEAM_FULL_NAMES if t.lower() == low), None)
                    v = full or v
            new.append(v)
        f["values"] = new
        if op in ("equals", "notEquals") and any(v not in TEAM_FULL_NAMES for v in new) and short != "parent_org_name":
            f["operator"] = "contains" if op == "equals" else "notContains"

    elif short == "division_name" and op in ("equals", "notEquals"):
        f["values"] = [DIVISION_ALIASES.get(v.strip().lower(), v) for v in vals]
        if not all(v in DIVISIONS for v in f["values"]):
            f["operator"] = "contains" if op == "equals" else "notContains"

    elif short.endswith("league_name") and op in ("equals", "notEquals"):
        f["values"] = [LEAGUE_ALIASES.get(v.strip().lower(), v) for v in vals]

    elif short == "school_type":
        f["values"] = [SCHOOL_TYPE_ALIASES.get(v.strip().lower(), v) for v in vals]
        if f["operator"] == "contains" and all(v in SCHOOL_TYPES for v in f["values"]):
            f["operator"] = "equals"

    elif member in STATE_FULL_NAME_MEMBERS:
        f["values"] = [US_STATES.get(v.strip().upper(), v) if len(v.strip()) == 2 else v for v in vals]

    elif member in STATE_CODE_MEMBERS:
        f["values"] = [US_STATE_ABBR.get(v.strip().lower(), v) for v in vals]

    elif member in POSITION_MEMBERS and op in ("equals", "notEquals", "contains"):
        new = [POSITION_ALIASES.get(v.strip().lower(), v) for v in vals]
        if any(v in OUTFIELD_VARIANTS for v in new):
            new += [v for v in OUTFIELD_VARIANTS if v not in new]
            if op == "contains":
                f["operator"] = "equals"
        f["values"] = list(dict.fromkeys(new))

    elif short == "game_type_desc" and any(v.strip().lower() in ("postseason", "playoffs", "playoff", "post season")
                                           for v in vals):
        f["operator"], f["values"] = "notEquals", ["Regular Season"]

    elif member in ("mart_pitcher_arsenal.pitch_type_description", "mart_pitcher_arsenal.pitch_type_code") \
            and op in ("equals", "contains"):
        codes, unknown = [], []
        for v in vals:
            low = v.strip().lower()
            if low in PITCH_CATEGORIES:   # "fastball" alone is a category, not one pitch
                f["member"], f["operator"], f["values"] = "mart_pitcher_arsenal.pitch_category", "equals", \
                    [PITCH_CATEGORIES[low]]
                return
            hit = PITCH_TYPE_CODES.get(low) or PITCH_TYPE_CODES.get(low.rstrip("s"))
            if hit is None and v.strip().upper() in {c for cs in PITCH_TYPE_CODES.values() for c in cs}:
                hit = [v.strip().upper()]
            if hit:
                codes += hit
            else:
                unknown.append(v)
        if codes and not unknown:
            f["member"], f["operator"], f["values"] = "mart_pitcher_arsenal.pitch_type_code", "equals", \
                list(dict.fromkeys(codes))

    elif member == "mart_pitcher_arsenal.pitch_category" and op in ("equals", "contains"):
        f["values"] = [PITCH_CATEGORIES.get(v.strip().lower(), v) for v in vals]
        f["operator"] = "equals"

    elif short in HAND_MEMBERS and op in ("equals", "notEquals", "contains"):
        f["values"] = [HAND_CODES.get(v.strip().lower(), v) for v in vals]
        f["operator"] = "notEquals" if op == "notEquals" else "equals"

    elif short in ("last_run_status", "test_status") and op in ("equals", "contains"):
        new = []
        for v in vals:
            new += RUN_STATUS_ALIASES.get(v.strip().lower(), [v])
        f["operator"], f["values"] = "equals", list(dict.fromkeys(new))

    elif member == "gold_game_summary.game_type":
        low = [v.strip().lower() for v in vals]
        if any(v in ("postseason", "playoffs", "playoff", "p") for v in low):
            f["operator"], f["values"] = "equals", list(POSTSEASON_GAME_TYPES)
        elif any(v in ("regular season", "regular") for v in low):
            f["values"] = ["R"]

    if short.endswith(NAME_MEMBER_SUFFIXES) and f.get("operator") in ("equals", "contains", "notEquals"):
        f["values"] = [PLAYER_NAME_ALIASES.get(strip_accents(v).strip().lower().rstrip("."), v)
                       if strip_accents(v).strip().lower() in PLAYER_NAME_ALIASES
                       or strip_accents(v).strip().lower().rstrip(".") in PLAYER_NAME_ALIASES else v
                       for v in f.get("values", [])]
        if f["operator"] == "equals":
            f["operator"] = "contains"   # partial names and suffixes ("Jr.") otherwise match nothing




def _repair_filter(f: Any, ctx: Context, notes: List[str]) -> List[dict]:
    """Returns 0..n filters (a bad range can be split in two)."""
    if not isinstance(f, dict):
        return []
    for logic in ("or", "and"):
        if logic in f:
            inner = []
            for sub in _as_list(f[logic]):
                inner += _repair_filter(sub, ctx, notes)
            return [{logic: inner}] if inner else []
    f = dict(f)
    if "dimension" in f and "member" not in f:
        f["member"] = f.pop("dimension")
    if "value" in f and "values" not in f:
        f["values"] = f.pop("value")
    f["member"] = _resolve_member(f.get("member"), ctx)
    op = str(f.get("operator", "equals")).strip()
    op = OPERATOR_ALIASES.get(op.lower(), op)
    if op not in VALID_OPERATORS:
        op = next((v for v in VALID_OPERATORS if v.lower() == op.lower()), op)
    f["operator"] = op
    if op in ("set", "notSet"):
        f.pop("values", None)
        return [f]
    f["values"] = [_str_value(v) for v in _as_list(f.get("values")) if v is not None and v != ""]

    is_time = ctx.catalog.is_time(f["member"])
    short = str(f["member"]).split(".")[-1]
    # A date-range operator on a year column (season is a number, not a date):
    # turn it into gte / lte on the years.
    if not is_time and short in YEAR_MEMBERS and op in DATE_OPERATORS | {"between"}:
        years = [v[:4] for v in f["values"] if re.match(r"\d{4}", v)]
        notes.append(f"{op} on {f['member']} (a year, not a date) rewritten as gte/lte")
        if op in ("inDateRange", "between") and len(years) == 2:
            return [{"member": f["member"], "operator": "gte", "values": [years[0]]},
                    {"member": f["member"], "operator": "lte", "values": [years[1]]}]
        if years:
            new_op = {"afterDate": "gt", "afterOrOnDate": "gte", "beforeDate": "lt",
                      "beforeOrOnDate": "lte"}.get(op, "equals")
            return [{"member": f["member"], "operator": new_op, "values": [years[0]]}]
    if op.lower() == "between" or (op in ("gt", "gte", "lt", "lte") and len(f["values"]) == 2):
        lo, hi = sorted(f["values"], key=lambda x: (len(x), x))
        if is_time:
            notes.append(f"range on {f['member']} rewritten as inDateRange")
            return [_fix_time_filter({"member": f["member"], "operator": "inDateRange", "values": [lo, hi]}, notes)]
        notes.append(f"range on {f['member']} split into gte/lte")
        return [{"member": f["member"], "operator": "gte", "values": [lo]},
                {"member": f["member"], "operator": "lte", "values": [hi]}]
    if is_time and op == "equals" and len(f["values"]) == 1 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", f["values"][0]):
        f["operator"], f["values"] = "inDateRange", [f["values"][0], f["values"][0]]
    if is_time and op in ("lte", "lt", "gte", "gt"):
        f["operator"] = {"lte": "beforeOrOnDate", "lt": "beforeDate", "gte": "afterOrOnDate", "gt": "afterDate"}[op]
    if is_time:
        f = _fix_time_filter(f, notes)
        if f["operator"] in ("set", "notSet"):
            return [f]
    _fix_value_formats(f, ctx)
    return [f]


R_DATE = re.compile(r"\d{4}-\d{2}-\d{2}(T.*)?")
DATE_OPERATORS = {"inDateRange", "notInDateRange", "beforeDate", "beforeOrOnDate", "afterDate", "afterOrOnDate"}
_EMPTY_VALUES = {"", "null", "none", "nan", "0", "false", "n/a"}


def _fix_time_filter(f: dict, notes: List[str]) -> dict:
    """Make a filter on a date member something SQL Server can run. A bare
    year ("2015") or month ("2015-04") reaches the warehouse as a datetime
    literal and fails with "Conversion failed when converting date and/or
    time from character string", so years/months become real dates, and
    "is empty / is not empty" style values become set / notSet."""
    op, vals = f.get("operator"), [str(v).strip() for v in f.get("values", []) or []]

    def start(v: str) -> str:
        if re.fullmatch(r"\d{4}", v):
            return f"{v}-01-01"
        if re.fullmatch(r"\d{4}-\d{2}", v):
            return f"{v}-01"
        return v

    def end(v: str) -> str:
        if re.fullmatch(r"\d{4}", v):
            return f"{v}-12-31"
        if re.fullmatch(r"\d{4}-\d{2}", v):
            y, m = map(int, v.split("-"))
            nxt = datetime(y + (m == 12), m % 12 + 1, 1)
            return (nxt - timedelta(days=1)).date().isoformat()
        return v

    if op in ("equals", "notEquals") and vals and all(v.lower() in _EMPTY_VALUES for v in vals):
        notes.append(f"{f['member']} {op} empty -> {'notSet' if op == 'equals' else 'set'}")
        return {"member": f["member"], "operator": "notSet" if op == "equals" else "set"}
    if op in ("equals", "notEquals") and len(vals) == 1 and re.fullmatch(r"\d{4}(-\d{2})?", vals[0]):
        notes.append(f"{f['member']} {op} {vals[0]} -> date range")
        return {"member": f["member"], "operator": "inDateRange" if op == "equals" else "notInDateRange",
                "values": [start(vals[0]), end(vals[0])]}
    if op in ("afterOrOnDate", "beforeDate"):
        new = [start(v) for v in vals]
    elif op in ("afterDate", "beforeOrOnDate"):
        new = [end(v) for v in vals]
    elif op in ("inDateRange", "notInDateRange") and len(vals) == 2:
        new = [start(vals[0]), end(vals[1])]
    else:
        return f
    if new != vals:
        notes.append(f"{f['member']}: year/month values turned into dates {new}")
    f["values"] = new
    return f


PCT_FRACTION_SHORTS = {"win_pct", "win_pct_season_to_date", "series_win_pct", "usage_pct"}
GAME_ID_SHORTS = ("game_pk", "game_id", "game_key")
ROLLUP_GROUP_SHORTS = {"player_name", "team_name", "batter_name", "pitcher_name", "person_full_name", "full_name"}
R_PLURAL_WHICH = re.compile(r"\b(which|what)\s+(\w+\s+){0,3}?(players|teams|pitchers|hitters|batters|catchers|umpires|"
                            r"clubs|starters|relievers|shortstops|outfielders|infielders|rookies|games|models|"
                            r"schools|franchises|basemen)\b", re.IGNORECASE)


def _ensure_game_grain(q: dict, ctx: Context, notes: List[str]) -> None:
    """Per-game thresholds: one row per (name x game), so a measure filter
    like total_batting_home_runs gt 5 applies to a single game's total."""
    cube = ctx.topic.primary
    info = ctx.catalog.cubes.get(cube)
    if not info:
        return
    gid = next((f"{cube}.{s}" for s in GAME_ID_SHORTS if s in info.dimensions), None)
    if gid and gid not in q["dimensions"]:
        q["dimensions"].append(gid)
        notes.append(f"added {gid} (per-game threshold)")
    date = f"{cube}.game_date"
    if ctx.catalog.is_time(date):
        tds = [td for td in q["timeDimensions"] if td.get("dimension") != date]
        q["timeDimensions"] = tds + [{"dimension": date, "granularity": "day"}]
        notes.append(f"{date} at day grain (per-game threshold)")


QUALIFIED_CUBES = {"gold_player_season_batting", "gold_player_season_pitching"}
_COUNTING_DIMS = {"singles", "teams_played_for", "innings_pitched", "innings_decimal"}


def _auto_qualified(q: dict, ctx: Context, notes: List[str]) -> None:
    """Rate leaderboards on the gold player cubes only make sense over
    qualified players (otherwise a 1-for-1 hitter 'leads' in batting
    average). Add the qualified_players measure filter when the question
    says "qualified", or when the query ranks by a rate without naming a
    player."""
    cube = ctx.topic.primary
    if cube not in QUALIFIED_CUBES:
        return
    member = f"{cube}.qualified_players"
    if any(f.get("member") == member for f in iter_filters(q.get("filters", []))):
        return
    names_filtered = any(f.get("member", "").endswith("player_name") for f in iter_filters(q.get("filters", [])))
    ranks_rate = False
    for m in (q.get("order") or {}):
        mem = ctx.catalog.member(m)
        if not mem or mem.cube != cube:
            continue
        if (mem.kind == "dimension" and mem.type == "number" and mem.short not in _COUNTING_DIMS
                and mem.short not in YEAR_MEMBERS) or \
                (mem.kind == "measure" and mem.type in ("number", "avg")):
            ranks_rate = True
    if re.search(r"\bqualif", ctx.question, re.I) or (ranks_rate and not names_filtered):
        q.setdefault("filters", []).append({"member": member, "operator": "equals", "values": ["1"]})
        notes.append("added qualified_players filter (rate leaderboard)")


# ----------------------------------------------------------------------------
# Question-driven repairs: things the question states explicitly that must end
# up in the query, whatever the model wrote.
# ----------------------------------------------------------------------------

_DIV_RE = re.compile(r"\b(" + "|".join(re.escape(k) for k in sorted(DIVISION_ALIASES, key=len, reverse=True))
                     + r")\b", re.IGNORECASE)
_OPPONENT_LEAD = re.compile(r"(against|vs\.?|versus|facing|off)\s+(the\s+)?$", re.IGNORECASE)

POSITION_GROUPS = [
    (r"\bcatchers?\b", "Catcher"), (r"\bshortstops?\b", "Shortstop"),
    (r"\bfirst[- ]base(man|men)?\b", "First Base"), (r"\bsecond[- ]base(man|men)?\b", "Second Base"),
    (r"\bthird[- ]base(man|men)?\b", "Third Base"), (r"\boutfielders?\b", "Outfielder"),
    (r"\bdesignated hitters?\b|\bDHs?\b", "Designated Hitter"),
]

# A pitcher "issues" walks and "allows" hits: the batting measure of the same name is wrong.
R_PITCHER_ACTION = _rx(r"\bissu(e|ed|es|ing)\b", r"\ballow(ed|s|ing)?\b", r"\bgave up\b", r"\bgive up\b",
                       r"\bsurrender(ed)?\b")
BATTING_TO_PITCHING = {
    "total_batting_walks": "total_pitching_walks",
    "total_batting_hits": "total_pitching_hits_allowed",
    "total_batting_home_runs": "total_pitching_home_runs_allowed",
    "total_batting_runs": "total_pitching_runs_allowed",
}
R_VS = _rx(r"\bagainst\b", r"\bvs\.?\b", r"\bversus\b", r"\bfacing\b", r"\boff\b", r"\bbeat\b", r"\blost to\b")

# Text versions of game_date (see the cube YAML): Cube returned the month/day
# time dimension as null on this deployment, so month-by-month and per-game
# answers had no usable date. A plain string dimension always comes back.
DATE_TEXT_DIMS = {"day": "game_day", "month": "game_month"}


def text_date_twin(member: str, catalog: "Catalog", granularity: str = "day") -> Optional[str]:
    """The cube's text (string) version of a time dimension, if it has one.
    Cube's SQL Server driver returns time dimensions as {"nanosecondsDelta": 0}
    or null (Cube issue #9488), so a string twin is the only date Cube can
    return as-is: game_date -> game_day / game_month, first_faced_date ->
    first_faced_day, and <x> -> <x>_day / <x>_text."""
    if not isinstance(member, str) or "." not in member:
        return None
    cube, short = member.split(".", 1)
    if granularity == "month":
        cands = ["game_month" if short == "game_date" else re.sub(r"_date$", "_month", short)]
    elif granularity in (None, "", "day"):
        cands = ["game_day" if short == "game_date" else None, re.sub(r"_date$", "_day", short),
                 f"{short}_day", f"{short}_text", f"{short}_str"]
    else:
        return None
    for c in cands:
        if not c or c == short:
            continue
        mem = catalog.member(f"{cube}.{c}")
        if mem and mem.kind == "dimension" and mem.type != "time":
            return mem.name
    return None


def division_mentions(question: str) -> List[Tuple[str, str]]:
    """[(full division name, 'opponent' | 'own')] in question order.
    'against AL West opponents' -> opponent; 'AL Central hitters' -> own."""
    out = []
    for m in _DIV_RE.finditer(question):
        full = DIVISION_ALIASES.get(m.group(1).lower())
        if not full:
            continue
        role = "opponent" if _OPPONENT_LEAD.search(question[:m.start()]) else "own"
        if (full, role) not in out:
            out.append((full, role))
    return out


def start_hour_conditions(question: str) -> List[Tuple[str, str]]:
    """[(operator, hour)] for every 'start_hour ... N' in the question."""
    ops = {"before": "lt", "under": "lt", "below": "lt", "<": "lt", "after": "gt", "over": "gt", "above": "gt",
           ">": "gt", "at least": "gte", ">=": "gte", "at most": "lte", "<=": "lte"}
    out = []
    for m in re.finditer(r"start[_ ]?hours?\s*(?:of\s+|=\s*|is\s+)?(before|after|under|over|below|above|"
                         r"at least|at most|<=|>=|<|>)?\s*(\d{1,2})\b", question, re.IGNORECASE):
        cond = (ops.get((m.group(1) or "").lower(), "equals"), m.group(2))
        if cond not in out:
            out.append(cond)
    return out


def _team_nick(team: str) -> str:
    for two in ("Red Sox", "White Sox", "Blue Jays"):
        if team.endswith(two):
            return two
    return team.split()[-1]


def _filters_on(q: dict, short: str) -> List[dict]:
    return [f for f in iter_filters(q.get("filters", [])) if str(f.get("member", "")).split(".")[-1] == short]


def _add_dimension(q: dict, member: str, notes: List[str], why: str) -> None:
    if member not in q["dimensions"]:
        q["dimensions"].append(member)
        notes.append(f"added {member} to dimensions ({why})")


def _rename_member(q: dict, old: str, new: str) -> None:
    q["measures"] = [new if m == old else m for m in q["measures"]]
    q["dimensions"] = [new if m == old else m for m in q["dimensions"]]
    for f in iter_filters(q.get("filters", [])):
        if f.get("member") == old:
            f["member"] = new
    if isinstance(q.get("order"), dict):
        q["order"] = {(new if k == old else k): v for k, v in q["order"].items()}


def question_repairs(q: dict, ctx: Context, notes: List[str]) -> None:
    topic, question, cat = ctx.topic.name, ctx.question, ctx.catalog
    if topic not in ("player_games", "team_games"):
        return
    primary = ctx.topic.primary

    # 1) Divisions: full names, and own team vs opponent decided by the wording.
    mentions = division_mentions(question)
    role_of = {full: role for full, role in mentions}
    has_opponents = "opponent_teams" in ctx.topic.cubes
    for f in list(iter_filters(q.get("filters", []))):
        if str(f.get("member", "")).split(".")[-1] != "division_name":
            continue
        vals = [DIVISION_ALIASES.get(re.sub(r"\s+division$", "", str(v).strip().lower()), v)
                for v in f.get("values", [])]
        if vals and all(v in DIVISIONS for v in vals):
            f["values"], f["operator"] = vals, ("notEquals" if f.get("operator") in ("notEquals", "notContains")
                                                else "equals")
        role = next((role_of[v] for v in vals if v in role_of), None)
        member = f.get("member", "")
        if role == "opponent" and has_opponents:
            f["member"] = "opponent_teams.division_name"
        elif role == "own" or not cat.member(member):
            f["member"] = "dim_teams.division_name" if role != "opponent" else member
        if f["member"] != member:
            notes.append(f"{member} -> {f['member']} ({role or 'own team'} division)")
    # a division the question names but the query dropped
    for role in ("own", "opponent"):
        wanted = [full for full, r in mentions if r == role]
        member = "opponent_teams.division_name" if role == "opponent" else "dim_teams.division_name"
        if not wanted or (role == "opponent" and not has_opponents):
            continue
        present = {v for f in iter_filters(q.get("filters", [])) if f.get("member") == member
                   for v in f.get("values", [])}
        missing = [w for w in wanted if w not in present]
        if missing:
            q["filters"].append({"member": member, "operator": "equals", "values": wanted})
            notes.append(f"added {member} equals {wanted} (named in the question)")
        if len(wanted) >= 2:
            _add_dimension(q, member, notes, "two divisions compared")
    # league_name on a cube that doesn't have it (dim_player_stats.league_name)
    for f in iter_filters(q.get("filters", [])):
        if str(f.get("member", "")).endswith(".league_name") and not cat.member(f["member"]):
            f["member"] = "dim_teams.league_name"
            f["values"] = [LEAGUE_ALIASES.get(str(v).strip().lower(), v) for v in f.get("values", [])]
            notes.append("league_name moved to dim_teams.league_name")

    # 2) start_hour stated in the question.
    sh_member = f"{primary}.start_hour"
    conds = start_hour_conditions(question)
    if conds and cat.member(sh_member) and not _filters_on(q, "start_hour"):
        equals = [h for op, h in conds if op == "equals"]
        if equals:
            q["filters"].append({"member": sh_member, "operator": "equals", "values": equals})
        for op, h in conds:
            if op != "equals":
                q["filters"].append({"member": sh_member, "operator": op, "values": [h]})
        notes.append(f"added start_hour filter {conds} (named in the question)")
        if len(equals) >= 2:
            _add_dimension(q, sh_member, notes, "start hours compared")
    if re.search(r"\b(which|what) start[_ ]?(hour|time)\b", question, re.I) and cat.member(sh_member):
        _add_dimension(q, sh_member, notes, "which start_hour")
        if not ctx.route.persons:
            q["dimensions"] = [d for d in q["dimensions"] if not d.endswith(("player_name", "team_name"))]

    # 3) Positions ("catchers", "second basemen").
    pos_member = f"{primary}.position_name"
    wanted = [name for rx, name in POSITION_GROUPS if re.search(rx, question, re.I)]
    # also when position_name is a dimension: "catcher versus shortstop" listed all ten positions
    if cat.member(pos_member) and not _filters_on(q, "position_name") and \
            (pos_member not in q["dimensions"] or len(wanted) >= 2):
        if wanted:
            q["filters"].append({"member": pos_member, "operator": "equals", "values": wanted})
            notes.append(f"added position_name equals {wanted} (named in the question)")
            if len(wanted) >= 2:
                _add_dimension(q, pos_member, notes, "positions compared")

    # 3b) "Most distinct positions": distinct_positions, not a count of games.
    dp = f"{primary}.distinct_positions"
    if re.search(r"\b(distinct|different|most|many) positions\b", question, re.I) and cat.member(dp):
        if dp not in q["measures"]:
            q["measures"] = [dp]
            notes.append(f"measure -> {dp} (distinct positions asked)")
        if re.search(r"\b(which|what|who)\b", question, re.I):
            _add_dimension(q, f"{primary}.player_name", notes, "which player")
            q["order"] = {dp: "desc"}
        q["filters"] = [f for f in q["filters"]
                        if not (isinstance(f, dict) and str(f.get("member", "")).endswith(".position_name"))]

    # 4) A pitcher's walks/hits/home runs issued or allowed.
    if primary == "dim_player_stats" and R_PITCHER_ACTION.search(question):
        for bat, pit in BATTING_TO_PITCHING.items():
            old, new = f"{primary}.{bat}", f"{primary}.{pit}"
            if old in query_members(q) and cat.member(new):
                _rename_member(q, old, new)
                notes.append(f"{old} -> {new} (issued/allowed is a pitching stat)")

    # 5) Teams: "against each other", and teams named without "against".
    teams = ctx.route.teams
    team_m, opp_m = f"{primary}.team_name", f"{primary}.opponent_team_name"
    if len(teams) >= 2 and R_EACH_OTHER.search(question) and cat.member(opp_m):
        a, b = _team_nick(teams[0]), _team_nick(teams[1])

        def pair(x, y):
            return {"and": [{"member": team_m, "operator": "contains", "values": [x]},
                            {"member": opp_m, "operator": "contains", "values": [y]}]}
        keep = []
        for f in q["filters"]:
            leaves = list(iter_filters([f]))
            if leaves and all(str(l.get("member", "")).split(".")[-1] in ("team_name", "opponent_team_name")
                              for l in leaves):
                continue
            keep.append(f)
        q["filters"] = keep + [{"or": [pair(a, b), pair(b, a)]}]
        _add_dimension(q, team_m, notes, "two teams against each other")
        notes.append(f"games between {a} and {b} only")
    elif teams and not R_VS.search(question):
        moved = False
        for f in iter_filters(q.get("filters", [])):
            if f.get("member") == opp_m:
                f["member"], moved = team_m, True
        if moved:
            notes.append("opponent_team_name -> team_name (the question names the team, not an opponent)")
        if len(teams) >= 2 and cat.member(team_m):
            _add_dimension(q, team_m, notes, "teams compared")

    # 6) Month breakdowns: "which month", "month-by-month".
    month_text = f"{primary}.game_month"
    if R_MONTH_BREAKDOWN.search(question):
        has_month = month_text in q["dimensions"] or any(
            td.get("granularity") == "month" for td in q.get("timeDimensions", []))
        if not has_month and cat.member(f"{primary}.game_date"):
            q["timeDimensions"].append({"dimension": f"{primary}.game_date", "granularity": "month"})
            notes.append("added a month breakdown (asked for in the question)")
        if re.search(r"\bwhich month\b", question, re.I) and q.get("measures") and not q.get("order"):
            q["order"] = {q["measures"][0]: "desc"}
            q["limit"] = 1
            notes.append("which month: ordered by the stat, limit 1")


def use_text_dates(q: dict, ctx: Context, notes: List[str]) -> None:
    """Swap day/month time dimensions for the cubes' text date dimensions."""
    keep = []
    for td in q.get("timeDimensions", []):
        g, dim = td.get("granularity"), td.get("dimension", "")
        text = text_date_twin(dim, ctx.catalog, g) if g in DATE_TEXT_DIMS else None
        if not text and g == "day" and not td.get("dateRange") and not dim.endswith(".game_date") \
                and ctx.catalog.is_time(dim):
            # "when did Trout first face Verlander": a day-granularity time dimension
            # comes back null from Cube on SQL Server; as a plain dimension the
            # value can at least be filled from SQL Server (fill_dates_from_sqlserver).
            text = dim
        if text and ctx.catalog.member(text):
            _add_dimension(q, text, notes, f"text {g} instead of a time dimension")
            rng = _as_list(td.get("dateRange"))
            if len(rng) == 2:
                q["filters"].append({"member": dim, "operator": "inDateRange", "values": [str(rng[0]), str(rng[1])]})
            if isinstance(q.get("order"), dict) and dim in q["order"]:
                q["order"] = {(text if k == dim else k): v for k, v in q["order"].items()}
            if text != dim and (not q.get("order") or text in q["order"]):
                q.setdefault("order", {}).setdefault(text, "asc")
        else:
            keep.append(td)
    q["timeDimensions"] = keep


# "Most players with at least 20 home runs": two aggregation levels, which one
# Cube JSON query can't do. Fixed query (player totals) + Python count.
THRESHOLD_STATS = {"home run": "total_batting_home_runs", "homer": "total_batting_home_runs",
                   "hr": "total_batting_home_runs", "stolen base": "total_batting_stolen_bases",
                   "steal": "total_batting_stolen_bases", "rbi": "total_batting_rbi", "hit": "total_batting_hits",
                   "double": "total_batting_doubles", "triple": "total_batting_triples", "walk": "total_batting_walks"}


def threshold_spec(question: str) -> Optional[dict]:
    m = R_PLAYERS_WITH.search(question)
    if not m:
        return None
    word, num, stat = (m.group(1) or "").lower(), m.group(2), m.group(3).lower()
    if not num and word.endswith("+"):
        num, word = word[:-1], "at least"
    if not num:
        return None
    measure = next((v for k, v in THRESHOLD_STATS.items() if stat.startswith(k)), None)
    if not measure:
        return None
    by_team = bool(re.search(r"\b(team|club|franchise)s?\b", question, re.I))
    return {"n": float(num), "strict": word in ("more than", "over"), "measure": measure, "by_team": by_team}


def threshold_query(spec: dict, question: str) -> dict:
    cube = "dim_player_stats"
    filters = []
    year = R_YEAR.search(question)
    if year:
        filters.append({"member": f"{cube}.season", "operator": "equals", "values": [year.group(0)]})
    if not re.search(r"\bpostseason|playoffs?\b", question, re.I):
        filters.append({"member": f"{cube}.game_type_desc", "operator": "equals", "values": ["Regular Season"]})
    dims = ([f"{cube}.team_name"] if spec["by_team"] else []) + [f"{cube}.player_name"]
    return {"measures": [f"{cube}.{spec['measure']}"], "dimensions": dims, "filters": filters,
            "limit": MAX_ROW_LIMIT}


def threshold_rollup(spec: dict, query: dict, rows: List[dict], question: str
                     ) -> Tuple[List[dict], List[dict], List[str]]:
    measure = query["measures"][0]
    group = [d for d in query["dimensions"] if d.endswith("team_name")]
    counts: Dict[tuple, int] = {}
    for r in rows:
        try:
            v = float(r.get(measure) or 0)
        except (TypeError, ValueError):
            continue
        if v > spec["n"] or (not spec["strict"] and v == spec["n"]):
            k = tuple(r.get(g) for g in group)
            counts[k] = counts.get(k, 0) + 1
    out = sorted(({**dict(zip(group, k)), "players": n} for k, n in counts.items()),
                 key=lambda o: o["players"], reverse=True)
    if out and group and re.search(r"\bwhich (team|club)\b|\bwhat team\b", question, re.I):
        top = out[0]["players"]
        out = [o for o in out if o["players"] == top]   # keep ties
    cols = [{"key": g, "title": "Team", "kind": "dimension", "format": ""} for g in group] + \
        [{"key": "players", "title": "players", "kind": "measure", "format": ""}]
    warns = [f"{len(rows)} player rows hit the row limit; counts may be low."] if len(rows) >= MAX_ROW_LIMIT else []
    return out, cols, warns


# ----------------------------------------------------------------------------
# Second pass of repairs (Dec 2026 review of 1,020 answered questions). Each
# block names the wrong answer it fixes. They run after the query is in its
# final shape (order normalised, qualified filter added, text dates applied).
# ----------------------------------------------------------------------------

# Division alignment (2023+). Used where a cube has no division column
# (dim_team_standings_by_date) and for "same division as the Cubs".
TEAM_DIVISION = {
    "Baltimore Orioles": "American League East", "Boston Red Sox": "American League East",
    "New York Yankees": "American League East", "Tampa Bay Rays": "American League East",
    "Toronto Blue Jays": "American League East", "Chicago White Sox": "American League Central",
    "Cleveland Guardians": "American League Central", "Detroit Tigers": "American League Central",
    "Kansas City Royals": "American League Central", "Minnesota Twins": "American League Central",
    "Houston Astros": "American League West", "Los Angeles Angels": "American League West",
    "Athletics": "American League West", "Seattle Mariners": "American League West",
    "Texas Rangers": "American League West", "Atlanta Braves": "National League East",
    "Miami Marlins": "National League East", "New York Mets": "National League East",
    "Philadelphia Phillies": "National League East", "Washington Nationals": "National League East",
    "Chicago Cubs": "National League Central", "Cincinnati Reds": "National League Central",
    "Milwaukee Brewers": "National League Central", "Pittsburgh Pirates": "National League Central",
    "St. Louis Cardinals": "National League Central", "Arizona Diamondbacks": "National League West",
    "Colorado Rockies": "National League West", "Los Angeles Dodgers": "National League West",
    "San Diego Padres": "National League West", "San Francisco Giants": "National League West",
}
COUNTRIES = ["Dominican Republic", "Venezuela", "Cuba", "Puerto Rico", "Mexico", "Japan", "South Korea", "Korea",
             "Canada", "Panama", "Colombia", "Curacao", "Curaçao", "Nicaragua", "Australia", "Taiwan", "Aruba",
             "Bahamas", "Brazil", "Germany", "Netherlands", "Italy", "United States", "USA"]

PLACEHOLDER_MEMBERS = {"member", "cube.member", "dimension", "measure", "", "none", "null"}
MIN_AT_BATS = 50          # batting-average leaderboards on game rows (a 1-for-1 hitter "led" at 1.000)
MIN_FIELDING_CHANCES = 50  # fielding-percentage leaderboards (a 3-chance shortstop "led" at 1.000)
MIN_PITCHING_OUTS = 60     # "fewest allowed" pitching leaderboards (20 innings)

# gold_team_season split columns: "<prefix>_wins" / "<prefix>_losses"
SPLIT_PREFIXES = [(r"\bhome\b", "home"), (r"\b(road|away)\b", "away"), (r"\bday\b", "day"), (r"\bnight\b", "night"),
                  (r"\binterleague\b", "interleague"), (r"\bone[- ]run\b|\bdecided by one run\b", "one_run")]
# AVG over integer columns is integer division on SQL Server ("4" runs per game):
# recompute from the totals.
PRECISE_AVERAGES = {"avg_runs_scored": ("total_runs_scored", "count"),
                    "avg_runs_allowed": ("total_runs_allowed", "count")}
R_BREAKDOWN_BY_OPPONENT = re.compile(r"\b(each|every|per|by|which|what)\s+(\w+\s+){0,2}(opponents?|teams?|clubs?)\b"
                                     r"|\b(opponents?|teams?)\s+(did|has|have|had)\b|\bagainst each\b|\bbreak(down| it down)\b",
                                     re.IGNORECASE)
R_POSTSEASON_WORD = re.compile(r"\bpost[- ]?season\b|\bplayoffs?\b", re.IGNORECASE)


def _next_day(d: str) -> str:
    return (datetime.strptime(d, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()


def _leaf_filters(q: dict) -> List[dict]:
    return list(iter_filters(q.get("filters", [])))


def _member_of(ctx: Context, short: str, cube: Optional[str] = None) -> Optional[str]:
    cube = cube or ctx.topic.primary
    return f"{cube}.{short}" if ctx.catalog.member(f"{cube}.{short}") else None


def _ensure_measure(q: dict, member: Optional[str]) -> bool:
    if member and member not in q["measures"]:
        q["measures"].append(member)
        return True
    return bool(member)


def _year_of_dates(q: dict, ctx: Context) -> Optional[str]:
    years = set()
    for f in _leaf_filters(q):
        if ctx.catalog.is_time(f.get("member", "")):
            years |= {v[:4] for v in f.get("values", []) or [] if R_DATE.fullmatch(v)}
    return years.pop() if len(years) == 1 else None


def name_variants(v: str) -> List[str]:
    out = [v]
    plain = strip_accents(v)
    if plain != v:
        out.append(plain)
    alias = PLAYER_NAME_ALIASES.get(plain.strip().lower().rstrip(".")) or PLAYER_NAME_ALIASES.get(plain.strip().lower())
    if alias and alias not in out:
        out.append(alias)
    return out


def post_repairs(q: dict, ctx: Context, notes: List[str]) -> None:
    cat, question, topic = ctx.catalog, ctx.question, ctx.topic.name
    primary = ctx.topic.primary
    q.setdefault("order", {})

    # --- placeholder members ("member") the model copied from the prompt: the Cubs'
    # "most recent date on record" question failed 3 times on UNKNOWN_MEMBER 'member'.
    def keep_leaf(f):
        return not (isinstance(f, dict) and "member" in f and str(f.get("member", "")).strip().lower()
                    in PLACEHOLDER_MEMBERS)
    before = len(q["filters"])
    q["filters"] = [f for f in q["filters"] if keep_leaf(f)]
    if len(q["filters"]) != before:
        notes.append("dropped filter(s) on a placeholder member name")

    # --- identical filters written twice (opponent division filter repeated)
    seen, uniq = set(), []
    for f in q["filters"]:
        key = json.dumps(f, sort_keys=True)
        if key not in seen:
            seen.add(key)
            uniq.append(f)
    if len(uniq) != len(q["filters"]):
        notes.append("removed duplicate filters")
    q["filters"] = uniq

    # --- a team name put in a player-name filter ("New York Yankees' hitters" -> player_name)
    for f in _leaf_filters(q):
        m = str(f.get("member", ""))
        if m.split(".")[-1] in ("player_name", "batter_name", "pitcher_name") and f.get("values") \
                and all(teams_in(v) and len(v.split()) <= 3 and teams_in(v)[0].lower().endswith(v.strip().lower().split()[-1])
                        for v in f["values"]):
            team_member = _member_of(ctx, "team_name", m.split(".")[0])
            if team_member:
                f["member"], f["operator"] = team_member, "contains"
                notes.append(f"{m} -> {team_member} (the value is a team, not a player)")

    # --- the same member filtered twice with different values is an AND that can never
    # be true ("opponent contains Braves AND opponent contains Mets", "NL AND AL").
    by_member: Dict[str, List[dict]] = {}
    for f in q["filters"]:
        if isinstance(f, dict) and f.get("member") and f.get("operator") in ("equals", "contains"):
            by_member.setdefault(f["member"], []).append(f)
    for member, fs in by_member.items():
        if len(fs) < 2:
            continue
        short, cube = member.split(".")[-1], member.split(".")[0]
        opp = _member_of(ctx, "opponent_team_name", cube)
        if short == "team_name" and opp and len(ctx.route.teams) >= 2 \
                and not re.search(r"\bcompare\b|\beach\b|\bboth\b|\bcombined\b", question, re.I) \
                and not any(f.get("member") == opp for f in _leaf_filters(q)):
            fs[1]["member"] = opp   # "series between the Yankees and Red Sox": team + opponent
            notes.append(f"second {member} filter -> {opp} (games between the two teams)")
            continue
        values = list(dict.fromkeys(v for f in fs for v in f.get("values", [])))
        op = "equals" if all(f["operator"] == "equals" for f in fs) else "contains"
        q["filters"] = [f for f in q["filters"] if f not in fs] + [{"member": member, "operator": op, "values": values}]
        mem = cat.member(member)
        if mem and mem.kind == "dimension" and mem.type != "time" and len(values) > 1:
            _add_dimension(q, member, notes, "values compared")
        notes.append(f"{len(fs)} AND-ed filters on {member} merged into one (OR) filter")

    # --- names: send every spelling (accented / plain / alias)
    for f in _leaf_filters(q):
        if str(f.get("member", "")).endswith(NAME_MEMBER_SUFFIXES) and f.get("operator") in ("contains", "equals"):
            vals = list(dict.fromkeys(x for v in f.get("values", []) for x in name_variants(v)))
            if vals != f.get("values"):
                f["values"], f["operator"] = vals, "contains"

    # --- dates: Cube sends "beforeOrOnDate 2025-07-04" as "<= 2025-07-04T00:00:00", which
    # drops the day itself if game_date carries a time. Compare with the next day instead.
    for f in _leaf_filters(q):
        if not cat.is_time(f.get("member", "")):
            continue
        vals = f.get("values") or []
        if f.get("operator") == "beforeOrOnDate" and len(vals) == 1 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", vals[0]):
            f["operator"], f["values"] = "beforeDate", [_next_day(vals[0])]
        elif f.get("operator") == "afterDate" and len(vals) == 1 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", vals[0]):
            f["operator"], f["values"] = "afterOrOnDate", [_next_day(vals[0])]
        elif f.get("operator") == "inDateRange" and len(vals) == 2 and vals[0] == vals[1] \
                and vals[0].endswith("-01-01") and not re.search(r"\b(jan(uary)?\.? 1(st)?|1/1|new year)\b", question, re.I) \
                and re.search(rf"\b(in|during|for) {vals[0][:4]}\b", question):
            f["values"] = [vals[0], f"{vals[0][:4]}-12-31"]   # "debuted in 2026" came back as Jan 1 only
            notes.append(f"{f['member']}: one day {vals[0]} widened to the year the question names")

    # --- Opening Day: the model guessed April 1 (2025's was March 27)
    if ctx.opening_day:
        date_member = f"{primary}.game_date"
        if cat.is_time(date_member):
            q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict) and f.get("member") == date_member)]
            q["filters"].append({"member": date_member, "operator": "inDateRange",
                                 "values": [ctx.opening_day, ctx.opening_day]})
            notes.append(f"Opening Day = {ctx.opening_day} (first regular-season date with a full slate)")

    # --- a date filter implies its season ("every team's win pct as of July 15, 2025" mixed
    # every season's running totals; the Tigers "played" 10,435 games by July 13)
    season_m = _member_of(ctx, "season")
    if season_m and not _filters_on(q, "season") and topic in ("standings_by_date", "team_games", "player_games"):
        year = _year_of_dates(q, ctx)
        if year:
            q["filters"].append({"member": season_m, "operator": "equals", "values": [year]})
            notes.append(f"added season {year} (from the date filter)")

    # --- as-of standings: the daily totals summed to a date are wrong across a season break;
    # the *_season_to_date measures are the running record.
    if topic == "standings_by_date":
        as_of = any(f.get("operator") in ("beforeDate", "beforeOrOnDate") for f in _leaf_filters(q))
        if as_of or re.search(r"\bas of\b|\bthrough\b|\bby\b|\bcumulative\b|\bto[- ]date\b", question, re.I):
            for daily, running in (("total_wins", "wins_season_to_date"), ("total_losses", "losses_season_to_date"),
                                   ("total_games_played", "games_played_season_to_date")):
                old, new = f"{primary}.{daily}", f"{primary}.{running}"
                if old in query_members(q) and cat.member(new):
                    _rename_member(q, old, new)
                    notes.append(f"{daily} -> {running} (running record as of a date)")
        # this cube has no division column: a division becomes its five teams
        for full, _role in division_mentions(question):
            teams = [t for t, d in TEAM_DIVISION.items() if d == full]
            team_m = _member_of(ctx, "team_name")
            if team_m and not any(f.get("member") == team_m and len(f.get("values", [])) > 1 for f in _leaf_filters(q)):
                q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict) and f.get("member") == team_m)]
                q["filters"].append({"member": team_m, "operator": "equals", "values": teams})
                _add_dimension(q, team_m, notes, "division teams")
                notes.append(f"{full} -> its five teams (no division column on {primary})")

    # --- "hitters" asked, pitching stat used: the Marlins hitters' strikeouts came back as
    # the Marlins pitchers' strikeouts (97).
    if primary == "dim_player_stats" and re.search(r"\b(hitters?|batters?)\b", question, re.I) \
            and not re.search(r"\bpitch(er|ers|ing)\b|\bstaff\b|\bfaced\b", question, re.I) \
            and not R_PITCHER_ACTION.search(question):
        for pit, bat in (("total_pitching_strikeouts", "total_batting_strikeouts"),
                         ("total_pitching_walks", "total_batting_walks"),
                         ("total_pitching_hits_allowed", "total_batting_hits"),
                         ("total_pitching_home_runs_allowed", "total_batting_home_runs")):
            old, new = f"{primary}.{pit}", f"{primary}.{bat}"
            if old in query_members(q) and cat.member(new):
                _rename_member(q, old, new)
                notes.append(f"{pit} -> {bat} (the question is about hitters)")

    # --- qualified_players is SUM(is_qualified) used as HAVING = 1: right per player,
    # always false for a count ("how many qualified hitters" returned 0 rows).
    qual = _member_of(ctx, "qualified_players")
    if qual:
        has_name_dim = any(d.endswith(("player_name", "last_team_name")) for d in q["dimensions"])
        if not has_name_dim and any(f.get("member") == qual for f in _leaf_filters(q)):
            q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict) and f.get("member") == qual)]
            if R_HOW_MANY.search(question):
                q["measures"] = [qual] + [m for m in q["measures"] if not m.endswith((".count", ".qualified_players"))]
            notes.append("qualified count: qualified_players measure (SUM of is_qualified) instead of a HAVING filter")

    # --- innings_pitched is text ("99.0" sorts above "210.1"): rank by outs recorded
    if isinstance(q.get("order"), dict):
        for m in list(q["order"]):
            if m.endswith(".innings_pitched"):
                outs = _member_of(ctx, "outs_recorded", m.split(".")[0])
                if outs:
                    _ensure_measure(q, outs)
                    q["order"] = {(outs if k == m else k): v for k, v in q["order"].items()}
                    notes.append("ordered by outs_recorded (innings_pitched is stored as text)")

    # --- division_rank "last" = 5 (5-team divisions); the model used 8
    if re.search(r"\b(last|fifth|bottom)\b.*\bdivision\b|\bdivision\b.*\blast\b", question, re.I):
        for f in _filters_on(q, "division_rank"):
            f["operator"], f["values"] = "equals", ["5"]

    # --- "same division as the Cubs": a team filter keeps only the Cubs
    if re.search(r"\b(same|share[sd]?)\b.*\b(division|league)\b", question, re.I) and ctx.route.teams:
        team = ctx.route.teams[0]
        q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict)
                                                         and str(f.get("member", "")).endswith(".team_name"))]
        div_m = _member_of(ctx, "division_name")
        if div_m and team in TEAM_DIVISION and not _filters_on(q, "division_name"):
            q["filters"].append({"member": div_m, "operator": "equals", "values": [TEAM_DIVISION[team]]})
        notes.append(f"dropped the {team} team filter (asked for the other teams in its division)")

    # --- "how many distinct teams": count of team-season rows was 1,792
    if topic == "team_season" and re.search(r"\bhow many (distinct |different |unique )?(teams|franchises|clubs)\b",
                                            question, re.I) and not R_TEAM_RECORD.search(question):
        q["measures"], q["dimensions"], q["order"] = [], [f"{primary}.team_name"], {}
        q["limit"] = MAX_ROW_LIMIT
        ctx.post.append(("distinct_count", {"key": f"{primary}.team_name", "label": "teams"}))
        notes.append("distinct teams counted from the team list")

    # --- gold_team_season split games/records: "home games played" was home_wins only (46),
    # "most games decided by one run" ranked one-run WINS, "highest interleague win pct" ranked wins.
    if primary == "gold_team_season":
        asked_games = re.search(r"\bgames\b|\bdecided by\b", question, re.I) and not re.search(r"\bwins?\b|\bwon\b", question, re.I)
        asked_pct = re.search(r"\bwin(ning)? (pct|percentage|%)|\brecord\b", question, re.I)
        for rx, prefix in SPLIT_PREFIXES:
            w, l = f"{primary}.{prefix}_wins", f"{primary}.{prefix}_losses"
            if not (re.search(rx, question, re.I) and cat.member(w) and cat.member(l)):
                continue
            if not (w in q["measures"] or l in q["measures"]):
                continue
            if not (asked_games or asked_pct):
                continue
            _ensure_measure(q, w)
            _ensure_measure(q, l)
            kind = "pct" if asked_pct and re.search(r"\brecord\b|\bwin(ning)? (pct|percentage|%)", question, re.I) \
                else "games" if asked_games else "pct"
            ranked = isinstance(q.get("order"), dict) and any(k in (w, l) for k in q["order"])
            desc = not re.search(r"\b(fewest|lowest|worst|least)\b", question, re.I)
            cube_m = f"{primary}.{prefix}_{'games' if kind == 'games' else 'win_pct'}"
            if cat.member(cube_m):
                # The cube computes it (gold_team_season.interleague_win_pct): rank in SQL so
                # the SQL Server query returns the same rows as the answer, not all 30 teams.
                _ensure_measure(q, cube_m)
                leader = re.search(r"\b(most|highest|best|fewest|lowest|worst|least|top)\b", question, re.I)
                if ranked or leader:
                    q["order"] = {cube_m: "desc" if desc else "asc"}
                    singular = R_WHICH.search(question) and not R_PLURAL_WHICH.search(question)
                    if singular:
                        q["limit"] = 1
                notes.append(f"{prefix} {kind} from the cube measure {cube_m}")
                continue   # "home record and road record": every split asked for
            spec = {"wins": w, "losses": l, "kind": kind, "label": f"{prefix}_{'games' if kind == 'games' else 'win_pct'}",
                    "limit": q.get("limit") if ranked else None,
                    "desc": not re.search(r"\b(fewest|lowest|worst|least)\b", question, re.I)}
            if ranked:
                q["order"], q["limit"] = {}, MAX_ROW_LIMIT
            ctx.post.append(("split_derive", spec))
            notes.append(f"{prefix} {kind} computed from {prefix}_wins + {prefix}_losses")
            break

    # --- AVG of integer columns truncates on SQL Server
    for m in list(q["measures"]):
        short = m.split(".")[-1]
        if short in PRECISE_AVERAGES:
            tot, cnt = (f"{m.split('.')[0]}.{x}" for x in PRECISE_AVERAGES[short])
            if cat.member(tot) and cat.member(cnt):
                _ensure_measure(q, tot)
                _ensure_measure(q, cnt)
                ctx.post.append(("precise_avg", {"avg": m, "total": tot, "count": cnt}))
                notes.append(f"{short} recomputed as {tot.split('.')[-1]} / games (AVG of an int column truncates)")

    # --- doubleheaders: double_header is "Y" (traditional) or "S" (split); count is games, 2 per doubleheader
    for f in _filters_on(q, "double_header"):
        if f.get("operator") == "equals" and f.get("values") in (["Y"], ["y"], ["1"], ["true"]):
            f["operator"], f["values"] = "notEquals", ["N"]
            notes.append("double_header equals Y -> notEquals N (split doubleheaders are 'S')")
    if _filters_on(q, "double_header") and re.search(r"\bhow many doubleheaders\b|\bdoubleheader dates\b|\bmost doubleheaders\b",
                                                     question, re.I):
        cnt = next((m for m in q["measures"] if m.endswith(".count")), None)
        if cnt:
            ctx.post.append(("halve", {"key": cnt, "label": "doubleheaders"}))
    elif re.search(r"\bdoubleheaders?\b", question, re.I) and primary == "dim_team_standings":
        dh = _member_of(ctx, "double_header")
        if dh and not _filters_on(q, "double_header"):
            q["filters"].append({"member": dh, "operator": "notEquals", "values": ["N"]})
            cnt = _member_of(ctx, "count")
            if cnt:
                q["measures"] = [cnt] + [m for m in q["measures"] if m != cnt]
                ctx.post.append(("halve", {"key": cnt, "label": "doubleheaders"}))
            notes.append("added double_header notEquals N (doubleheader games)")

    # --- gold_game_summary holds spring training (440 games in 2026) and the postseason:
    # pick the game types the question means.
    if primary == "gold_game_summary" and not _filters_on(q, "game_type") and not _filters_on(q, "game_type_desc"):
        gt = _member_of(ctx, "game_type")
        if gt:
            if re.search(r"\bworld series\b", question, re.I):
                codes = ["W"]
            elif re.search(r"\b(championship series|lcs|alcs|nlcs)\b", question, re.I):
                codes = ["L"]
            elif re.search(r"\bdivision series\b|\balds\b|\bnlds\b", question, re.I):
                codes = ["D"]
            elif re.search(r"\bwild[- ]card\b", question, re.I):
                codes = ["F"]
            elif R_POSTSEASON_WORD.search(question):
                codes = list(POSTSEASON_GAME_TYPES)
            elif re.search(r"\bspring training\b", question, re.I):
                codes = ["S"]
            else:
                codes = ["R"]
            q["filters"].append({"member": gt, "operator": "equals", "values": codes})
            notes.append(f"added game_type {codes} (gold_game_summary also holds spring training and postseason)")

    # --- "which games had the most combined hits/runs": per-game sum of both sides
    m_comb = re.search(r"\bmost combined (hits|runs)\b|\bcombined (hits|runs)\b", question, re.I)
    if primary == "gold_game_summary" and m_comb:
        stat = (m_comb.group(1) or m_comb.group(2)).lower()
        pair = ("home_hits", "away_hits") if stat == "hits" else ("total_home_runs", "total_away_runs")
        a, b = (_member_of(ctx, s) for s in pair)
        comb = _member_of(ctx, f"combined_{stat}")
        if a and b and comb:
            # the cube adds the two sides (gold_game_summary.combined_hits): sort in SQL so the
            # SQL Server query lists the games with the most combined hits first.
            q["measures"] = [a, b, comb]
            for d in ("game_day", "score_line"):
                dm = _member_of(ctx, d)
                if dm:
                    _add_dimension(q, dm, notes, "one row per game")
            q["order"] = {comb: "desc"}
            q["limit"] = q.get("limit") if q.get("limit") and q["limit"] < ROW_LIMIT else 10
            notes.append(f"combined {stat} per game ranked by {comb}")
        elif a and b:
            q["measures"] = [a, b]
            for d in ("game_day", "score_line"):
                dm = _member_of(ctx, d)
                if dm:
                    _add_dimension(q, dm, notes, "one row per game")
            want = q.get("limit") if q.get("limit") and q["limit"] < ROW_LIMIT else 10
            q["order"], q["limit"] = {}, MAX_ROW_LIMIT
            ctx.post.append(("combined", {"a": a, "b": b, "label": f"combined_{stat}", "limit": want}))
            notes.append(f"combined {stat} per game = {pair[0]} + {pair[1]}")

    # --- unrequested opponent breakdown: "Blue Jays' win pct against AL East opponents"
    # came back as 4 rows, "Padres' record in series openers" as 29.
    opp_m = f"{primary}.opponent_team_name"
    if opp_m in q["dimensions"] and not R_BREAKDOWN_BY_OPPONENT.search(question) \
            and not re.search(r"\b(list|every|each|all)\b.*\bgames?\b|\bper game\b", question, re.I):
        multi = any(f.get("member") == opp_m and len(f.get("values", [])) > 1 for f in _leaf_filters(q))
        if not multi and len(ctx.route.teams) < 3:
            q["dimensions"].remove(opp_m)
            if isinstance(q.get("order"), dict):
                q["order"].pop(opp_m, None)
            notes.append("removed opponent_team_name from dimensions (one total asked, not one row per opponent)")

    # --- leaderboard on a name with no stat ("losing pitcher in the most games" sorted
    # names Z-A); NULL names (no decision) won "winning pitcher in the most games".
    name_dims = [d for d in q["dimensions"] if d.endswith(NAME_MEMBER_SUFFIXES + ("team_name",))]
    leader = re.search(r"\b(led|leads?|leaders?|fewest|best|worst|highest|lowest)\b|\bmost\b(?! recent)", question, re.I)
    if name_dims and leader:
        order_keys = list((q.get("order") or {}).keys())
        if not q["measures"] and _member_of(ctx, "count") and all(k in name_dims for k in order_keys):
            cnt = _member_of(ctx, "count")
            q["measures"] = [cnt]
            q["order"] = {cnt: "asc" if re.search(r"\b(fewest|least)\b", question, re.I) else "desc"}
            notes.append("ranked by count (the question ranks names by number of games)")
        if q.get("order") and any(cat.member(m) and cat.member(m).kind == "measure" for m in q["order"]):
            # pitcher-of-record names are NULL for games without a decision / save
            for d in [d for d in name_dims if d.split(".")[-1].startswith(("winning_", "losing_", "save_"))]:
                if not _filters_on(q, d.split(".")[-1]):
                    q["filters"].append({"member": d, "operator": "set"})

    # --- minimum samples on game-row leaderboards
    if primary == "dim_player_stats" and isinstance(q.get("order"), dict) \
            and not any(str(f.get("member", "")).endswith("player_name") for f in _leaf_filters(q)) \
            and any(d.endswith("player_name") for d in q["dimensions"]) \
            and not re.search(r"\bat least\b|\bminimum\b|\bmin\.?\b", question, re.I):
        for m, direction in list(q["order"].items()):
            short = m.split(".")[-1]
            guard = None
            if short == "total_batting_avg":
                guard = (f"{primary}.total_batting_at_bats", MIN_AT_BATS, "at-bats")
            elif short == "total_fielding_pct":
                guard = (f"{primary}.total_fielding_chances", MIN_FIELDING_CHANCES, "fielding chances")
            elif short.startswith("total_pitching_") and direction == "asc":
                guard = (f"{primary}.total_pitching_outs_recorded", MIN_PITCHING_OUTS, "outs recorded")
            if guard and cat.member(guard[0]) and not any(f.get("member") == guard[0] for f in _leaf_filters(q)):
                q["filters"].append({"member": guard[0], "operator": "gte", "values": [str(guard[1])]})
                _ensure_measure(q, guard[0])
                notes.append(f"warn: minimum of {guard[1]} {guard[2]} applied to the leaderboard")

    # --- ascending sort: SQL Server puts NULLs first ("lowest batting average" listed
    # three pitchers with no average). Keep rows that have the stat.
    if isinstance(q.get("order"), dict):
        for m, direction in q["order"].items():
            mem = cat.member(m)
            if direction == "asc" and mem and mem.kind == "measure" \
                    and not any(f.get("member") == m and f.get("operator") == "set" for f in _leaf_filters(q)):
                q["filters"].append({"member": m, "operator": "set"})

    # --- month / per-game lists in date order (Cube's default order is the first measure desc)
    text_dates = [d for d in q["dimensions"] if d.endswith((".game_month", ".game_day"))]
    if text_dates:
        chrono = re.search(r"\bmonth[- ]by[- ]month\b|\bby month\b|\beach month\b|\bevery game\b|\beach game\b"
                           r"|\bfor every\b|\blist\b|\bscores?\b|\bdaily\b|\bevery date\b", question, re.I)
        ranking = re.search(r"\bwhich (month|day|date|game)\b|\bmost\b|\bbest\b|\bhighest\b|\blowest\b|\bfewest\b",
                            question, re.I)
        if not q.get("order") or (chrono and not ranking):
            q["order"] = {text_dates[0]: "asc", **{k: v for k, v in (q.get("order") or {}).items() if k != text_dates[0]}}

    # --- standings "as of the most recent date": one row, the latest day
    if topic == "standings_by_date" and re.search(r"\b(most recent|latest|last)\b.{0,30}\b(date|day|game)\b|\bto date\b.{0,40}\b(most recent|latest)\b",
                                               question, re.I):
        day = next((d for d in q["dimensions"] if d.endswith(".game_day")), None)
        teams_named = [f for f in _leaf_filters(q) if f.get("member", "").endswith(".team_name")]
        if day and (not q.get("order") or (q.get("order") or {}).get(day) == "desc"):
            q["order"] = {day: "desc"}
            if teams_named:   # one team: its latest day only
                q["limit"] = 1
            notes.append("most recent date: latest game_day first")

    # --- dates of a matchup: "most recent time Ohtani faced Darvish", "first faced"
    for d in list(q["dimensions"]):
        is_date = cat.is_time(d) or (d.endswith("_day") and not d.endswith(".game_day")
                                     and cat.is_time(re.sub(r"_day$", "_date", d)))
        if is_date and re.search(r"\b(most recent|last time|latest|first|earliest)\b", question, re.I) \
                and not q.get("order"):
            q["order"] = {d: "asc" if re.search(r"\b(first|earliest)\b", question, re.I) else "desc"}
            q["limit"] = 1

    if topic == "matchup":
        _matchup_repairs(q, ctx, notes)
    if topic == "draft":
        _draft_repairs(q, ctx, notes)
    if topic == "people":
        _people_repairs(q, ctx, notes)
    if topic == "awards":
        for f in _leaf_filters(q):
            if str(f.get("member", "")).endswith("team_id") and any(teams_in(v) for v in f.get("values", [])):
                tm = _member_of(ctx, "team_name", f["member"].split(".")[0])
                if tm:
                    f["member"], f["operator"] = tm, "contains"
                    notes.append("team_id filter with a team name -> team_name")


def _matchup_repairs(q: dict, ctx: Context, notes: List[str]) -> None:
    cat, question = ctx.catalog, ctx.question
    season_cube, career_cube = "gold_batter_pitcher_season", "gold_batter_pitcher_career"
    used = {m.split(".")[0] for m in query_members(q)}
    # both cubes in one query fail NO_JOIN_PATH: use the season cube when seasons matter
    if season_cube in used and career_cube in used:
        target = season_cube if (re.search(r"\bseasons?\b|\b(18|19|20)\d{2}\b", question, re.I)
                                 or any(m.startswith(season_cube + ".") and m.endswith(".season")
                                        for m in query_members(q))) else career_cube
        other = career_cube if target == season_cube else season_cube
        for m in list(query_members(q)):
            if m.startswith(other + "."):
                new = f"{target}.{m.split('.', 1)[1]}"
                if cat.member(new):
                    _rename_member(q, m, new)
        notes.append(f"one matchup cube per query: everything on {target}")
    cube = next((c for c in (season_cube, career_cube) if any(m.startswith(c + ".") for m in query_members(q))), None)
    if not cube:
        return
    batter, pitcher = f"{cube}.batter_name", f"{cube}.pitcher_name"
    side, hand = f"{cube}.batter_side", f"{cube}.pitcher_hand"

    # "left-handed pitchers" -> pitcher_hand; "left-handed batters" -> batter_side
    wanted = {}
    for m in re.finditer(r"\b(left|right)[- ]handed (pitchers?|batters?|hitters?)\b|\b(lefties|righties)\b", question, re.I):
        code = "L" if (m.group(1) or m.group(3) or "").lower().startswith("left") else "R"
        member = hand if (m.group(2) or "").lower().startswith("pitcher") else side
        if m.group(3):   # "lefties": the other side of the named player
            names = [f.get("values", []) for f in _leaf_filters(q) if f.get("member") == pitcher]
            member = side if names else hand
        wanted[member] = code
    if wanted:
        q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict) and f.get("member") in (side, hand)
                                                        and f.get("member") not in wanted and not f.get("or"))]
        for member, code in wanted.items():
            if not cat.member(member):
                continue
            fs = [f for f in _leaf_filters(q) if f.get("member") == member]
            if fs:
                for f in fs:
                    f["operator"], f["values"] = "equals", [code]
            else:
                q["filters"].append({"member": member, "operator": "equals", "values": [code]})
        # the named player is on the other side of the handedness phrase
        persons = [strip_accents(p).lower() for p in ctx.route.persons]
        def named(f):
            return any(strip_accents(v).lower() in persons or any(p in strip_accents(v).lower() for p in persons)
                       for v in f.get("values", []))
        if side in wanted and not any(f.get("member") == pitcher for f in _leaf_filters(q)):
            for f in _leaf_filters(q):
                if f.get("member") == batter and named(f):
                    f["member"] = pitcher
                    notes.append("named player moved to pitcher_name (the question is about batters facing him)")
        if hand in wanted and not any(f.get("member") == batter for f in _leaf_filters(q)):
            for f in _leaf_filters(q):
                if f.get("member") == pitcher and named(f):
                    f["member"] = batter
                    notes.append("named player moved to batter_name (the question is about pitchers facing him)")
        q["dimensions"] = [d for d in q["dimensions"] if d not in (side, hand) or
                           len(set(wanted.values())) > 1 or d not in wanted]

    # "off a single pitcher", "batter-pitcher pairs", "matchups": one row per PAIR
    if re.search(r"\b(a |one |a single |single )(pitcher|batter|hitter)\b|\bpairs?\b|\bmatch-?ups?\b"
                 r"|\bbatter[- ]pitcher\b|\bpitcher[- ]batter\b", question, re.I):
        for d in (batter, pitcher):
            if cat.member(d) and d not in q["dimensions"] and not any(f.get("member") == d for f in _leaf_filters(q)):
                _add_dimension(q, d, notes, "one row per batter-pitcher pair")

    # "in the most different seasons": count of season rows per pair
    if re.search(r"\b(most|how many) (different |distinct )?seasons\b", question, re.I) and cube == season_cube:
        cnt = f"{cube}.count"
        if cat.member(cnt):
            q["measures"] = [cnt] + [m for m in q["measures"] if m != cnt]
            if R_LEADER.search(question):
                q["order"] = {cnt: "desc"}


def _draft_round_member(cat: Catalog) -> Optional[Member]:
    info = cat.cubes.get("dim_draft")
    if not info:
        return None
    for short in ("pick_round", "round", "draft_round", "round_number", "pick_round_number"):
        if info.member(short):
            return info.member(short)
    return None


def _draft_repairs(q: dict, ctx: Context, notes: List[str]) -> None:
    cat, question = ctx.catalog, ctx.question
    rpn = "dim_draft.round_pick_number"
    # round_pick_number is the pick WITHIN a round (1 = first pick of every round):
    # "first round of 2026" returned one pick per round, "first 3 rounds" pick 316.
    if re.search(r"\brounds?\b", question, re.I) and not re.search(r"\b(within|in) (the|its|their) round\b|"
                                                                    r"\bpick (number )?(in|of) the round\b", question, re.I):
        rm = _draft_round_member(cat)
        if rm:
            for f in _leaf_filters(q):
                if f.get("member") == rpn:
                    f["member"] = rm.name
                    if rm.type == "string" and f.get("operator") in ("lt", "lte", "gt", "gte"):
                        n = int(float(f["values"][0]))
                        rng = {"lt": range(1, n), "lte": range(1, n + 1), "gt": range(n + 1, 41),
                               "gte": range(n, 41)}[f["operator"]]
                        f["operator"], f["values"] = "equals", [str(i) for i in rng]
            q["dimensions"] = [rm.name if d == rpn else d for d in q["dimensions"]]
            if isinstance(q.get("order"), dict):
                q["order"] = {(rm.name if k == rpn else k): v for k, v in q["order"].items()}
            if rpn in query_members(q):
                pass
            notes.append(f"round filter moved from round_pick_number (pick within a round) to {rm.name}")
        elif rpn in query_members(q):
            notes.append("warn: dim_draft has no round column in the catalog; round_pick_number is the pick "
                         "number WITHIN a round, so this answer is not filtered by round")
    # where the SCHOOL is vs where the player was born
    school_ctx = re.search(r"\b(schools?|colleges?|universit(y|ies)|high schools?|juco|community colleges?|"
                           r"junior colleges?)\b", question, re.I)
    if school_ctx and not re.search(r"\bborn\b|\bbirth\b|\bhometown\b|\bfrom\b(?!.*\b(schools?|colleges?)\b)", question, re.I):
        for f in _leaf_filters(q):
            if f.get("member") in ("dim_draft.person_birth_state_province", "dim_draft.home_state") \
                    and cat.member("dim_draft.school_state"):
                f["member"] = "dim_draft.school_state"
                f["values"] = [US_STATE_ABBR.get(v.strip().lower(), v) for v in f.get("values", [])]
                notes.append("state filter moved to school_state (the question is about where the school is)")
    # "colleges in Texas": no high schools
    if re.search(r"\bcolleges?\b|\buniversit(y|ies)\b", question, re.I) \
            and not re.search(r"\bhigh schools?\b|\bjunior\b|\bcommunity\b|\bjuco\b|\b4-year\b|\bfour-year\b", question, re.I) \
            and not _filters_on(q, "school_type") and cat.member("dim_school.school_type"):
        q["filters"].append({"member": "dim_school.school_type", "operator": "equals",
                             "values": ["University/College", "Junior College"]})
        notes.append("colleges = University/College or Junior College (no high schools)")
    # school_class is the player's class year, not "4-year college"
    if not re.search(r"\bclass\b|\bfreshm|\bsophomore|\bjunior year\b|\bsenior\b", question, re.I):
        before = len(q["filters"])
        q["filters"] = [f for f in q["filters"] if not (isinstance(f, dict) and f.get("member") == "dim_draft.school_class")]
        if len(q["filters"]) != before:
            notes.append("dropped school_class filter (not asked)")
    # "drafted by both the Mets and Yankees": players whose picks include every team
    team_vals = [f for f in _leaf_filters(q) if f.get("member") == "dim_draft.team_name" and len(f.get("values", [])) >= 2]
    if team_vals and re.search(r"\bboth\b", question, re.I) and "dim_draft.person_full_name" in q["dimensions"]:
        _add_dimension(q, "dim_draft.team_name", notes, "teams per player")
        ctx.post.append(("intersect", {"key": "dim_draft.person_full_name", "group": "dim_draft.team_name",
                                       "need": len(team_vals[0]["values"]), "limit": q.get("limit")}))
        q["limit"] = MAX_ROW_LIMIT
    # "highest pick from each junior college": first row per school
    m = re.search(r"\b(highest|top|first|best|earliest)\b.*\b(from|for|by|of) each (school|college|team|junior college)\b",
                  question, re.I)
    if m and q.get("order"):
        group = "dim_draft.school_name" if "team" not in m.group(3).lower() else "dim_draft.team_name"
        if cat.member(group):
            _add_dimension(q, group, notes, "one pick per group")
            ctx.post.append(("top_per_group", {"group": group}))
            q["limit"] = MAX_ROW_LIMIT
            notes.append(f"first row per {group.split('.')[-1]} kept in Python")


def _people_repairs(q: dict, ctx: Context, notes: List[str]) -> None:
    question = ctx.question
    # "coaches and managers" means either role; AND-ing the flags counted only people who were both
    flags = [f for f in q["filters"] if isinstance(f, dict) and str(f.get("member", "")).split(".")[-1]
             in ("is_coach", "is_manager")]
    if len(flags) == 2 and not re.search(r"\bboth\b", question, re.I):
        q["filters"] = [f for f in q["filters"] if f not in flags] + [{"or": flags}]
        notes.append("coach/manager flags OR-ed (either role)")
    # a country filter with a code the model made up ("21")
    for f in _leaf_filters(q):
        if str(f.get("member", "")).endswith("country") and any(re.fullmatch(r"\d+", v) for v in f.get("values", [])):
            c = next((c for c in COUNTRIES if re.search(rf"\b{re.escape(c)}\b", question, re.I)), None)
            if c:
                f["values"] = [c]
                notes.append(f"country value -> '{c}' (from the question)")


# ----------------------------------------------------------------------------
# Python steps after Cube answers
# ----------------------------------------------------------------------------

def _num(v) -> Optional[float]:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def apply_post(ctx: Context, rows: List[dict], columns: List[dict]) -> Tuple[List[dict], List[dict], List[str]]:
    warns: List[str] = []
    for kind, spec in ctx.post:
        if kind == "split_derive":
            for r in rows:
                w, l = _num(r.get(spec["wins"])) or 0, _num(r.get(spec["losses"])) or 0
                r[spec["label"]] = int(w + l) if spec["kind"] == "games" else (round(w / (w + l), 3) if w + l else None)
            if spec.get("limit"):
                rows.sort(key=lambda r: (r.get(spec["label"]) is None, (r.get(spec["label"]) or 0) * (-1 if spec["desc"] else 1)))
                rows = rows[:spec["limit"]]
            columns = columns + [{"key": spec["label"], "title": spec["label"].replace("_", " "), "kind": "measure",
                                  "format": "percent" if spec["kind"] == "pct" else ""}]
        elif kind == "precise_avg":
            for r in rows:
                t, c = _num(r.get(spec["total"])), _num(r.get(spec["count"]))
                if t is not None and c:
                    r[spec["avg"]] = round(t / c, 3)
        elif kind == "halve":
            for r in rows:
                v = _num(r.get(spec["key"]))
                if v is not None:
                    r[spec["label"]] = int(v // 2)
            columns = columns + [{"key": spec["label"], "title": spec["label"], "kind": "measure", "format": ""}]
            warns.append("count is games played in doubleheaders; doubleheaders = games / 2")
        elif kind == "distinct_count":
            n = len({r.get(spec["key"]) for r in rows if r.get(spec["key"])})
            rows = [{spec["label"]: n}]
            columns = [{"key": spec["label"], "title": spec["label"], "kind": "measure", "format": ""}]
        elif kind == "combined":
            for r in rows:
                r[spec["label"]] = (_num(r.get(spec["a"])) or 0) + (_num(r.get(spec["b"])) or 0)
            rows.sort(key=lambda r: -r[spec["label"]])
            rows = rows[:spec["limit"]]
            columns = columns + [{"key": spec["label"], "title": spec["label"].replace("_", " "), "kind": "measure",
                                  "format": ""}]
        elif kind == "intersect":
            teams: Dict[Any, set] = {}
            for r in rows:
                teams.setdefault(r.get(spec["key"]), set()).add(r.get(spec["group"]))
            keep = {k for k, t in teams.items() if len(t) >= spec["need"]}
            rows = [r for r in rows if r.get(spec["key"]) in keep]
            if spec.get("limit"):
                rows = rows[:spec["limit"]]
        elif kind == "top_per_group":
            seen, out = set(), []
            for r in rows:
                g = r.get(spec["group"])
                if g not in seen:
                    seen.add(g)
                    out.append(r)
            rows = out
    return rows, columns, warns


def resolve_opening_day(question: str, executor: Callable[[dict], dict]) -> Optional[str]:
    """First regular-season date with a full slate (>= 5 games), so a two-game
    overseas series (Tokyo, Seoul) is not taken for Opening Day."""
    if not re.search(r"\bopening day\b", question, re.I):
        return None
    year = R_YEAR.search(question)
    if not year:
        return None
    query = {"measures": ["gold_game_summary.count"], "dimensions": ["gold_game_summary.game_day"],
             "filters": [{"member": "gold_game_summary.season", "operator": "equals", "values": [year.group(0)]},
                         {"member": "gold_game_summary.game_type", "operator": "equals", "values": ["R"]}],
             "order": {"gold_game_summary.game_day": "asc"}, "limit": 15}
    try:
        data = executor(query).get("data", []) or []
    except Exception as e:   # best effort: without it the model's own date is used
        logger.warning(f"Opening Day lookup failed: {e}")
        return None
    days = [(r.get("gold_game_summary.game_day"), _num(r.get("gold_game_summary.count")) or 0) for r in data]
    full = [d for d, n in days if d and n >= 5]
    return (full or [d for d, _ in days if d] or [None])[0]


def repair_query(query: Any, ctx: Context) -> Tuple[dict, List[str]]:
    notes: List[str] = []
    if not isinstance(query, dict):
        raise QueryError("MALFORMED_QUERY", "Output must be a single JSON object.")
    while len(query) == 1 and next(iter(query)) in ("query", "cube", "json", "cubeQuery") \
            and isinstance(next(iter(query.values())), dict):
        query = next(iter(query.values()))
    q: dict = {}
    for k, v in query.items():
        k2 = KEY_ALIASES.get(k, k)
        q[k2] = v
    for k in ("measures", "dimensions", "filters", "timeDimensions"):
        q[k] = _as_list(q.get(k))

    q["measures"] = list(dict.fromkeys(_resolve_member(m, ctx) for m in q["measures"] if m))
    q["dimensions"] = list(dict.fromkeys(_resolve_member(d, ctx) for d in q["dimensions"] if d))

    # members placed in the wrong container
    for m in list(q["measures"]):
        mem = ctx.catalog.member(m)
        if mem and mem.kind == "dimension":
            q["measures"].remove(m)
            if m not in q["dimensions"]:
                q["dimensions"].append(m)
            notes.append(f"moved {m} to dimensions")
    for d in list(q["dimensions"]):
        mem = ctx.catalog.member(d)
        if mem and mem.kind == "measure":
            q["dimensions"].remove(d)
            if d not in q["measures"]:
                q["measures"].append(d)
            notes.append(f"moved {d} to measures")

    filters = []
    for f in q["filters"]:
        filters += _repair_filter(f, ctx, notes)
    q["filters"] = filters

    # timeDimensions: normalise, and drop ones the question didn't ask for
    tds = []
    wants_breakdown = bool(R_BREAKDOWN.search(ctx.question))
    for td in q["timeDimensions"]:
        if not isinstance(td, dict):
            continue
        td = dict(td)
        td["dimension"] = _resolve_member(td.get("dimension") or td.get("member"), ctx)
        td.pop("member", None)
        if td.get("granularity") and str(td["granularity"]).lower() not in GRANULARITIES:
            td.pop("granularity")
        elif td.get("granularity"):
            td["granularity"] = str(td["granularity"]).lower()
        if td.get("granularity") and not wants_breakdown:
            notes.append(f"dropped granularity on {td['dimension']} (no date breakdown asked)")
            td.pop("granularity")
        if not td.get("granularity"):
            if td.get("dateRange"):
                rng = _as_list(td["dateRange"])
                if len(rng) == 2:
                    q["filters"].append({"member": td["dimension"], "operator": "inDateRange",
                                         "values": [str(rng[0]), str(rng[1])]})
            elif wants_breakdown and ctx.catalog.is_time(td["dimension"]) \
                    and td["dimension"] not in q["dimensions"]:
                # no granularity and no range: Cube returns no column at all, so
                # "when did ..." lost its date. Show the date as a dimension.
                q["dimensions"].append(td["dimension"])
                notes.append(f"moved {td['dimension']} to dimensions (date asked for)")
            continue
        tds.append(td)
    # a date shown as a plain dimension: use the cube's text date (game_day) when it
    # has one; otherwise keep the raw date in "dimensions". As a day-granularity
    # timeDimension it came back null on this deployment ("most recent time Ohtani
    # faced Darvish", "when did each gold model last run" showed empty dates).
    for d in list(q["dimensions"]):
        if ctx.catalog.is_time(d):
            text = text_date_twin(d, ctx.catalog)
            if text and text in q["dimensions"]:
                q["dimensions"].remove(d)
            elif text:
                q["dimensions"][q["dimensions"].index(d)] = text
                notes.append(f"{d} shown as its text twin {text} (Cube can't return dates from SQL Server)")
                if isinstance(q.get("order"), dict) and d in q["order"]:
                    q["order"] = {(text if k == d else k): v for k, v in q["order"].items()}
    q["timeDimensions"] = tds
    question_repairs(q, ctx, notes)
    if ctx.per_game:
        _ensure_game_grain(q, ctx, notes)

    # order
    order = q.get("order")
    norm_order: Dict[str, str] = {}
    if isinstance(order, dict):
        items = list(order.items())
        if isinstance(order.get("id") or order.get("member"), str):
            # {"member": "cube.x", "order"/"sort"/"direction": "desc", ...}: one sort item.
            # Only {member, direction} was handled; {"member": ..., "order": "desc"} made the
            # validator look for a member named 'member' ("Cubs' win percentage ... most recent").
            items = [(order.get("id") or order.get("member"), _order_direction(order))]
    elif isinstance(order, list):
        items = []
        for o in order:
            if isinstance(o, (list, tuple)) and o:
                items.append((o[0], o[1] if len(o) > 1 else "desc"))
            elif isinstance(o, dict):
                items.append((o.get("id") or o.get("member"), _order_direction(o)))
            elif isinstance(o, str):
                items.append((o, "desc"))
    elif isinstance(order, str):
        items = [(order, "desc")]
    else:
        items = []
    for m, direction in items:
        m = _resolve_member(m, ctx)
        if not isinstance(m, str):
            continue
        direction = "asc" if str(direction).lower().startswith("asc") else "desc"
        norm_order[m] = direction
        mem = ctx.catalog.member(m)
        if mem:   # Cube can only sort by members that are in the query
            if mem.kind == "measure" and m not in q["measures"]:
                q["measures"].append(m)
            elif mem.kind == "dimension" and mem.type != "time" and m not in q["dimensions"]:
                q["dimensions"].append(m)
            elif mem.type == "time" and not any(td.get("dimension") == m for td in q["timeDimensions"]) \
                    and m not in q["dimensions"]:
                text = text_date_twin(m, ctx.catalog)
                if text:
                    norm_order[text] = norm_order.pop(m)
                    if text not in q["dimensions"]:
                        q["dimensions"].append(text)
                else:
                    q["dimensions"].append(m)
    q["order"] = norm_order

    # limit
    lim = q.get("limit")
    try:
        lim = int(lim) if lim is not None else None
    except (TypeError, ValueError):
        lim = None
    if lim is None or lim <= 0:
        lim = ROW_LIMIT
    q["limit"] = min(lim, MAX_ROW_LIMIT)
    # "Which pitchers ..." is a list: a limit of 1 hides the rest of the answer.
    if R_PLURAL_WHICH.search(ctx.question) and not R_TOP_N.search(ctx.question):
        floor = 10 if R_LEADER.search(ctx.question) else ROW_LIMIT
        if q["limit"] < floor:
            notes.append(f"limit {q['limit']} -> {floor} (plural question)")
            q["limit"] = floor
    if ctx.rollup:
        q["limit"] = MAX_ROW_LIMIT   # every qualifying game is needed to count them

    _auto_qualified(q, ctx, notes)
    use_text_dates(q, ctx, notes)
    post_repairs(q, ctx, notes)

    unknown = [k for k in q if k not in QUERY_KEYS]
    for k in unknown:
        notes.append(f"dropped unknown key '{k}'")
        q.pop(k)
    return {k: q[k] for k in QUERY_KEYS if q.get(k) not in (None, [], {})}, notes


# ============================================================================
# VALIDATORS -- reject real mistakes with a precise hint
# ============================================================================

# (question pattern, text every matching query member must contain, label)
STAT_WORDS = [
    (r"\bearned runs?\b", "earned_runs", "earned runs"),
    (r"\bstolen bases?\b|\bsteal(s|ing)?\b|\bstole\b", "stolen_bases", "stolen bases"),
    (r"\brbis?\b|\bruns batted in\b", "rbi", "RBI"),
    (r"\bhome runs?\b|\bhomers?\b", "home_run", "home runs"),
    (r"\bdoubles\b", "doubles", "doubles"),
    (r"\btriples\b", "triples", "triples"),
    (r"\bputouts?\b", "putouts", "putouts"),
    (r"\bassists?\b", "assists", "assists"),
    (r"\b(fielding )?errors?\b", "errors", "errors"),
    (r"\bat[- ]bats?\b", "at_bats", "at-bats"),
    (r"\bpitching outs\b|\bouts (recorded|did)\b|\bouts\b", "outs", "outs recorded"),
    (r"\bfielding percentage\b", "fielding_pct", "fielding percentage"),
    (r"\bbatting average\b", "avg", "batting average"),
    (r"\bfielding chances\b", "chances", "fielding chances"),
]


def _members_hint(info: CubeInfo, kind: str) -> str:
    names = list(info.measures if kind == "measure" else info.dimensions)
    return ", ".join(names[:60])


def validate_query(q: dict, ctx: Context) -> None:
    cat, question = ctx.catalog, ctx.question
    if not q.get("measures") and not q.get("dimensions") and not any(td.get("granularity")
                                                                     for td in q.get("timeDimensions", [])):
        raise QueryError("EMPTY_QUERY", "Select at least one measure or dimension.")

    # members exist, sit in the right container, and belong to this topic's cubes
    for kind, key in (("measure", "measures"), ("dimension", "dimensions")):
        for m in q.get(key, []):
            mem = cat.member(m)
            if mem is None:
                cube = m.split(".")[0] if isinstance(m, str) and "." in m else None
                info = cat.cubes.get(cube)
                if info is None:
                    raise QueryError("UNKNOWN_MEMBER", f"'{m}' is not a member of any listed cube. "
                                                       f"Use 'cube.member' names from the CUBES list only.")
                raise QueryError("UNKNOWN_MEMBER", f"'{m}' does not exist. Valid {kind}s on {cube}: "
                                                   f"{_members_hint(info, kind)}")
    for m in query_members(q):
        if cat.member(m) is None:
            raise QueryError("UNKNOWN_MEMBER", f"'{m}' does not exist. Use 'cube.member' names from the CUBES list.")
    used = list(dict.fromkeys(m.split(".")[0] for m in query_members(q)))
    outside = [c for c in used if c not in ctx.topic.cubes]
    if outside:
        raise QueryError("CUBE_NOT_LISTED", f"{outside} are not in the CUBES list for this question. "
                                            f"Use only: {list(ctx.topic.cubes)}.")
    if not cat.same_component(used):
        raise QueryError("NO_JOIN_PATH", f"Cubes {used} can't be combined in one query. Use one cube "
                                         f"(normally {ctx.topic.primary}).")

    # filters
    for f in iter_filters(q.get("filters", [])):
        op, vals, member = f.get("operator"), f.get("values", []), f.get("member")
        if op not in VALID_OPERATORS:
            raise QueryError("INVALID_OPERATOR", f"'{op}' on {member}. Valid operators: "
                                                 f"{', '.join(sorted(VALID_OPERATORS - {'measureFilter'}))}.")
        if op not in ("set", "notSet") and not vals:
            raise QueryError("EMPTY_FILTER", f"Filter on {member} ({op}) needs values.")
        if op in ("gt", "gte", "lt", "lte", "beforeDate", "afterDate", "beforeOrOnDate", "afterOrOnDate") \
                and len(vals) != 1:
            raise QueryError("BAD_RANGE", f"{op} on {member} takes exactly one value; "
                                          f"use two filters (gte and lte) for a range.")
        if cat.is_time(member) and op not in DATE_OPERATORS | {"set", "notSet", "equals", "notEquals"}:
            raise QueryError("BAD_DATE_FILTER", f"{member} is a date: use inDateRange, beforeOrOnDate, "
                                                f"afterOrOnDate, set or notSet -- not {op}.")
        if cat.is_time(member) and op in DATE_OPERATORS | {"equals", "notEquals"} \
                and not all(R_DATE.fullmatch(v) for v in vals):
            raise QueryError("BAD_DATE_VALUE", f"{member} is a date, so its values must be 'YYYY-MM-DD' (got {vals}). "
                                               f"To test whether the date exists use operator set / notSet.")
        if op in ("inDateRange", "notInDateRange"):
            if len(vals) != 2 or not all(R_DATE.fullmatch(v) for v in vals):
                raise QueryError("BAD_DATE_RANGE", f"inDateRange on {member} needs two 'YYYY-MM-DD' dates.")
            if not cat.is_time(member):
                raise QueryError("BAD_DATE_RANGE", f"{member} is not a date; filter it with gte/lte or equals.")
    for td in q.get("timeDimensions", []):
        if not cat.is_time(td.get("dimension", "")):
            raise QueryError("NOT_A_TIME_DIMENSION", f"{td.get('dimension')} is not a date dimension; "
                                                     f"put it in dimensions or filters instead.")

    # intent checks -------------------------------------------------------
    year_in_q = bool(R_YEAR.search(question))
    relative = bool(R_RELATIVE_YEAR.search(question))
    year_filtered = any(
        (f.get("member", "").split(".")[-1] in YEAR_MEMBERS) or cat.is_time(f.get("member", ""))
        for f in iter_filters(q.get("filters", []))) or any(td.get("dateRange") for td in q.get("timeDimensions", []))
    if year_in_q and not year_filtered and ctx.topic.name not in ("data_quality", "people") \
            and ctx.topic.primary != "gold_batter_pitcher_career":
        years = sorted(set(m.group(0) for m in R_YEAR.finditer(question)))
        raise QueryError("MISSING_YEAR_FILTER", f"The question names {years} but no season/date filter is present. "
                                                f"Filter the cube's season (or date) member.")
    if not year_in_q and not relative:
        literal_year = [f for f in iter_filters(q.get("filters", []))
                        if f.get("member", "").split(".")[-1] in YEAR_MEMBERS
                        and any(R_YEAR.fullmatch(v) for v in f.get("values", []))]
        if literal_year:
            raise QueryError("UNREQUESTED_YEAR_FILTER", "The question names no year, so remove the season/year "
                                                        "filter -- it silently drops every other season.")

    # people: roles come from the is_* flags (a debut-date filter alone counts everyone)
    if ctx.topic.name == "people":
        flags = {f.get("member", "").split(".")[-1] for f in iter_filters(q.get("filters", []))}
        roles = [("coach", "is_coach"), ("manager", "is_manager")]
        wanted = [flag for word, flag in roles if re.search(rf"\b{word}(e?s)?\b", question, re.I)]
        if wanted and not flags & set(wanted):
            raise QueryError("MISSING_ROLE_FILTER", f"The question is about {' / '.join({'is_coach': 'coaches', 'is_manager': 'managers'}[w] for w in wanted)}: "
                                                    f"filter dim_person.{' / dim_person.'.join(wanted)} equals \"1\" "
                                                    f"(several roles: wrap them in {{\"or\": [...]}}).")
        if wanted and re.search(r"\bplayers?\b", question, re.I) and "is_player" not in flags:
            raise QueryError("MISSING_ROLE_FILTER", "The question is about PLAYERS who held another role: add "
                                                    "{\"member\": \"dim_person.is_player\", \"operator\": \"equals\", "
                                                    "\"values\": [\"1\"]} next to the role filter.")

    string_dims = [d for d in q.get("dimensions", []) if (cat.member(d) or Member("", "", "", "", "")).type == "string"
                   and d.split(".")[-1] not in GAME_ID_SHORTS]
    if R_WHICH.search(question) and q.get("measures") and not string_dims \
            and not re.search(r"\bwhat (was|is|were|are)\b", question, re.I):
        raise QueryError("MISSING_NAME_DIMENSION", "The question asks WHICH/WHO, so the answer needs a name: add the "
                                                   "name dimension (player_name, team_name, ...) to \"dimensions\" "
                                                   "and order by the stat.")

    if R_HOW_MANY.search(question) and not q.get("measures") and not any(k == "distinct_count" for k, _ in ctx.post) \
            and not any((cat.member(d) or Member("", "", "", "", "")).type == "number" for d in q.get("dimensions", [])):
        raise QueryError("MISSING_MEASURE", "\"How many / total\" needs a measure in \"measures\" (count or the "
                                            "stat's measure), not only a list of rows.")

    # "Who led ALL pitchers in saves" is a leader question, not a full list.
    if R_EVERY.search(question) and not R_TOP_N.search(question) and not R_LEADER.search(question) \
            and q.get("order") and q.get("limit", ROW_LIMIT) < 10:
        raise QueryError("UNWANTED_LIMIT", "The question asks for each/every/all, so return the full list: "
                                           "remove the small limit.")

    # the stat the question asks about must be in the query (league home runs
    # came back for "stolen bases by second basemen", runs allowed for "outs")
    if ctx.topic.name in ("player_games", "player_batting", "player_pitching"):
        used_members = " ".join(query_members(q)).lower()
        for rx, key, label in STAT_WORDS:
            if re.search(rx, question, re.I) and key not in used_members:
                raise QueryError("MISSING_STAT", f"The question asks about {label}, but no member of the query is "
                                                 f"about {label}. Use the {label} measure (a name containing "
                                                 f"'{key}').")

    # entities named in the question must survive into the filters
    values = filter_values_text(q)
    same_division = bool(re.search(r"\b(same|share[sd]?)\b.*\b(division|league)\b", question, re.I))
    for team in ([] if same_division else ctx.route.teams):
        nick = team.split()[-1].lower() if team != "Athletics" else "athletics"
        if team == "Boston Red Sox":
            nick = "red sox"
        elif team == "Chicago White Sox":
            nick = "white sox"
        elif team == "Toronto Blue Jays":
            nick = "blue jays"
        if nick not in values and team.lower() not in values:
            raise QueryError("NAMED_TEAM_MISSING", f"The question names the {team} but no filter mentions them. "
                                                   f"Add a team filter (contains \"{team.split()[-1]}\").")
    if ctx.topic.name in ("player_batting", "player_pitching", "player_games", "matchup", "arsenal"):
        for person in ctx.route.persons:
            last = strip_accents(person.split()[-1]).lower().rstrip(".")
            if last in ("jr", "sr", "ii", "iii") and len(person.split()) > 2:
                last = strip_accents(person.split()[-2]).lower()
            if last and last not in values:
                raise QueryError("NAMED_PLAYER_MISSING", f"The question names {person} but no filter mentions them. "
                                                         f"Filter the name member with contains \"{person}\".")


# ============================================================================
# CUBE EXECUTION
# ============================================================================

class CubeError(RuntimeError):
    def __init__(self, message: str, resource: bool = False):
        super().__init__(message)
        self.resource = resource


_RESOURCE_RE = re.compile(r"timed out|timeout|insufficient system memory|resource pool|deadlock|"
                          r"connection (reset|refused|closed)|ECONNRESET", re.IGNORECASE)
# Failures in Cube's own machinery (pre-aggregation builds, Cube Store,
# timeouts). The same query would fail again, and so would any rewrite of it,
# so the pipeline stops instead of asking the model for another query.
_INFRA_RE = re.compile(r"CUBE_TIMEOUT|CUBE_UNREACHABLE|error during create table|pre_aggregations|"
                       r"pre-aggregation|cube ?store|remote_fs", re.IGNORECASE)


def cube_load(query: dict, timeout_seconds: int) -> dict:
    """POST /load, polling while Cube answers {"error": "Continue wait"}."""
    deadline = time.monotonic() + timeout_seconds
    delay = 1.0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CubeError(f"CUBE_TIMEOUT: no result after {timeout_seconds}s (Cube kept answering "
                            f"'Continue wait' -- usually a pre-aggregation still building)", resource=True)
        try:
            resp = httpx.post(f"{CUBE_REST_API_URL}/load", json={"query": query}, headers=cube_headers(),
                              timeout=max(5.0, min(remaining, 60.0)))
        except httpx.HTTPError as e:
            raise CubeError(f"CUBE_UNREACHABLE: {e}", resource=True) from e
        try:
            body = resp.json()
        except ValueError:
            raise CubeError(f"CUBE_BAD_RESPONSE ({resp.status_code}): {resp.text[:400]}")
        err = body.get("error")
        if err == "Continue wait":
            time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
            delay = min(delay * 1.5, 5.0)
            continue
        if resp.status_code >= 400 or err:
            msg = str(err or body)[:1500]
            raise CubeError(f"CUBE_REJECTED ({resp.status_code}): {msg}", resource=bool(_RESOURCE_RE.search(msg)))
        return body


def run_query(query: dict) -> dict:
    """Execute, retrying the SAME query once (with backoff) on a resource
    error -- regenerating it with the LLM would not help."""
    try:
        return cube_load(query, CUBE_TIMEOUT_SECONDS)
    except CubeError as e:
        if not e.resource:
            raise
        backoff = 3.0 + random.uniform(0, 1.0)
        logger.warning(f"Cube resource error, retrying same query in {backoff:.1f}s: {e}")
        time.sleep(backoff)
        return cube_load(query, CUBE_RESOURCE_RETRY_TIMEOUT_SECONDS)


def _sql_literal(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, (int, float)):
        return str(v)
    return "N'" + str(v).replace("'", "''") + "'"


def inline_params(sql: str, params: List[Any]) -> str:
    """Put Cube's bound parameters into the SQL text so it can be pasted into
    SSMS. SQL Server placeholders from Cube look like @_1, @_2 ...; '?' and $1
    are handled too in case another driver is used."""
    params = list(params or [])
    if not params:
        return sql
    if re.search(r"@_\d+", sql):
        return re.sub(r"@_(\d+)\b", lambda m: _sql_literal(params[int(m.group(1)) - 1])
                      if int(m.group(1)) <= len(params) else m.group(0), sql)
    if re.search(r"\$\d+", sql):
        return re.sub(r"\$(\d+)\b", lambda m: _sql_literal(params[int(m.group(1)) - 1])
                      if int(m.group(1)) <= len(params) else m.group(0), sql)
    it = iter(params)
    return re.sub(r"\?", lambda m: _sql_literal(next(it, None)), sql)


def cube_sql(query: dict, timeout: float = 30.0) -> dict:
    """Ask Cube which SQL it runs for a query (Cube's /v1/sql endpoint).
    Returns {"sql": text with parameters filled in, "sql_raw": text with
    placeholders, "params": [...], "pre_aggregation": table name or ""}."""
    url = f"{CUBE_REST_API_URL}/sql"
    try:
        resp = httpx.get(url, params={"query": json.dumps(query)}, headers=cube_headers(), timeout=timeout)
        body = resp.json()
    except (httpx.HTTPError, ValueError) as e:
        raise CubeError(f"CUBE_SQL_FAILED: {e}") from e
    if resp.status_code >= 400 or body.get("error"):
        raise CubeError(f"CUBE_SQL_FAILED ({resp.status_code}): {str(body.get('error', body))[:800]}")
    info = body.get("sql") or {}
    raw = info.get("sql") or ["", []]
    text, params = (raw[0], raw[1]) if isinstance(raw, list) and len(raw) == 2 else (str(raw), [])
    pre = info.get("preAggregations") or []
    pre_name = ", ".join(str(p.get("tableName") or p.get("preAggregationId") or "") for p in pre if isinstance(p, dict))
    return {"sql": inline_params(text, params), "sql_raw": text, "params": params, "pre_aggregation": pre_name}


# ---- SQL Server date fallback ------------------------------------------------
# Cube's SQL Server driver can't return time dimensions ({"nanosecondsDelta":0} or
# null, Cube issue #9488). When that happens the app runs the SQL Cube generated
# (from /v1/sql) on SQL Server itself and copies the dates into the rows.
# Needs pyodbc and MSSQL_* (or SQL_CONNECTION_STRING) in .env; skipped otherwise.

def _odbc_value(v: str) -> str:
    if any(ch in v for ch in ";{}") or v != v.strip():
        return "{" + v.replace("}", "}}") + "}"
    return v


def mssql_connection_string() -> str:
    full = os.environ.get("SQL_CONNECTION_STRING", "").strip()
    if full:
        return full
    server = os.environ.get("MSSQL_SERVER", "").strip()
    if not server:
        return ""
    driver = os.environ.get("MSSQL_DRIVER", "ODBC Driver 17 for SQL Server").strip().strip("{}")
    parts = [f"DRIVER={{{driver}}}", f"SERVER={_odbc_value(server)}"]
    if os.environ.get("MSSQL_DATABASE", "").strip():
        parts.append(f"DATABASE={_odbc_value(os.environ['MSSQL_DATABASE'].strip())}")
    if os.environ.get("MSSQL_TRUSTED_CONNECTION", "no").strip().lower() in ("yes", "true", "1"):
        parts.append("Trusted_Connection=yes")
    else:
        parts.append(f"UID={_odbc_value(os.environ.get('MSSQL_USERNAME', '').strip())}")
        parts.append(f"PWD={_odbc_value(os.environ.get('MSSQL_PASSWORD', ''))}")
    if os.environ.get("MSSQL_TRUST_SERVER_CERTIFICATE", "yes").strip().lower() in ("yes", "true", "1"):
        parts.append("TrustServerCertificate=yes")
    return ";".join(parts)


DATE_FALLBACK = os.environ.get("DATE_FALLBACK_SQLSERVER", "yes").strip().lower() in ("yes", "true", "1")
_WRITE_SQL = re.compile(r"\b(insert|update|delete|merge|drop|alter|create|truncate|exec|execute|grant|revoke)\b", re.I)


def _datetimeoffset(value: bytes):
    # SQL_SS_TIMESTAMPOFFSET (-155): pyodbc has no converter for it. Keep the
    # calendar date as stored (Cube wraps dates in TODATETIMEOFFSET(x, 0)).
    import struct
    t = struct.unpack("<6hI2h", value)
    return f"{t[0]:04d}-{t[1]:02d}-{t[2]:02d}"


def run_sqlserver(sql: str, max_rows: int = 5000) -> List[dict]:
    """Run a read-only statement on SQL Server; rows keyed by column alias."""
    conn_str = mssql_connection_string()
    if not conn_str:
        raise RuntimeError("SQL Server not configured (MSSQL_SERVER / SQL_CONNECTION_STRING)")
    body = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip()
    if not re.match(r"(?is)^(select|with)\b", body) or _WRITE_SQL.search(re.sub(r"'(?:[^']|'')*'", "''", body)):
        raise RuntimeError("not a read-only SELECT; not run")
    import pyodbc   # ImportError is handled by the caller
    conn = pyodbc.connect(conn_str, timeout=10, autocommit=True)
    try:
        conn.add_output_converter(-155, _datetimeoffset)
        conn.timeout = CUBE_TIMEOUT_SECONDS
        cur = conn.cursor()
        cur.execute(body)
        cols = [d[0] for d in cur.description or []]
        return [dict(zip(cols, r)) for r in cur.fetchmany(max_rows)]
    finally:
        conn.close()


def _alias_member(alias: str, members: List[str]) -> Optional[str]:
    """'gold_x__first_faced_date' or 'gold_x__first_faced_date_day' -> member."""
    a = str(alias).strip('"[]').lower()
    for m in members:
        base = m.replace(".", "__").lower()
        if a == base or (a.startswith(base + "_") and a[len(base) + 1:] in GRANULARITIES):
            return m
    return None


def _date_text(v: Any) -> Optional[str]:
    if v is None:
        return None
    if hasattr(v, "isoformat"):
        return v.isoformat()[:10]
    return _parse_date(v)


def fill_dates_from_sqlserver(query: dict, rows: List[dict], unusable: set, catalog: "Catalog",
                              runner: Callable[[str], List[dict]] = None,
                              sql_for: Callable[[dict], dict] = None) -> set:
    """Fill the unusable date columns of Cube's rows from SQL Server. Returns
    the members filled. Rows are matched on their other dimension values, or by
    position when the row counts agree."""
    if not DATE_FALLBACK and runner is None:
        return set()
    if runner is None and not mssql_connection_string():
        return set()
    runner = runner or run_sqlserver
    sql_for = sql_for or cube_sql
    try:
        info = sql_for(query)
        if info.get("pre_aggregation"):
            logger.info("date fallback skipped: query uses a pre-aggregation")
            return set()
        sql_rows = runner(info["sql"])
    except ImportError:
        logger.warning("date fallback skipped: pyodbc is not installed (pip install pyodbc)")
        return set()
    except Exception as e:   # never fail the answer because of the fallback
        logger.warning(f"date fallback failed: {e}")
        return set()
    if not sql_rows:
        return set()
    wanted = list(unusable)
    keys = [d for d in query.get("dimensions", []) if d not in unusable and d in rows[0]]
    members = wanted + keys
    mapped = []
    for r in sql_rows:
        m = {}
        for alias, v in r.items():
            mem = _alias_member(alias, members)
            if mem:
                m[mem] = v
        mapped.append(m)
    if not any(w in mapped[0] for w in wanted):
        logger.warning(f"date fallback: no column for {wanted} in {list(sql_rows[0])}")
        return set()

    def key_of(r):
        return tuple("" if r.get(k) is None else str(r.get(k)) for k in keys)

    by_key: Dict[tuple, List[dict]] = {}
    for m in mapped:
        by_key.setdefault(key_of(m), []).append(m)
    unique = keys and all(len(v) == 1 for v in by_key.values())
    filled = set()
    for i, r in enumerate(rows):
        src = None
        if unique:
            src = (by_key.get(key_of(r)) or [None])[0]
        elif len(mapped) == len(rows):
            src = mapped[i]
        if not src:
            continue
        for w in wanted:
            v = _date_text(src.get(w))
            if v is not None:
                r[w] = v
                filled.add(w)
    return filled


def _parse_date(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):   # epoch seconds / milliseconds
        try:
            secs = raw / 1000.0 if raw > 1e11 else raw
            return datetime.utcfromtimestamp(secs).date().isoformat()
        except (OverflowError, OSError, ValueError):
            return str(raw)
    if isinstance(raw, str) and raw.strip():
        s = raw.strip()
        if len(s) >= 10 and s[4] == "-" and s[7] == "-":
            return s[:10]
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00")).date().isoformat()
        except ValueError:
            return s
    if isinstance(raw, dict):
        # Cube's SQL Server driver serializes a JS Date as {"nanosecondsDelta": 0}
        # (Cube issue #9488). That dict holds no date at all -- the old code took
        # its first number (0) as epoch seconds and showed 1970-01-01.
        for k in ("value", "raw", "date", "$date", "iso", "string"):
            if isinstance(raw.get(k), str) and raw[k].strip():
                return _parse_date(raw[k])
    logger.warning(f"Unusable date value from Cube: {raw!r}")
    return None


def tidy_rows(query: dict, body: dict, catalog: Catalog) -> Tuple[List[dict], List[dict], List[str]]:
    """Collapse '<member>.<granularity>' keys into '<member>', format dates,
    and describe the columns (key, title, kind) for the UI."""
    rows = body.get("data", []) or []
    warnings = []
    time_members = {td["dimension"]: td.get("granularity") for td in query.get("timeDimensions", [])
                    if td.get("granularity")}
    raw_dates = {d for d in query.get("dimensions", []) if catalog.is_time(d)}
    out = []
    unusable = set()
    for row in rows:
        new = {}
        for k, v in row.items():
            base = k
            for m, g in time_members.items():
                if k == f"{m}.{g}" or k == m:
                    base = m
            if base in time_members:
                if base in new and new[base] is not None:
                    continue
                v = _parse_date(v)
                if v is None:
                    unusable.add(base)
            elif base in raw_dates and v is not None:
                v = _parse_date(v)
                if v is None:
                    unusable.add(base)
            elif isinstance(v, (dict, list)):
                # any other object Cube couldn't serialize: never show raw JSON
                logger.warning(f"Unusable value from Cube for {base}: {v!r}")
                v = None
                unusable.add(base)
            new[base] = v
        out.append(new)
    if unusable and out:
        filled = fill_dates_from_sqlserver(query, out, unusable, catalog)
        if filled:
            warnings.append(f"Dates for {sorted(filled)} read from SQL Server: Cube can't return dates "
                            f"from SQL Server (Cube issue #9488).")
            unusable -= filled
    if unusable:
        warnings.append(f"Cube returned no usable date for {sorted(unusable)} (shown as empty). "
                        f"Cube's SQL Server driver can't return dates (Cube issue #9488): add a string "
                        f"twin such as first_faced_day to the cube, or set MSSQL_* in .env so the app "
                        f"can read the dates from SQL Server.")
    order = list(time_members) + query.get("dimensions", []) + query.get("measures", [])
    keys = list(dict.fromkeys([k for k in order if not out or k in out[0]] + (list(out[0]) if out else [])))
    columns = []
    for k in keys:
        mem = catalog.member(k)
        columns.append({"key": k, "title": (mem.title if mem and mem.title else k.split(".")[-1].replace("_", " ")),
                        "kind": mem.kind if mem else "dimension", "format": mem.format if mem else ""})
    return out, columns, warnings


def result_warnings(rows: List[dict], query: dict) -> List[str]:
    w = []
    if not rows:
        vals = [f"{f.get('member')} {f.get('operator')} {f.get('values')}"
                for f in iter_filters(query.get("filters", [])) if f.get("values")]
        w.append("0 rows returned -- check the filter values: " + "; ".join(vals) if vals else "0 rows returned.")
    elif len(rows) >= query.get("limit", ROW_LIMIT) and query.get("limit", ROW_LIMIT) >= ROW_LIMIT:
        w.append(f"Result hit the {query.get('limit')} row limit and may be truncated.")
    if rows:
        for k in rows[0]:
            if all(r.get(k) is None for r in rows):
                w.append(f"Column '{k}' is empty in every row.")
    return w


# ============================================================================
# PIPELINE
# ============================================================================

class PipelineError(RuntimeError):
    def __init__(self, message: str, attempts: List[dict]):
        super().__init__(message)
        self.attempts = attempts


@dataclass
class Answer:
    question: str
    route: Route
    query: dict
    rows: List[dict]
    columns: List[dict]
    warnings: List[str]
    source: str
    attempts: List[dict]
    time_llm: float
    time_db: float


def rollup_games(query: dict, rows: List[dict], columns: List[dict], question: str
                 ) -> Tuple[List[dict], List[dict], List[str]]:
    """Rows are one per (name x game) that met the threshold; count the games
    per name ("how many times", "multiple games", "in how many games")."""
    warns = []
    if len(rows) >= query.get("limit", MAX_ROW_LIMIT):
        warns.append(f"{len(rows)} qualifying player-games hit the row limit; counts may be low.")
    group = [c["key"] for c in columns if c["kind"] == "dimension"
             and c["key"].split(".")[-1] in ROLLUP_GROUP_SHORTS]
    counts: Dict[tuple, int] = {}
    for r in rows:
        k = tuple(r.get(g) for g in group)
        counts[k] = counts.get(k, 0) + 1
    out = [{**dict(zip(group, k)), "games": n} for k, n in counts.items()] if rows else \
        ([] if group else [{"games": 0}])
    if re.search(r"\bmultiple\b|\bmore than once\b|\bseveral\b|\btwice\b", question, re.I):
        out = [o for o in out if o["games"] > 1]
    out.sort(key=lambda o: o["games"], reverse=True)
    singular = R_WHICH.search(question) and not R_PLURAL_WHICH.search(question)
    if out and group and singular and re.search(r"\bmost\b", question, re.I):
        top = out[0]["games"]
        out = [o for o in out if o["games"] == top]   # keep ties
    cols = [c for c in columns if c["key"] in group] + \
        [{"key": "games", "title": "games", "kind": "measure", "format": ""}]
    return out, cols, warns


# Stats some questions ask for that no cube has. When the catalog has no member for
# the stat, the question is answered "not in the data" at once instead of spending
# three LLM attempts on UNKNOWN_MEMBER errors (Kershaw / Goldschmidt double plays).
UNSUPPORTED_STATS = [
    (re.compile(r"\b(ground(ed|s)? into (a )?double plays?|double plays?|gidp)\b", re.I),
     ("double_play", "gidp", "grounded_into"), "double plays"),
]


def unsupported_stat(catalog: Catalog, question: str) -> Optional[str]:
    """Name of a stat the question needs that no cube in the catalog has, else None."""
    names = [m.lower() for info in catalog.cubes.values()
             for m in list(info.measures) + list(info.dimensions)]
    for rx, keys, label in UNSUPPORTED_STATS:
        if rx.search(question) and not any(k in n for n in names for k in keys):
            return label
    return None


def answer_question(catalog: Catalog, question: str, llm: Callable[[str], str] = None,
                    executor: Callable[[dict], dict] = None, max_retries: int = None) -> Answer:
    missing = unsupported_stat(catalog, question)
    if missing:
        raise PipelineError(f"NOT_IN_DATA: the cubes have no {missing} data, so this question "
                            f"can't be answered.", [])
    route = route_question(question)
    ans = _answer(catalog, question, route, llm, executor, max_retries)
    # A named player with no rows on one gold player cube is usually on the
    # other one (Logan Webb's "strike percentage" routed to batting).
    other = {"player_batting": "player_pitching", "player_pitching": "player_batting"}.get(route.topic)
    if not ans.rows and other and route.persons:
        alt_route = Route(other, f"fallback: 0 rows on {route.topic}", route.persons, route.teams)
        try:
            alt = _answer(catalog, question, alt_route, llm, executor, max_retries)
        except PipelineError as e:
            logger.info(f"fallback to {other} failed: {e}")
            return ans
        if alt.rows:
            alt.attempts = ans.attempts + alt.attempts
            alt.time_llm = round(ans.time_llm + alt.time_llm, 3)
            alt.time_db = round(ans.time_db + alt.time_db, 3)
            alt.warnings.insert(0, f"No rows on {route.topic}; answered from {other}.")
            return alt
    return ans


def _answer(catalog: Catalog, question: str, route: Route, llm: Callable[[str], str] = None,
            executor: Callable[[dict], dict] = None, max_retries: int = None) -> Answer:
    llm = llm or call_llm
    executor = executor or run_query
    max_retries = max_retries or MAX_RETRIES
    topic = TOPICS[route.topic]
    ctx = Context(catalog, topic, question, route)
    attempts: List[dict] = []
    t_llm = t_db = 0.0

    def execute(query: dict, source: str, notes: Optional[List[str]] = None) -> Answer:
        nonlocal t_db
        t0 = time.time()
        body = executor(query)
        t_db += time.time() - t0
        rows, columns, warns = tidy_rows(query, body, catalog)
        warns = [n[len("warn: "):] for n in (notes or []) if n.startswith("warn: ")] + warns
        if ctx.post and rows:
            rows, columns, extra = apply_post(ctx, rows, columns)
            warns += extra
        if ctx.rollup:
            empty = result_warnings(rows, query) if not rows else []
            rows, columns, extra = rollup_games(query, rows, columns, question)
            warns += extra + empty
        else:
            warns += result_warnings(rows, query)
        return Answer(question, route, query, rows, columns, warns, source,
                      attempts, round(t_llm, 3), round(t_db, 3))

    # 0) "most players with at least N <stat>": fixed query + Python count
    spec = threshold_spec(question)
    if spec and catalog.cubes.get("dim_player_stats") and route.topic == "player_games":
        query = threshold_query(spec, question)
        t0 = time.time()
        body = executor(query)
        t_db += time.time() - t0
        rows, columns, warns = tidy_rows(query, body, catalog)
        rows, columns, extra = threshold_rollup(spec, query, rows, question)
        attempts.append({"attempt": 0, "stage": "rule", "query": query,
                         "repairs": ["players counted per team in Python (two-level aggregation)"]})
        return Answer(question, route, query, rows, columns, warns + extra, "rule", attempts,
                      round(t_llm, 3), round(t_db, 3))

    ctx.opening_day = resolve_opening_day(question, executor)

    # 1) a saved, verified example for (practically) the same question
    for ratio, ex in similar_examples(question, topic.name, k=1, min_ratio=0.97):
        try:
            ctx.post = []
            q, ex_notes = repair_query(json.loads(json.dumps(ex["query"])), ctx)
            validate_query(q, ctx)
            return execute(q, "example", ex_notes)
        except (QueryError, CubeError) as e:
            attempts.append({"attempt": 0, "stage": "example", "error": str(e)})

    # 2) generate
    hint = f"\nNOTE: Opening Day {R_YEAR.search(question).group(0)} was {ctx.opening_day}." if ctx.opening_day else ""
    started = time.time()
    for i in range(1, max_retries + 1):
        # The HTTP middleware gives up at REQUEST_TIMEOUT_SECONDS but cannot stop this
        # thread, which kept calling Ollama and stacked up load ("LLM request failed:
        # timed out" for 6 questions in a row). Stop starting new attempts in time.
        if i > 1 and time.time() - started > LLM_BUDGET_SECONDS:
            attempts.append({"attempt": i, "stage": "llm", "error": f"LLM time budget of {LLM_BUDGET_SECONDS}s used up"})
            break
        prompt = build_prompt(catalog, question, topic, hint)
        rec: Dict[str, Any] = {"attempt": i, "prompt_chars": len(prompt)}
        t0 = time.time()
        try:
            raw = llm(prompt)
        except LLMError as e:
            t_llm += time.time() - t0
            rec.update(stage="llm", error=str(e))
            attempts.append(rec)
            if _UNREACHABLE_RE.search(str(e)):
                # Ollama is down (WinError 10065 / connection refused): retrying the
                # same host three times in 0.2s only produced three identical errors.
                if i < max_retries:
                    time.sleep(LLM_UNREACHABLE_BACKOFF_SECONDS)
                    continue
                raise PipelineError(f"Ollama is unreachable at {OLLAMA_BASE_URL} ({e}). "
                                    f"Start Ollama / check the network, then retry.", attempts)
            if "timed out" in str(e).lower() and time.time() - started > LLM_BUDGET_SECONDS / 2:
                break   # a second timeout would push the request past the HTTP timeout
            hint += "\n\n(The previous model call failed before answering; just answer again.)" \
                if "model call failed" not in hint else ""
            continue
        t_llm += time.time() - t0
        rec["raw"] = raw[:2000]
        query = None
        try:
            parsed = parse_json_query(extract_json_object(raw))
            ctx.post = []
            query, notes = repair_query(parsed, ctx)
            rec["query"], rec["repairs"] = query, notes
            validate_query(query, ctx)
            ans = execute(query, "llm", notes)
            attempts.append(rec)
            if AUTO_SAVE_EXAMPLES and ans.rows and not ans.warnings:
                save_example(question, topic.name, query)
            return ans
        except QueryError as e:
            rec.update(stage="validate", error=str(e))
        except CubeError as e:
            rec.update(stage="cube", error=str(e))
            if _INFRA_RE.search(str(e)):
                attempts.append(rec)
                logger.warning(f"[{topic.name}] Cube infrastructure error, not retrying: {e}")
                raise PipelineError(
                    "Cube could not run the query -- this is a Cube/pre-aggregation problem, not a query "
                    f"problem, so it was not retried ({str(e)[:400]})", attempts)
        attempts.append(rec)
        logger.warning(f"[{topic.name}] attempt {i} failed: {rec.get('error')}")
        prev = json.dumps(query) if query else rec.get("raw", "")[:600]
        hint = (f"\n\nYOUR PREVIOUS ANSWER FAILED.\nPrevious query: {prev}\nProblem: {rec['error']}\n"
                f"Fix that problem and return the corrected JSON object.")
    raise PipelineError(f"No valid query after {max_retries} attempts "
                        f"(last error: {attempts[-1].get('error') if attempts else 'none'})", attempts)


# ============================================================================
# APP
# ============================================================================

class QuestionRequest(BaseModel):
    question: str


class ExampleRequest(BaseModel):
    question: str
    query: dict
    topic: Optional[str] = None


class State:
    catalog: Optional[Catalog] = None
    catalog_error: str = ""
    loaded_at: str = ""
    stats = {"calls": 0, "ok": 0, "failed": 0, "total_seconds": 0.0}


STATE = State()


def load_catalog() -> None:
    """Cube /meta first (it is what Cube will actually accept); the YAML
    folder fills in descriptions, or stands in when Cube is unreachable."""
    yaml_cat, errors = None, []
    if CUBES_DIR:
        try:
            yaml_cat = load_catalog_from_yaml(CUBES_DIR)
        except Exception as e:
            errors.append(f"YAML ({CUBES_DIR}): {e}")
    meta_cat = None
    for attempt in range(3):
        try:
            meta_cat = load_catalog_from_meta()
            break
        except Exception as e:
            err = str(e)
            if attempt == 2 or "Compile error" in err:
                errors.append(f"Cube /meta: {err}")
                break
            time.sleep(2)
    if meta_cat:
        if yaml_cat:
            merge_yaml_descriptions(meta_cat, yaml_cat)
        STATE.catalog = meta_cat
    elif yaml_cat:
        STATE.catalog = yaml_cat
        logger.warning("Cube /meta unavailable -- using the YAML catalog; queries will still fail until Cube is up")
    else:
        STATE.catalog = None
    STATE.catalog_error = " | ".join(errors)
    STATE.loaded_at = datetime.now().isoformat(timespec="seconds")
    if STATE.catalog:
        missing = sorted({c for t in TOPICS.values() for c in t.cubes} - set(STATE.catalog.cubes))
        logger.info(f"Catalog: {len(STATE.catalog.cubes)} cubes from {STATE.catalog.source}"
                    + (f"; topic cubes missing: {missing}" if missing else ""))
        if missing:
            STATE.catalog_error = (STATE.catalog_error + " | " if STATE.catalog_error else "") + \
                f"cubes used by topics but not in the catalog: {missing}"
    else:
        logger.error(f"No catalog loaded: {STATE.catalog_error}")


def _warm_model() -> None:
    try:
        httpx.post(f"{OLLAMA_BASE_URL}/api/generate",
                   json={"model": OLLAMA_MODEL, "prompt": "hi", "stream": False, "keep_alive": "30m",
                         "options": {"num_predict": 1, "num_ctx": 128}}, timeout=120)
        logger.info(f"Ollama model {OLLAMA_MODEL} warm")
    except Exception as e:
        logger.warning(f"Ollama warm-up failed (non-fatal): {e}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("=" * 60 + "\nStarting MLB AI (Cube JSON edition)")
    await asyncio.to_thread(load_catalog)
    threading.Thread(target=_warm_model, daemon=True).start()
    src = STATE.catalog.source if STATE.catalog else "NONE"
    print(f"  Catalog: {len(STATE.catalog.cubes) if STATE.catalog else 0} cubes from {src}"
          + (f"\n  WARNING: {STATE.catalog_error}" if STATE.catalog_error else ""))
    print(f"  Cube: {CUBE_REST_API_URL}\n  Ollama: {OLLAMA_BASE_URL} ({OLLAMA_MODEL})\n"
          f"  Saved examples: {len(load_examples())} ({EXAMPLES_FILE})")
    yield
    logger.info("Shutting down")


app = FastAPI(title="MLB AI Query (Cube)", lifespan=lifespan)


@app.middleware("http")
async def timeout_middleware(request: Request, call_next):
    try:
        return await asyncio.wait_for(call_next(request), timeout=REQUEST_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        return JSONResponse({"error": f"Request timed out after {REQUEST_TIMEOUT_SECONDS}s"}, status_code=504)


def _route_info(route: Route) -> dict:
    topic = TOPICS[route.topic]
    return {"domain": route.topic, "topic": route.topic, "cubes": list(topic.cubes), "reason": route.reason,
            "persons": route.persons, "teams": route.teams}


def _catalog_or_error() -> Catalog:
    if STATE.catalog is None:
        raise RuntimeError(f"No cube catalog loaded ({STATE.catalog_error or 'unknown error'}). "
                           f"Fix Cube or CUBES_DIR, then POST /reload.")
    return STATE.catalog


# ---------------------------------------------------------------------------
# Query endpoints
# ---------------------------------------------------------------------------

@app.post("/ask")
def ask(req: QuestionRequest):
    start = time.time()
    STATE.stats["calls"] += 1
    question = req.question.strip()
    try:
        catalog = _catalog_or_error()
        ans = answer_question(catalog, question)
        total = round(time.time() - start, 3)
        STATE.stats["ok"] += 1
        STATE.stats["total_seconds"] += total
        logger.info(f"OK [{ans.route.topic}] {question!r} rows={len(ans.rows)} llm={ans.time_llm}s db={ans.time_db}s")
        # The SQL Server query Cube ran for this answer (best effort: an
        # answer is still returned if Cube's /sql endpoint fails).
        try:
            translated = cube_sql(ans.query)
            sql_server, sql_error = translated["sql"], ""
            pre_aggregation = translated["pre_aggregation"]
        except CubeError as e:
            sql_server, sql_error, pre_aggregation = "", str(e), ""
        return {
            "question": question,
            "sql": json.dumps(ans.query, indent=2),   # kept for older clients: the Cube JSON query
            "sql_server": sql_server,
            "sql_server_error": sql_error,
            "pre_aggregation": pre_aggregation,
            "query": ans.query,
            "source": ans.source,
            "answer": ans.rows,
            "columns": ans.columns,
            "row_count": len(ans.rows),
            "warnings": ans.warnings,
            "parser": _route_info(ans.route),
            "attempts": [{k: v for k, v in a.items() if k != "raw"} for a in ans.attempts],
            "time_llm": ans.time_llm, "time_db": ans.time_db, "time_total": total,
            "app_version": APP_VERSION,
        }
    except PipelineError as e:
        STATE.stats["failed"] += 1
        logger.error(f"FAILED {question!r}: {e}")
        return {"error": str(e), "question": question, "parser": _route_info(route_question(question)),
                "attempts": e.attempts, "time_total": round(time.time() - start, 3)}
    except Exception as e:
        STATE.stats["failed"] += 1
        logger.error(f"FAILED {question!r}: {e}", exc_info=True)
        return {"error": str(e), "question": question, "time_total": round(time.time() - start, 3)}


@app.post("/ask/compare")
def ask_compare():
    return JSONResponse({"error": "Removed: the SQL-API path no longer exists. Use POST /ask."}, status_code=410)


@app.post("/reflect/query")
def reflect_query(req: QuestionRequest):
    """Routing and the exact prompt for a question, without calling the
    model or Cube."""
    try:
        catalog = _catalog_or_error()
        route = route_question(req.question)
        topic = TOPICS[route.topic]
        prompt = build_prompt(catalog, req.question, topic)
        return {"question": req.question, "parser": _route_info(route),
                "similar_examples": [{"score": round(s, 3), "question": e["question"]}
                                     for s, e in similar_examples(req.question, topic.name, k=5, min_ratio=0.4)],
                "prompt_chars": len(prompt), "prompt_tokens_est": len(prompt) // 4, "prompt": prompt}
    except Exception as e:
        return {"error": str(e), "question": req.question}


@app.post("/sql")
def translate_query(query: dict):
    """SQL Server text Cube runs for a Cube JSON query (nothing is executed).
    Body: the Cube query itself, or {"query": {...}}."""
    try:
        if set(query) == {"query"} and isinstance(query["query"], dict):
            query = query["query"]
        return cube_sql(query)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=400)


@app.post("/query")
def run_raw_query(query: dict):
    """Run a Cube JSON query as-is (debugging / testing fixtures)."""
    try:
        body = run_query(query)
        rows, columns, warns = tidy_rows(query, body, _catalog_or_error())
        return {"answer": rows, "columns": columns, "warnings": warns + result_warnings(rows, query)}
    except Exception as e:
        return {"error": str(e)}


# ---------------------------------------------------------------------------
# Examples
# ---------------------------------------------------------------------------

@app.get("/examples")
def list_examples():
    ex = load_examples()
    return {"count": len(ex), "file": EXAMPLES_FILE, "examples": ex}


@app.post("/examples")
def add_example(req: ExampleRequest):
    """Save a verified question -> query pair. It becomes a few-shot example
    for similar questions and is reused directly for the same question."""
    try:
        catalog = _catalog_or_error()
        route = route_question(req.question)
        topic = TOPICS.get(req.topic or route.topic) or TOPICS[route.topic]
        ctx = Context(catalog, topic, req.question, route)
        query, notes = repair_query(req.query, ctx)
        validate_query(query, ctx)
        saved = save_example(req.question, topic.name, query)
        return {"saved": saved, "topic": topic.name, "query": query, "repairs": notes,
                **({} if saved else {"note": "an example for this question already exists"})}
    except Exception as e:
        return JSONResponse({"saved": False, "error": str(e)}, status_code=400)


# ---------------------------------------------------------------------------
# Status / introspection
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    ollama_ok = False
    try:
        ollama_ok = httpx.get(f"{OLLAMA_BASE_URL}/api/tags", timeout=3).status_code == 200
    except Exception:
        pass
    return {"catalog": STATE.catalog.source if STATE.catalog else None,
            "cubes": len(STATE.catalog.cubes) if STATE.catalog else 0,
            "catalog_error": STATE.catalog_error or None, "loaded_at": STATE.loaded_at,
            "ollama_reachable": ollama_ok, "cube_url": CUBE_REST_API_URL}


@app.post("/reload")
def reload_catalog():
    load_catalog()
    return health()


@app.get("/reflect/state")
def reflect_state():
    s = STATE.stats
    return {
        "model": {"name": OLLAMA_MODEL, "base_url": OLLAMA_BASE_URL, "num_ctx": LLM_NUM_CTX,
                  "num_predict": LLM_NUM_PREDICT, "timeout_s": LLM_TIMEOUT_SECONDS},
        "config": {"max_retries": MAX_RETRIES, "cube_timeout_s": CUBE_TIMEOUT_SECONDS, "row_limit": ROW_LIMIT,
                   "cube_url": CUBE_REST_API_URL, "cubes_dir": CUBES_DIR or None,
                   "examples_file": EXAMPLES_FILE, "auto_save_examples": AUTO_SAVE_EXAMPLES},
        "catalog": health(),
        "topics": {n: list(t.cubes) for n, t in TOPICS.items()},
        "stats": {**s, "avg_seconds": round(s["total_seconds"] / max(s["ok"], 1), 2)},
    }


@app.get("/reflect/tables")
def reflect_tables():
    cat = STATE.catalog
    if not cat:
        return {"error": STATE.catalog_error}
    return {"source": cat.source, "cube_count": len(cat.cubes), "cubes": {
        n: {"title": c.title, "description": c.description, "component": c.component,
            "dimensions": {k: m.type for k, m in c.dimensions.items()},
            "measures": {k: m.type for k, m in c.measures.items()}} for n, c in sorted(cat.cubes.items())}}


@app.get("/reflect/topics")
def reflect_topics():
    return {n: {"cubes": t.cubes, "notes": t.notes, "examples": [q for q, _ in t.examples]}
            for n, t in TOPICS.items()}


@app.get("/model")
def model_info():
    return {"model": OLLAMA_MODEL, "base_url": OLLAMA_BASE_URL, "num_ctx": LLM_NUM_CTX,
            "num_predict": LLM_NUM_PREDICT, "temperature": 0, "provider": "ollama", "app_version": APP_VERSION}


TEST_QUESTIONS = [
    # player season batting (gold)
    "Which player hit the most home runs in 2025?",
    "Who had the highest batting average among qualified hitters in 2025?",
    "Top 10 qualified hitters by OPS in 2025",
    "How many RBI did Mookie Betts have in 2025?",
    "How many stolen bases did Corbin Carroll have in 2025?",
    "What was Shohei Ohtani's slugging percentage and OPS+ in 2025?",
    "Which player had the highest barrel rate in 2025?",
    # player season pitching (gold)
    "Which qualified pitcher had the lowest ERA in 2025?",
    "How many strikeouts did Gerrit Cole record in 2025?",
    "Which pitcher had the most saves in 2025?",
    "What was Zack Wheeler's WHIP and FIP in 2025?",
    "Which starter had the highest average fastball velocity in 2025?",
    # team season (gold)
    "Which team had the best run differential in 2025?",
    "What was the Dodgers' record in 2025?",
    "List the American League East standings for 2025",
    "Which team won the most one-run games in 2025?",
    "Which team had the highest home attendance in 2025?",
    # league
    "What was the league-wide batting average each season since 2020?",
    # games (gold)
    "What was the score of every Braves game in April 2025?",
    "How many one-run games were there in the 2025 regular season?",
    "Which 2025 World Series games had the highest attendance?",
    # matchups (gold)
    "How has Aaron Judge done against Gerrit Cole in his career?",
    "Which batters had the most home runs off Zack Wheeler in 2025?",
    # umpires / data quality (gold)
    "Which umpire had the highest missed call rate in 2025?",
    "Which models are failing data quality tests?",
    # player splits (silver)
    "How many hits did Corey Seager have against the Houston Astros in 2025?",
    "How many home games did Ronald Acuna Jr. play in 2025?",
    "Which team hit the most home runs in 2025?",
    "How many fielding errors did Manny Machado commit in 2025?",
    "Show Aaron Judge's month-by-month home runs in 2025",
    "How many home runs did Kyle Schwarber hit in the 2025 postseason?",
    # team splits / by date (silver)
    "What was the Rangers' record against the Astros in 2025?",
    "What was the Yankees' record as of July 4, 2025?",
    # draft (silver)
    "Name, pick and school of junior college picks in 2026",
    "How many first round picks were pitchers since 2015?",
    "Which players were drafted more than once since 2010?",
    "Name and pick number of all players drafted by the Yankees in 2026",
    # pitch arsenal (silver mart)
    "What pitches did Paul Skenes throw in 2025 and how often did he use each one?",
    "Which pitcher threw the fastest average four-seam fastball in 2025?",
    # awards / people (silver)
    "Who won the Cy Young awards in 2024?",
    "How many coaches are in the data?",
]


@app.get("/reflect/test_questions")
def test_questions():
    return {"count": len(TEST_QUESTIONS), "questions": TEST_QUESTIONS}


@app.get("/reflect/player_stats_questions")   # old name, kept for existing harnesses
def test_questions_legacy():
    return test_questions()


@app.get("/agents/status")
def agents_status():
    return reflect_state()


# ---------------------------------------------------------------------------
# UI
# ---------------------------------------------------------------------------

_PAGE = r"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>MLB AI Query</title>
<style>
:root{--ink:#1d2433;--muted:#6b7280;--line:#e5e7eb;--accent:#1f4e8c;--warn:#a15c00;--bad:#b42318}
*{box-sizing:border-box}body{font-family:system-ui,-apple-system,Segoe UI,Arial,sans-serif;color:var(--ink);
max-width:1100px;margin:32px auto;padding:0 20px;background:#fafafa}
h1{font-size:22px;margin:0 0 4px}.sub{color:var(--muted);font-size:13px;margin-bottom:18px}
textarea{width:100%;font:15px/1.4 inherit;padding:10px 12px;border:1px solid #cbd2dc;border-radius:8px}
button{font:inherit;padding:8px 18px;border-radius:8px;border:1px solid var(--accent);background:var(--accent);color:#fff;cursor:pointer}
button.ghost{background:#fff;color:var(--accent)}button:disabled{opacity:.5;cursor:default}
.row{display:flex;gap:8px;align-items:center;margin-top:10px;flex-wrap:wrap}
#meta{font-size:13px;color:var(--muted)}#err{color:var(--bad);font-weight:600;white-space:pre-wrap}
.warn{color:var(--warn);font-size:13px}
table{border-collapse:collapse;width:100%;background:#fff;font-size:14px;margin-top:14px}
th,td{border-bottom:1px solid var(--line);padding:6px 10px;text-align:left}th{background:#f3f4f6;font-weight:600}
td.num{text-align:right;font-variant-numeric:tabular-nums}
details{margin-top:12px;background:#fff;border:1px solid var(--line);border-radius:8px;padding:8px 12px}
summary{cursor:pointer;font-weight:600}pre{white-space:pre-wrap;word-break:break-word;font-size:12px;margin:8px 0 0}
select{font:inherit;padding:6px;border-radius:8px;border:1px solid #cbd2dc;max-width:420px}
a{color:var(--accent)}
</style></head><body>
<h1>&#9918; MLB AI Query</h1>
<div class="sub">Ask a question; it is answered from the Cube semantic layer (gold cubes first).
<a href="/reflect">Routing &amp; prompt inspector</a> &middot; <a href="/docs">API</a></div>
<textarea id="q" rows="2" placeholder="e.g. Which qualified pitcher had the lowest ERA in 2025?"></textarea>
<div class="row"><button id="go">Ask</button>
<select id="samples"><option value="">Sample questions…</option></select>
<button class="ghost" id="save" disabled title="Save this question and query as a verified example">Save as example</button>
<span id="meta"></span></div>
<div id="err"></div><div id="warns"></div><div id="out"></div>
<details id="qd"><summary>Cube query</summary><pre id="query"></pre></details>
<details><summary>Attempts</summary><pre id="att"></pre></details>
<script>
let last=null;const $=id=>document.getElementById(id);
fetch('/reflect/test_questions').then(r=>r.json()).then(d=>{for(const q of d.questions){const o=document.createElement('option');o.textContent=q;$('samples').appendChild(o)}});
$('samples').onchange=e=>{if(e.target.value){$('q').value=e.target.value;ask()}};
function fmt(v,col){if(v===null||v===undefined)return'';const n=Number(v);
 if(v!==''&&!isNaN(n)&&typeof v!=='boolean'){if(col&&col.format==='percent')return (n*100).toFixed(1)+'%';
  return Number.isInteger(n)?n.toLocaleString():(Math.abs(n)<10?n.toFixed(3):n.toFixed(1))}return String(v)}
async function ask(){const q=$('q').value.trim();if(!q)return;
 ['err','warns','out','query','att','meta'].forEach(i=>$(i).textContent='');$('go').disabled=true;$('save').disabled=true;$('meta').textContent='Thinking…';
 try{const r=await fetch('/ask',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({question:q})});
  const d=await r.json();last=d;$('att').textContent=JSON.stringify(d.attempts||[],null,2);
  if(d.error){$('err').textContent=d.error;$('meta').textContent=d.parser?('topic: '+d.parser.topic):'';return}
  $('meta').textContent=`topic: ${d.parser.topic} · ${d.row_count} rows · ${d.source} · model ${d.time_llm}s · cube ${d.time_db}s · total ${d.time_total}s`;
  $('warns').innerHTML=(d.warnings||[]).map(w=>'<div class="warn">&#9888; '+w.replace(/</g,'&lt;')+'</div>').join('');
  $('query').textContent=JSON.stringify(d.query,null,2);$('save').disabled=false;
  const cols=d.columns||[];if(!d.answer.length){$('out').innerHTML='<p>No rows.</p>';return}
  let h='<table><tr>'+cols.map(c=>'<th>'+c.title+'</th>').join('')+'</tr>';
  for(const row of d.answer){h+='<tr>'+cols.map(c=>{const v=row[c.key];const num=v!==null&&v!==''&&!isNaN(Number(v));
   return '<td'+(num?' class="num"':'')+'>'+fmt(v,c).replace(/</g,'&lt;')+'</td>'}).join('')+'</tr>'}
  $('out').innerHTML=h+'</table>';
 }catch(e){$('err').textContent='Request failed: '+e.message}finally{$('go').disabled=false}}
$('go').onclick=ask;$('q').addEventListener('keydown',e=>{if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();ask()}});
$('save').onclick=async()=>{if(!last||!last.query)return;const r=await fetch('/examples',{method:'POST',headers:{'Content-Type':'application/json'},
 body:JSON.stringify({question:last.question,query:last.query,topic:last.parser.topic})});const d=await r.json();
 $('meta').textContent=d.saved?'Saved as an example.':(d.note||d.error||'Not saved');$('save').disabled=true};
</script></body></html>"""


_REFLECT = r"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Routing inspector</title>
<style>body{font-family:system-ui,Arial,sans-serif;max-width:1100px;margin:32px auto;padding:0 20px;background:#fafafa}
textarea{width:100%;font:15px inherit;padding:10px;border:1px solid #cbd2dc;border-radius:8px}
button{font:inherit;padding:8px 18px;border-radius:8px;border:1px solid #1f4e8c;background:#1f4e8c;color:#fff;cursor:pointer;margin-top:8px}
pre{white-space:pre-wrap;word-break:break-word;background:#fff;border:1px solid #e5e7eb;border-radius:8px;padding:12px;font-size:12px}
</style></head><body><h2>Routing &amp; prompt inspector</h2><p><a href="/">&larr; back</a> &middot; shows the topic, cubes and the exact prompt, without calling the model or Cube.</p>
<textarea id="q" rows="2"></textarea><br><button id="go">Inspect</button><button id="st" style="background:#fff;color:#1f4e8c">System state</button>
<h3>Routing</h3><pre id="route"></pre><h3>Prompt</h3><pre id="prompt"></pre>
<script>const $=i=>document.getElementById(i);
$('go').onclick=async()=>{const r=await fetch('/reflect/query',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({question:$('q').value})});
const d=await r.json();if(d.error){$('route').textContent=d.error;return}
$('route').textContent=JSON.stringify({parser:d.parser,similar_examples:d.similar_examples,prompt_chars:d.prompt_chars,prompt_tokens_est:d.prompt_tokens_est},null,2);$('prompt').textContent=d.prompt};
$('st').onclick=async()=>{$('route').textContent=JSON.stringify(await (await fetch('/reflect/state')).json(),null,2);$('prompt').textContent=''};
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
def home():
    return _PAGE


@app.get("/ask", response_class=HTMLResponse)
def ask_page():
    return _PAGE


@app.get("/reflect", response_class=HTMLResponse)
def reflect_page():
    return _REFLECT


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="127.0.0.1", port=8000, reload=False)

"""
PROTOTYPE: JSON-query pipeline for the `draft` domain.

Scope: replace "LLM writes Cube SQL API text" with "LLM writes a Cube
REST API JSON query" for ONE domain (draft), to validate the approach
before committing to the full app.py rewrite. Nothing here is wired into
app.py yet -- this is meant to be read, tested against a real Cube
instance, and then merged in piece by piece.

Cube REST API query shape (what we're asking the LLM to produce), per
https://cube.dev/docs/product/apis-integrations/rest-api/query-format :

{
  "measures": ["cube.measure_name", ...],
  "dimensions": ["cube.dimension_name", ...],
  "filters": [
    {"member": "cube.dimension_or_measure", "operator": "equals"|"notEquals"|
     "contains"|"gt"|"gte"|"lt"|"lte"|"set"|"notSet"|..., "values": ["..."]}
  ],
  "timeDimensions": [{"dimension": "cube.date_dim", "granularity": "month"|...,
                       "dateRange": ["2026-01-01","2026-12-31"]}],
  "order": {"cube.member": "asc"|"desc"},
  "limit": 100
}

Notable simplification vs. the SQL-text approach: Cube automatically
translates a filter on a MEASURE into a HAVING clause once the query is
grouped (i.e. once any dimension is present) -- there's no WHERE-vs-HAVING
distinction for the LLM to get wrong the way the old "Drafted more than
once" worked-example in DOMAIN_PROMPT_HEADERS had to spell out. Filtering
on `dim_draft.count` in the `filters` array just works regardless of
whether the query is grouped.
"""
import json
import re
import time
import httpx


# ============================
# 1. JSON QUERY SCHEMA (lightweight, no pydantic dependency assumed)
# ============================

VALID_OPERATORS = {
    "equals", "notEquals", "contains", "notContains", "startsWith",
    "endsWith", "gt", "gte", "lt", "lte", "set", "notSet",
    "inDateRange", "beforeDate", "afterDate",
}


class CubeJSONValidationError(ValueError):
    """Same role as the ValueError raised by the old SQL validate_* functions
    -- CorrectionAgent.build_hint (JSON version, see below) reads str(e)."""


def validate_json_shape(query: dict):
    """Structural validation -- the JSON equivalent of block_injection +
    validate_tsql + validate_groupby combined. Checks the envelope is
    well-formed BEFORE any domain-semantic validator runs, so semantic
    validators can assume a valid shape and not re-check basics.
    """
    if not isinstance(query, dict):
        raise CubeJSONValidationError("MALFORMED_QUERY: LLM output is not a JSON object.")
    for key in query:
        if key not in ("measures", "dimensions", "filters", "timeDimensions", "order", "limit"):
            raise CubeJSONValidationError(f"UNKNOWN_QUERY_KEY: '{key}' is not a valid Cube query field.")
    if not query.get("measures") and not query.get("dimensions"):
        raise CubeJSONValidationError("EMPTY_QUERY: must have at least one measure or dimension.")
    for f in query.get("filters", []):
        if "member" not in f or "operator" not in f:
            raise CubeJSONValidationError(f"MALFORMED_FILTER: {f} missing 'member' or 'operator'.")
        if f["operator"] not in VALID_OPERATORS:
            raise CubeJSONValidationError(
                f"INVALID_OPERATOR: '{f['operator']}' on {f['member']} -- "
                f"must be one of {sorted(VALID_OPERATORS)}.")
        if f["operator"] not in ("set", "notSet") and not f.get("values"):
            raise CubeJSONValidationError(f"MALFORMED_FILTER: {f['member']} needs non-empty 'values'.")
    if "limit" in query and not isinstance(query["limit"], int):
        raise CubeJSONValidationError("MALFORMED_QUERY: 'limit' must be an integer.")


def _all_members(query: dict) -> list:
    """Every cube.field reference in the query, regardless of which section
    it came from -- used by validate_columns_json and the filter validators
    below so they don't each re-implement this walk."""
    out = list(query.get("measures", [])) + list(query.get("dimensions", []))
    out += [f["member"] for f in query.get("filters", [])]
    out += [td["dimension"] for td in query.get("timeDimensions", [])]
    out += list(query.get("order", {}).keys())
    return out


def validate_columns_json(query: dict, cube_meta: dict):
    """JSON equivalent of validate_columns. Simpler than the SQL version --
    no alias resolution, no schema-prefix stripping, just checking each
    'cube.field' reference resolves against the live /v1/meta payload."""
    for member in _all_members(query):
        if "." not in member:
            raise CubeJSONValidationError(f"MALFORMED_MEMBER: '{member}' must be 'cube.field'.")
        cube_name, field_name = member.split(".", 1)
        info = cube_meta.get(cube_name)
        if not info:
            raise CubeJSONValidationError(f"UNKNOWN_CUBE: '{cube_name}' (from '{member}') is not a real cube.")
        valid_fields = {d["name"] for d in info["dimensions"]} | {m["name"] for m in info["measures"]}
        if field_name not in valid_fields:
            raise CubeJSONValidationError(
                f"UNKNOWN_FIELD: '{field_name}' does not exist on cube '{cube_name}'. "
                f"Valid fields: {sorted(valid_fields)}")


def validate_requested_columns_present_json(query: dict, question: str):
    """JSON equivalent of validate_requested_columns_present /
    extract_requested_fields. Same intent -- confirm the field(s) the
    question explicitly asks for by name actually made it into the query
    -- but reading query['dimensions'] directly instead of regexing a
    SELECT clause makes this considerably shorter than the SQL version.
    """
    q = question.lower()
    all_selected = " ".join(query.get("dimensions", []) + query.get("measures", [])).lower()
    requested_but_missing = []
    # NOTE: keys are regex patterns with word boundaries, not bare
    # substrings -- "pick" as a substring matches "draft picks" (a generic
    # plural noun for the whole draft event), which produced a false
    # MISSING_REQUESTED_COLUMN rejection in live testing against real
    # sqlcoder output for "count and primary position of all first round
    # draft picks since 2010" -- a query that was actually correct.
    # \bpick\s*(number|#)?\b alone still isn't quite right (matches bare
    # "pick" too), so require an explicit signal the question wants the
    # NUMBER specifically: "pick number", "pick #", or an ordinal-less
    # possessive like "his pick" doesn't count either -- keep this
    # deliberately narrow since a false requirement is worse than missing
    # a genuine one (it blocks otherwise-correct queries from ever passing).
    field_keyword_map = {
        "pick_number": [r'\bpick\s*(number|#)\b', r'\bwhat pick\b', r'\bwhich pick\b'],
        "person_primary_position_name": [r'\bposition\b'],
        "school_name": [r'\bwhat school\b', r'\bwhich school\b', r'\bname of.{0,15}school\b'],
        "team_name": [r'\bwhat team\b', r'\bwhich team\b', r'\bdrafted by\b'],
        "person_birth_city": [r'\bbirth city\b'],
        "person_mlb_debut_date": [r'\bdebut\b'],
    }
    for field, patterns in field_keyword_map.items():
        if any(re.search(p, q) for p in patterns) and field not in all_selected:
            requested_but_missing.append(field)
    if requested_but_missing:
        raise CubeJSONValidationError(
            f"MISSING_REQUESTED_COLUMN: question asks for {requested_but_missing} "
            f"but they aren't in dimensions/measures.")


def validate_school_type_filter_json(query: dict, question: str):
    """JSON port of validate_school_type_filter. Same semantic rule as the
    SQL version: a 'junior college'/'JC'/'JUCO' question must filter
    dim_school.school_type, and must NOT substitute a state filter for it
    -- but checking is now a dict/list lookup instead of a WHERE-clause
    regex.
    """
    q = question.lower()
    wants_school_type = bool(re.search(r'\bjunior college\b|\bjc\b|\bjuco\b|\bcommunity college\b|\bhigh school\b|\buniversity\b', q))
    has_school_type_filter = any(
        f["member"] == "dim_school.school_type" for f in query.get("filters", []))
    if wants_school_type and not has_school_type_filter:
        raise CubeJSONValidationError(
            "MISSING_SCHOOL_TYPE_FILTER: question asks about junior college/high "
            "school/university but no filter on dim_school.school_type is present.")


def validate_no_unrequested_school_filter_json(query: dict, question: str):
    """JSON port of validate_no_unrequested_school_filter -- catches the
    'San Francisco Giants' -> invented school_city='San Francisco' bug from
    the DOMAIN_PROMPT_HEADERS draft note. If a school_* filter is present
    but the question has no school/college keyword at all, it's almost
    certainly an inferred, unrequested filter.
    """
    q = question.lower()
    school_filters = [f for f in query.get("filters", [])
                       if f["member"].split(".")[-1].startswith("school_")]
    if school_filters and not re.search(r'\bschool\b|\bcollege\b|\buniversity\b|\bjuco\b|\bjc\b', q):
        raise CubeJSONValidationError(
            f"UNREQUESTED_SCHOOL_FILTER: {[f['member'] for f in school_filters]} present "
            f"but question doesn't mention school/college -- likely inferred from a "
            f"place name (e.g. a team name) rather than actually requested.")


STATE_FORMAT = {
    "dim_draft.home_state": "full",       # 'California'
    "dim_draft.school_state": "abbrev",   # 'CA'
    "dim_draft.person_birth_state_province": "abbrev",
}
US_STATE_ABBREV = {"CA", "NY", "TX", "FL", "WA", "OR", "AZ", "GA", "OH", "PA"}  # partial, expand as needed


def validate_state_value_format_json(query: dict):
    """JSON port of validate_state_value_format -- the single highest-value
    validator to keep, since a format mismatch here fails SILENTLY (zero
    rows, no error) rather than raising, per the original header's own
    warning. Same risk under JSON: a filter value is still a literal
    string Cube passes straight to the underlying WHERE.
    """
    for f in query.get("filters", []):
        expected = STATE_FORMAT.get(f["member"])
        if not expected:
            continue
        for v in f.get("values", []):
            looks_abbrev = bool(re.fullmatch(r'[A-Z]{2}', v))
            if expected == "abbrev" and not looks_abbrev:
                raise CubeJSONValidationError(
                    f"STATE_FORMAT_MISMATCH: {f['member']} expects a two-letter code "
                    f"(e.g. 'CA'), got '{v}'.")
            if expected == "full" and looks_abbrev:
                raise CubeJSONValidationError(
                    f"STATE_FORMAT_MISMATCH: {f['member']} expects the full state name "
                    f"(e.g. 'California'), got '{v}'.")


DRAFT_JSON_VALIDATORS = [
    validate_json_shape,
    validate_columns_json,          # needs cube_meta -- called with extra arg, see run_draft_prototype
    validate_requested_columns_present_json,
    validate_school_type_filter_json,
    validate_no_unrequested_school_filter_json,
    validate_state_value_format_json,
]


# ============================
# 2. PROMPT HEADER (JSON-native port of DOMAIN_PROMPT_HEADERS["draft"])
# ============================
# Everything semantic from the original SQL header is preserved. Everything
# mechanical (CROSS JOIN phrasing, WHERE syntax, MEASURE() wrapping,
# GROUP BY/HAVING reasoning) is dropped because it doesn't apply to a JSON
# query -- Cube resolves joins from the model automatically once dimensions
# from two cubes appear together, and Cube auto-translates a measure filter
# into HAVING once the query is grouped. Both of those were entire
# worked-example paragraphs in the SQL version; here they're one line each.

DRAFT_JSON_PROMPT_HEADER = """
-- DRAFT QUERY (JSON) --
Primary cube: dim_draft. Most fields you need are flat on it already --
team_name, school_name, position, dates. Only add dim_school or dim_teams
dimensions if you need a field that ISN'T already flat on dim_draft (e.g.
school_type, or dim_teams.location_name). You do NOT write a join --
just include dimensions from both cubes in the same query and Cube
resolves the relationship from its own model.

Year: dim_draft.person_draft_year (NOT year, NOT draft_date). It is a
STRING -- filter value "2026", not the number 2026.

Only filter on what the question actually states. Do NOT add extra
filters inferred from a name or general knowledge -- e.g. for "the San
Francisco Giants", filter dim_draft.team_name = "San Francisco Giants"
and STOP. Do not also add a school_city filter just because the team
name contains a place.

THREE different location groups exist on dim_draft -- pick the one the
question actually asks about, they frequently disagree for the same pick:
  - school_state / school_city / school_country = where the SCHOOL is.
  - home_state / home_city / home_country = where the PLAYER is FROM.
  - person_birth_date / person_birth_city / person_birth_state_province /
    person_birth_country = the player's actual birth record.

STATE VALUE FORMAT -- inconsistent across columns, and a wrong format
silently returns ZERO rows (looks like a valid empty answer):
  - home_state: FULL state name, e.g. "California".
  - school_state: TWO-LETTER code, e.g. "CA".
  - person_birth_state_province: TWO-LETTER code, e.g. "CA".

School classification (junior college / high school / university): filter
dim_school.school_type. Confirmed values: "High School", "Junior
College", "University/College" (some rows are NULL -- ~30% of dim_draft
rows have no dim_school match, this is expected). A question about
"junior college"/"JC"/"JUCO" picks needs a school_type filter, NOT a
state filter -- don't substitute one for the other just because both
happen to mention a place.

"Drafted more than once" (player appears across multiple draft years):
just filter the MEASURE directly -- {"member": "dim_draft.count",
"operator": "gt", "values": ["1"]} alongside dim_draft.person_full_name
in dimensions. Cube groups by every other selected dimension and applies
this as HAVING automatically; there's no WHERE/HAVING distinction to
manage yourself.

Worked example -- "count and primary position of all first round draft
picks since 2010":
{
  "measures": ["dim_draft.count"],
  "dimensions": ["dim_draft.person_primary_position_name"],
  "filters": [
    {"member": "dim_draft.round_pick_number", "operator": "equals", "values": ["1"]},
    {"member": "dim_draft.person_draft_year", "operator": "gte", "values": ["2010"]}
  ],
  "order": {"dim_draft.count": "desc"},
  "limit": 100
}

Worked example -- "name, pick and school of junior college picks in 2026":
{
  "dimensions": ["dim_draft.person_full_name", "dim_draft.pick_number", "dim_school.school_name"],
  "filters": [
    {"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]},
    {"member": "dim_school.school_type", "operator": "equals", "values": ["Junior College"]}
  ],
  "order": {"dim_draft.pick_number": "asc"},
  "limit": 100
}

Return ONLY the JSON object. No markdown, no explanation, no ```json fence.
"""


def build_draft_prompt(question: str, cube_schema_text: str, error_hint: str = "") -> str:
    return f"""Generate a Cube REST API JSON query (see schema/rules below) to answer the question.

{DRAFT_JSON_PROMPT_HEADER}

{cube_schema_text}

Question: {question}
{error_hint}
Return ONLY the raw JSON object, starting with {{ and ending with }}.

```json
{{
"""


def extract_json_object(raw_completion: str) -> str:
    """sqlcoder is a narrow completion model fine-tuned to continue after a
    concrete anchor (the working SQL prompt ends with "```sql\\n" for the
    same reason) -- build_draft_prompt above now ends with "```json\\n{"
    so the model has a matching anchor instead of being asked to produce
    JSON from a bare instruction, which returned an empty completion in
    live testing (json.loads("") -> "Expecting value: line 1 column 1").

    Since the prompt already emitted the opening "{", raw_completion is
    everything AFTER it -- reconstruct the full object and cut at the
    first balanced closing brace, discarding any trailing commentary or a
    stray ``` fence the model adds despite instructions not to.
    """
    text = "{" + raw_completion
    depth = 0
    for i, ch in enumerate(text):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[:i + 1]
    return text  # unbalanced -- let json.loads raise its own clear error on this


# ============================
# 3. CORRECTION HINT (JSON port of CorrectionAgent.build_hint)
# ============================

def build_hint_json(error_message: str, query: dict) -> str:
    """Same role as CorrectionAgent.build_hint -- feed the specific
    validation failure back to the LLM for the next attempt. Much shorter
    than the SQL version since there's no SQL-syntax-specific guidance to
    re-explain (no CROSS JOIN reminders, no MEASURE() reminders)."""
    return (
        f"\n\nYour previous query failed validation:\n{error_message}\n"
        f"Previous attempt: {json.dumps(query)}\n"
        f"Fix ONLY the specific problem above and return the corrected JSON object."
    )


# ============================
# 4. EXECUTION (replaces execute_query_with_timeout)
# ============================

def execute_cube_query(query: dict, cube_rest_api_url: str, token: str, timeout_seconds: int) -> list:
    """Replaces execute_query_with_timeout's SQLAlchemy engine + thread-pool
    cancellation dance. httpx's own `timeout=` is a real wall-clock request
    timeout here -- no ThreadPoolExecutor/conn.invalidate() workaround
    needed, because there's no long-lived DBAPI connection to abort
    server-side; it's a single stateless HTTP request.
    """
    resp = httpx.post(
        f"{cube_rest_api_url}/load",
        json={"query": query},
        headers={"Authorization": token},
        timeout=timeout_seconds,
    )
    resp.raise_for_status()
    body = resp.json()
    if "error" in body:
        raise CubeJSONValidationError(f"CUBE_API_ERROR: {body['error']}")
    return body["data"]


# ============================
# 5. ORCHESTRATION (prototype of the draft-only slice of OrchestratorAgent.run)
# ============================

def run_draft_prototype(question: str, cube_meta: dict, cube_schema_text: str,
                         llm_call, max_retries: int = 3) -> dict:
    """`llm_call` is injected (question, prompt) -> raw_text so this can be
    unit-tested without a live Ollama instance -- see the smoke test below.
    In app.py this would be the same httpx.post(...OLLAMA_BASE_URL.../api/generate...)
    block already in OrchestratorAgent.run, unchanged.
    """
    error_hint = ""
    attempts = []
    for i in range(max_retries):
        prompt = build_draft_prompt(question, cube_schema_text, error_hint)
        raw = llm_call(question, prompt)
        try:
            query = json.loads(raw)
        except json.JSONDecodeError as e:
            attempts.append(f"MALFORMED_JSON: {e}")
            error_hint = build_hint_json(f"Your output was not valid JSON: {e}", {})
            continue
        try:
            for validator in DRAFT_JSON_VALIDATORS:
                if validator is validate_columns_json:
                    validator(query, cube_meta)
                else:
                    validator(query, question) if validator.__code__.co_argcount == 2 else validator(query)
        except CubeJSONValidationError as e:
            attempts.append(str(e))
            error_hint = build_hint_json(str(e), query)
            continue
        return {"query": query, "attempts": attempts, "attempt_count": i + 1}
    raise CubeJSONValidationError(f"Exhausted {max_retries} attempts: {attempts}")


# ============================
# 6. SMOKE TEST -- proves the validators catch the right things without
#    needing a live Ollama/Cube instance. Run with: python cube_json_prototype.py
# ============================

if __name__ == "__main__":
    fake_cube_meta = {
        "dim_draft": {
            "connectedComponent": 1,
            "dimensions": [
                {"name": "person_full_name", "type": "string"},
                {"name": "pick_number", "type": "number"},
                {"name": "person_primary_position_name", "type": "string"},
                {"name": "person_draft_year", "type": "string"},
                {"name": "school_name", "type": "string"},
                {"name": "team_name", "type": "string"},
                {"name": "round_pick_number", "type": "number"},
                {"name": "home_state", "type": "string"},
                {"name": "school_state", "type": "string"},
            ],
            "measures": [{"name": "count", "type": "count"}],
        },
        "dim_school": {
            "connectedComponent": 1,
            "dimensions": [
                {"name": "school_name", "type": "string"},
                {"name": "school_type", "type": "string"},
            ],
            "measures": [],
        },
    }

    test_cases = [
        # (label, query, question, should_pass)
        ("valid JC query", {
            "dimensions": ["dim_draft.person_full_name", "dim_draft.pick_number", "dim_school.school_name"],
            "filters": [
                {"member": "dim_draft.person_draft_year", "operator": "equals", "values": ["2026"]},
                {"member": "dim_school.school_type", "operator": "equals", "values": ["Junior College"]},
            ],
            "order": {"dim_draft.pick_number": "asc"},
            "limit": 100,
        }, "name, pick and school of junior college picks in 2026", True),

        ("missing school_type filter for JC question", {
            "dimensions": ["dim_draft.person_full_name", "dim_draft.pick_number"],
        }, "junior college draft picks in 2026", False),

        ("unrequested school filter (Giants bug)", {
            "dimensions": ["dim_draft.person_full_name", "dim_draft.team_name"],
            "filters": [
                {"member": "dim_draft.team_name", "operator": "equals", "values": ["San Francisco Giants"]},
                {"member": "dim_draft.school_state", "operator": "equals", "values": ["CA"]},
            ],
        }, "players drafted by the San Francisco Giants", False),

        ("state format wrong (full name in abbrev field)", {
            "dimensions": ["dim_draft.person_full_name", "dim_draft.school_state", "dim_school.school_name"],
            "filters": [{"member": "dim_draft.school_state", "operator": "equals", "values": ["California"]}],
        }, "players from a California school", False),

        ("unknown field", {
            "dimensions": ["dim_draft.school_class"],
        }, "school class of picks", False),

        ("missing requested column", {
            "dimensions": ["dim_draft.person_full_name"],
        }, "name and pick number of all picks in 2026", False),
    ]

    print(f"Running {len(test_cases)} validator smoke tests...\n")
    passed = 0
    for label, query, question, should_pass in test_cases:
        error = None
        try:
            for validator in DRAFT_JSON_VALIDATORS:
                if validator is validate_columns_json:
                    validator(query, fake_cube_meta)
                else:
                    validator(query, question) if validator.__code__.co_argcount == 2 else validator(query)
        except CubeJSONValidationError as e:
            error = str(e)
        ok = (error is None) == should_pass
        passed += ok
        status = "OK" if ok else "MISMATCH"
        outcome = "PASSED" if error is None else f"REJECTED ({error[:70]}...)" if len(str(error)) > 70 else f"REJECTED ({error})"
        print(f"[{status}] {label}: {outcome}")

    print(f"\n{passed}/{len(test_cases)} smoke tests behaved as expected.")
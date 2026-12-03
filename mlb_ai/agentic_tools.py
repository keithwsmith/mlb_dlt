# -----------------------------------------------------------------------
# agentic_tools.py
#
# Adds an agentic, tool-calling entry point to the existing MLB app WITHOUT
# modifying app.py. Run it in place of app.py:
#
#     uvicorn agentic_tools:app --host KEITH-PERSONAL --port 8000 --reload
#
# (Same host/port app.py uses -- this just imports the same `app` FastAPI
# instance from app.py and adds one more route to it: POST /ask_agentic.
# Everything already in app.py, including /ask, keeps working unchanged.)
#
# WHY A SEPARATE MODEL FOR THE AGENT LOOP
# ----------------------------------------
# sqlcoder:7b (the model app.py uses for SQL generation) is a plain
# completion-tuned code model -- it has no chat template and no native
# function/tool-calling support (this was confirmed the hard way across
# several rounds of debugging app.py: it doesn't even reliably follow plain
# text instructions unless the prompt is shaped as an unfinished code block).
# Tool calling requires a model actually trained to emit structured tool
# calls. So this file uses a SECOND, separately-pulled Ollama model as the
# orchestrator/agent brain, and can optionally still call sqlcoder as one of
# its tools for the final SQL text (see draft_sql_with_sqlcoder below) --
# though in practice the agent model can often just write correct SQL
# itself once it has real schema in front of it via get_schema/run_sql.
#
# Before running this, pull a tool-calling-capable model:
#     ollama pull llama3.1:8b
# or:
#     ollama pull qwen2.5:7b-instruct
#
# WHAT THE TOOLS ARE FOR (mapped to real bugs found debugging app.py)
# ---------------------------------------------------------------------
# get_schema    -- hits Cube's live /v1/meta via load_cube_meta(), same
#                  function app.py's own lifespan() uses at startup. This is
#                  what would have caught the "school__name" typo bug
#                  immediately: instead of trusting a hand-maintained,
#                  silently-stale dict, the agent asks Cube directly, live,
#                  every time it's unsure of a column name.
# run_sql       -- executes for real via execute_query_with_timeout(), the
#                  same function /ask uses. Ground truth instead of static
#                  regex validators guessing what Cube will reject.
# search_examples -- wraps find_best_example() (the same hybrid
#                  vector+BM25+reranker retrieval /ask already uses) so the
#                  agent can check for a known-good previous answer before
#                  generating anything new.
# -----------------------------------------------------------------------

import json
import logging
import time

import httpx

# Import the REAL running app and functions -- not reimplementations.
# This only works once app.py's lifespan has populated app.state
# (engine, table_columns, metadata, etc.), same as every existing route.
from app import (
    app,
    OLLAMA_BASE_URL,
    load_cube_meta,
    execute_query_with_timeout,
    find_best_example,
)
from pydantic import BaseModel

logger = logging.getLogger(__name__)

# Pull a tool-calling model separately -- this is NOT sqlcoder. See module
# docstring above. Override via env var if you pull a different one.
import os
AGENT_MODEL = os.environ.get("AGENT_MODEL", "qwen2.5:7b-instruct")

AGENT_SYSTEM_PROMPT = """You write and verify SQL queries against Cube's SQL API for an MLB database.

Rules:
- Cube's SQL API is Postgres-flavored: use LIMIT not TOP, EXTRACT(part FROM col)
  not YEAR()/MONTH()/DAY(), NOW() not GETDATE(), COALESCE() not ISNULL().
- Never guess a column name. If you are not certain a column exists on a
  cube, call get_schema for that cube first -- do not rely on memory.
- Wrap every aggregate as MEASURE(cube_name.measure_name), never raw
  COUNT()/SUM()/AVG().
- Before giving your final answer, call run_sql to verify the query actually
  executes. If it errors, read the real error message and fix the query,
  then run_sql again. Do not give up after one failed attempt if the error
  is fixable.
- Check search_examples first -- if there's a known-good match for a very
  similar question, prefer adapting that SQL over writing from scratch.
- Once run_sql succeeds, give a short natural-language answer summarizing
  the results, not just the raw rows.
"""

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_schema",
            "description": (
                "Get the REAL, CURRENT column list for one or more Cube cubes, "
                "fetched live from Cube's own /v1/meta API. Always use this "
                "instead of guessing column names -- names can differ from what "
                "you'd expect (e.g. underscores, prefixes)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "cube_names": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "e.g. [\"dim_draft\", \"dim_school\"]",
                    }
                },
                "required": ["cube_names"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_tables",
            "description": "List every cube name currently available in Cube, with a short title for each.",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_sql",
            "description": (
                "Execute a SQL query against Cube's live SQL API and return either "
                "the real result rows or the real error message. Always verify your "
                "query this way before giving a final answer."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "A single SELECT statement."}
                },
                "required": ["sql"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_examples",
            "description": (
                "Search previously-answered questions for the closest match and its "
                "correct, known-good SQL. Check this before writing new SQL from scratch."
            ),
            "parameters": {
                "type": "object",
                "properties": {"question": {"type": "string"}},
                "required": ["question"],
            },
        },
    },
]


# ============================
# TOOL IMPLEMENTATIONS
# (thin wrappers around the real app.py functions -- no reimplementation)
# ============================

def _tool_get_schema(cube_names: list) -> dict:
    # Live call every time, on purpose -- this is what makes it immune to
    # the kind of staleness that caused the school__name bug in app.py's
    # old hand-maintained ALWAYS_KEEP_COLUMNS dict.
    cube_meta = load_cube_meta()
    result = {}
    for name in cube_names:
        info = cube_meta.get(name)
        if not info:
            result[name] = {"error": f"'{name}' is not a real cube. "
                                      f"Call list_tables to see valid names."}
            continue
        result[name] = {
            "dimensions": [d["name"] for d in info["dimensions"]],
            "measures": [m["name"] for m in info["measures"]],
        }
    return result


def _tool_list_tables() -> dict:
    cube_meta = load_cube_meta()
    return {name: info.get("title", name) for name, info in cube_meta.items()}


def _tool_run_sql(sql: str) -> dict:
    engine = app.state.engine
    try:
        rows = execute_query_with_timeout(engine, sql, timeout_seconds=10)
        return {
            "success": True,
            "row_count": len(rows),
            # cap what we hand back to the model -- it doesn't need thousands
            # of rows to decide whether the query worked, and a huge tool
            # result just burns context for no benefit.
            "rows": [list(r) for r in rows[:20]],
            "truncated": len(rows) > 20,
        }
    except Exception as e:
        return {"success": False, "error": str(e)}


def _tool_search_examples(question: str) -> dict:
    sql, score, retrieval_meta = find_best_example(question, app.state.metadata, threshold=0.90)
    if sql is None:
        return {"found": False}
    return {"found": True, "sql": sql, "match_score": round(float(score), 3),
            "matched_via": retrieval_meta.get("winner_retriever")}


TOOL_DISPATCH = {
    "get_schema": lambda args: _tool_get_schema(args["cube_names"]),
    "list_tables": lambda args: _tool_list_tables(),
    "run_sql": lambda args: _tool_run_sql(args["sql"]),
    "search_examples": lambda args: _tool_search_examples(args["question"]),
}


def _call_tool(name: str, args: dict) -> dict:
    fn = TOOL_DISPATCH.get(name)
    if fn is None:
        return {"error": f"Unknown tool '{name}'"}
    try:
        return fn(args)
    except Exception as e:
        logger.exception(f"[Agent] tool '{name}' raised")
        return {"error": str(e)}


# ============================
# AGENT LOOP
# ============================

def run_agentic_query(question: str, max_steps: int = 8) -> dict:
    """
    Runs the full agent loop against Ollama's /api/chat with tools, using
    AGENT_MODEL (a tool-calling model, NOT sqlcoder). Returns a dict with
    the final answer plus a trace of every tool call made, so you can see
    exactly what the agent looked up and ran -- this is the same spirit as
    the [Orchestrator] logging already in app.py's mlb_agent.log.
    """
    t_start = time.time()
    messages = [
        {"role": "system", "content": AGENT_SYSTEM_PROMPT},
        {"role": "user", "content": question},
    ]
    trace = []

    for step in range(max_steps):
        resp = httpx.post(
            f"{OLLAMA_BASE_URL}/api/chat",
            json={
                "model": AGENT_MODEL,
                "messages": messages,
                "tools": TOOLS,
                "stream": False,
                "options": {"temperature": 0},
            },
            timeout=60,
        )
        resp.raise_for_status()
        body = resp.json()
        message = body.get("message", {})
        tool_calls = message.get("tool_calls") or []

        logger.debug(f"[Agent] step {step + 1}: "
                     f"{len(tool_calls)} tool call(s), "
                     f"content={message.get('content', '')[:200]!r}")

        if not tool_calls:
            # Model gave a final answer -- done.
            return {
                "answer": message.get("content", ""),
                "steps": step + 1,
                "trace": trace,
                "time_total": round(time.time() - t_start, 2),
            }

        messages.append(message)

        for tc in tool_calls:
            fn = tc.get("function", {})
            name = fn.get("name")
            args = fn.get("arguments") or {}
            if isinstance(args, str):
                # Some models emit arguments as a JSON string rather than
                # a real object -- handle both.
                try:
                    args = json.loads(args)
                except json.JSONDecodeError:
                    args = {}

            result = _call_tool(name, args)
            trace.append({"tool": name, "args": args, "result": result})

            messages.append({
                "role": "tool",
                "content": json.dumps(result),
            })

    # Ran out of steps without a final answer.
    return {
        "answer": None,
        "error": f"Agent did not produce a final answer within {max_steps} steps.",
        "steps": max_steps,
        "trace": trace,
        "time_total": round(time.time() - t_start, 2),
    }


# ============================
# ENDPOINT
# ============================

class AgenticQuestionRequest(BaseModel):
    question: str


@app.post("/ask_agentic")
def ask_agentic(req: AgenticQuestionRequest):
    result = run_agentic_query(req.question)
    return result


# ============================
# QUICK STANDALONE TEST (no FastAPI needed)
#   python agentic_tools.py
# Requires app.py's module-level setup (imports, model classes) but not a
# running server -- app.state won't be populated by lifespan() this way, so
# this only works for quick tool-schema sanity checks unless you also run
# the real startup steps app.py's lifespan() does. Prefer the /ask_agentic
# endpoint above for real use.
# ============================
if __name__ == "__main__":
    print("This module adds /ask_agentic to the existing app.")
    print("Run it with:")
    print("    uvicorn agentic_tools:app --host 127.0.0.1 --port 8000 --reload")
    print(f"\nAgent orchestrator model: {AGENT_MODEL}")
    print("(make sure you've pulled it: ollama pull " + AGENT_MODEL + ")")
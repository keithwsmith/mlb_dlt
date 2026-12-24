# mlb_ai

Natural-language questions over the MLB data warehouse: a FastAPI app (app.py) that turns a question into a Cube query with a local LLM (Ollama, qwen2.5-coder:7b), runs it, and returns the answer with the SQL Server query Cube ran. client.py runs batches of questions and exports the results as JSON, CSV, Markdown and .sql.

## Files

- `.gitignore`
- `agentic_tools.py`
- `all_questions.json`
- `app.py`
- `app_py_technical_reference.docx`
- `ba.json`
- `client.py`
- `client_run_all.bat`
- `cube_json_prototype.py`
- `export.py`
- `failed.json`
- `failed1.json`
- `failed_questions.json`
- `finetune.py`
- `git_agent.py`
- `hitters.json`
- `INTEGRATION_GUIDE.md`
- `MLB_AI_QUICK_START.txt`
- `new.jsonl`
- `new_failed.json`
- `new_questions.json`
- `new_stress_questions.json`
- `player_stats_advanced.json`
- `prepare_training_data.py`
- `question5.json`
- `questions.json`
- `questions.txt`
- `questions2.json`
- `questions2.txt`
- `questions3.json`
- `questions4.json`
- `requirements_train_lora.txt`
- `stress_questions.json`
- `team_questions.json`
- `test_draft_json_live.py`
- `test_fixes.py`
- `train_lora.py`
- `verified_queries.json`

## Usage

```bash
uvicorn app:app --host 127.0.0.1 --port 8000
# in a second terminal:
python client.py --help
```

Cube (see [`mlb-semantic-layer`](../mlb-semantic-layer/)) and an Ollama
server with the model pulled must be running first.

## Setup

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate    # macOS / Linux

# 2. Install dependencies
pip install -r requirements.txt

# 3. Pull the model on the Ollama server
ollama pull qwen2.5-coder:7b
```

## Environment Variables

| Variable | Purpose |
|----------|---------|
| `CUBE_REST_API_URL` | Cube REST API (default `http://localhost:4000/cubejs-api/v1`) |
| `CUBEJS_API_SECRET` | Cube API secret, if Cube is not in development mode |
| `CUBES_DIR` | Folder with the cube YAML files |
| `OLLAMA_BASE_URL` | Ollama server URL |
| `OLLAMA_MODEL` | Model name (default `qwen2.5-coder:7b`) |

## Part of

[mlb_dlt](https://github.com/keithwsmith/mlb_dlt.git) — MLB Stats API → SQL Server data warehouse

---
*Generated 2026-12-23*

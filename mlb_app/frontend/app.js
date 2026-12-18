const { useState, useEffect, useCallback } = React;

// Change this if your FastAPI server runs somewhere else.
const API_BASE = "http://localhost:8001/api";

async function api(path) {
  const res = await fetch(`${API_BASE}${path}`);
  if (!res.ok) {
    let detail = res.statusText;
    try { detail = (await res.json()).detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return res.json();
}

// ---------------------------------------------------------------------
// Small building blocks
// ---------------------------------------------------------------------

function Loading({ label }) {
  return <div className="empty-state"><span className="loading-dot" />{label || "Loading…"}</div>;
}

function ErrorBox({ message }) {
  return <div className="error-state">Couldn't load that. {message}</div>;
}

function EmptyState({ label }) {
  return <div className="empty-state">{label || "Nothing here yet."}</div>;
}

// Fetches `path` whenever it changes; returns {data, loading, error}.
function useApi(path, enabled = true) {
  const [state, setState] = useState({ data: null, loading: true, error: null });

  useEffect(() => {
    if (!enabled || !path) return;
    let cancelled = false;
    setState({ data: null, loading: true, error: null });
    api(path)
      .then((data) => { if (!cancelled) setState({ data, loading: false, error: null }); })
      .catch((err) => { if (!cancelled) setState({ data: null, loading: false, error: err.message }); });
    return () => { cancelled = true; };
  }, [path, enabled]);

  return state;
}

function Modal({ title, onClose, children, wide }) {
  useEffect(() => {
    const onKey = (e) => { if (e.key === "Escape") onClose(); };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className={"modal-panel panel" + (wide ? " modal-panel--wide" : "")} onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <h3 className="panel-title" style={{ margin: 0 }}>{title}</h3>
          <button className="back-link" onClick={onClose}>Close</button>
        </div>
        <div className="modal-body">{children}</div>
      </div>
    </div>
  );
}

function PlayerYtdModal({ playerId, playerName, gamePk, role, onClose }) {
  const ytd = useApi(`/players/${playerId}/ytd?game_pk=${gamePk}&role=${role}`);
  return (
    <Modal title={`${playerName || "Player " + playerId} — YTD`} onClose={onClose}>
      {ytd.loading ? <Loading /> : ytd.error ? <ErrorBox message={ytd.error} /> :
        <KVGrid obj={ytd.data} />}
    </Modal>
  );
}

function PlayerAwardsModal({ playerId, playerName, onClose }) {
  const awards = useApi(`/players/${playerId}/awards`);
  const columns = [
    { key: "award_name", label: "Award" },
    { key: "season", label: "Season" },
    { key: "award_date", label: "Date" },
    { key: "team", label: "Team" },
  ];
  return (
    <Modal title={`${playerName || "Player " + playerId} — Awards`} onClose={onClose}>
      {awards.loading ? <Loading /> : awards.error ? <ErrorBox message={awards.error} /> :
        !awards.data?.length ? <EmptyState label="No awards on record" /> :
        <DataTable rows={awards.data} columns={columns} />}
    </Modal>
  );
}

function PlayerDraftModal({ playerId, playerName, onClose }) {
  // PLAYER_DRAFT returns a single object (the player's most recent draft
  // record), not a list, so this renders with KVGrid rather than DataTable.
  const draft = useApi(`/players/${playerId}/draft`);
  const hasRecord = draft.data && Object.keys(draft.data).length > 0;
  return (
    <Modal title={`${playerName || "Player " + playerId} — Draft`} onClose={onClose}>
      {draft.loading ? <Loading /> : draft.error ? <ErrorBox message={draft.error} /> :
        !hasRecord ? <EmptyState label="No draft record on file" /> :
        <KVGrid obj={draft.data} />}
    </Modal>
  );
}

function PlayerTransactionsModal({ playerId, playerName, onClose }) {
  const transactions = useApi(`/players/${playerId}/transactions`);
  const columns = [
    { key: "date", label: "Date" },
    { key: "description", label: "Description" },
  ];
  return (
    <Modal title={`${playerName || "Player " + playerId} — Transactions`} onClose={onClose}>
      {transactions.loading ? <Loading /> : transactions.error ? <ErrorBox message={transactions.error} /> :
        !transactions.data?.length ? <EmptyState label="No transactions on record" /> :
        <DataTable rows={transactions.data} columns={columns} />}
    </Modal>
  );
}

// --- Connections popup ---------------------------------------------------
// Other players on THIS game's roster who share a birthplace, a team, a high
// school or a college with the selected player. Data: Neo4j via
// /games/{game_pk}/players/{id}/connections (rules in backend/game_connections.py).

const CONN_KIND_CLASS = { birthplace: "conn-birth", teams: "conn-team", high_school: "conn-hs", college: "conn-college" };

// Messages from backend/graph_db.py when Neo4j is off or not set up.
const isGraphDown = (msg) => /Can't reach Neo4j|Neo4j rejected|NEO4J_PASSWORD isn't set/.test(msg || "");

function GraphSetupHelp({ message }) {
  return (
    <div>
      <div className="error-state" style={{ marginBottom: 12 }}>{message}</div>
      <ol className="setup-steps">
        <li>Open Neo4j Desktop and start your database.</li>
        <li>Put its password in <code>backend/.env</code> as <code>NEO4J_PASSWORD=...</code> (copy <code>.env.example</code>).</li>
        <li>Load the data if you haven't: <code>cd backend</code>, then <code>python neo4j_sync.py</code>.</li>
        <li>Restart the API (re-run <code>run_mlb_explorer.bat</code>) and try again.</li>
      </ol>
    </div>
  );
}

function PlayerConnectionsModal({ playerId, playerName, gamePk, onClose }) {
  // A stack lets you click through to a connected player and come back.
  const [stack, setStack] = useState([{ id: playerId, name: playerName }]);
  const [kind, setKind] = useState(""); // "" = all kinds
  const current = stack[stack.length - 1];
  const conn = useApi(`/games/${gamePk}/players/${current.id}/connections`);
  useEffect(() => { setKind(""); }, [current.id]);

  const data = conn.data;
  const people = (data?.people || []).filter((p) => !kind || p.kinds.includes(kind));
  const name = data?.player?.full_name || current.name || `Player ${current.id}`;

  const open = (p) => setStack((s) => [...s, { id: p.player_id, name: p.full_name }]);
  const back = () => setStack((s) => s.slice(0, -1));

  let body;
  if (conn.loading) body = <Loading label="Looking for connections…" />;
  else if (conn.error) body = isGraphDown(conn.error) ? <GraphSetupHelp message={conn.error} /> : <ErrorBox message={conn.error} />;
  else if (!data.player.in_graph) {
    body = <EmptyState label={`${name} isn't in the graph yet. Re-run neo4j_sync.py to load them.`} />;
  } else {
    body = (
      <>
        <p className="matchup-note">
          {data.player.team_name ? `${data.player.team_name} · ` : ""}
          {data.player.birthplace ? `Born ${data.player.birthplace} · ` : ""}
          Compared with the {data.roster_size} other player{data.roster_size === 1 ? "" : "s"} in this game.
          {data.not_in_graph > 0 && ` ${data.not_in_graph} of them aren't in the graph yet (re-run neo4j_sync.py).`}
        </p>

        <div className="conn-filters" role="group" aria-label="Filter by connection type">
          <button className={"conn-filter" + (!kind ? " active" : "")} onClick={() => setKind("")}>
            All <span className="num">{data.people.length}</span>
          </button>
          {data.kinds.map((k) => (
            <button key={k.kind} disabled={!k.count}
              className={"conn-filter " + CONN_KIND_CLASS[k.kind] + (kind === k.kind ? " active" : "")}
              onClick={() => setKind(kind === k.kind ? "" : k.kind)}>
              {k.label} <span className="num">{k.count}</span>
            </button>
          ))}
        </div>

        {!people.length ? (
          <EmptyState label={kind
            ? "No one in this game shares that with " + name + "."
            : "No one else in this game shares a birthplace, team, high school or college with " + name + "."} />
        ) : (
          <ul className="conn-list">
            {people.map((p) => (
              <li key={p.player_id} className="conn-person">
                <div className="conn-person-head">
                  <button className="conn-name" onClick={() => open(p)} title="See this player's connections">
                    {p.full_name}
                  </button>
                  <span className={"conn-side" + (p.same_team ? " same" : "")}>
                    {p.same_team ? "Same team" : "Opponent"}{p.team_name ? ` · ${p.team_name}` : ""}
                  </span>
                </div>
                <div className="conn-chips">
                  {p.connections.filter((c) => !kind || c.kind === kind).map((c, i) => (
                    <span key={i} className={"conn-chip " + CONN_KIND_CLASS[c.kind]}>{c.label}</span>
                  ))}
                </div>
              </li>
            ))}
          </ul>
        )}
      </>
    );
  }

  return (
    <Modal title={`${name} — Connections in this game`} onClose={onClose}>
      {stack.length > 1 && (
        <button className="back-link" onClick={back}>Back to {stack[stack.length - 2].name || "previous player"}</button>
      )}
      {body}
    </Modal>
  );
}

// --- Matchup popup -------------------------------------------------------
// Number formats for the matchup table. Rates and percentages arrive as
// fractions (0.333, 0.245).
const fmtBlank = (v) => v === null || v === undefined || v === "";
const fmtVal = (v) => (fmtBlank(v) ? "—" : String(v));
const fmtRate = (v) => (fmtBlank(v) ? "—" : Number(v).toFixed(3).replace(/^0(?=\.)/, ""));   // .333
const fmtPct = (v) => (fmtBlank(v) ? "—" : `${(Number(v) * 100).toFixed(1)}%`);              // 24.5%
const fmtOne = (v) => (fmtBlank(v) ? "—" : Number(v).toFixed(1));                            // 93.4

// role: "batter" -> rows are the opposing pitchers who pitched in this game;
//       "pitcher" -> rows are the opposing batters who batted in this game.
// Data: career head-to-head from gold.gold_batter_pitcher_career.
function PlayerMatchupModal({ playerId, playerName, gamePk, role, onClose }) {
  const matchups = useApi(`/players/${playerId}/matchups?game_pk=${gamePk}&role=${role}`);
  const asPitcher = role === "pitcher";
  const rows = matchups.data || [];
  const faced = rows.filter((r) => !fmtBlank(r.plate_appearances)).length;

  const handLabel = (r) => {
    if (fmtBlank(r.opponent_hand)) return null;
    return asPitcher ? `bats ${r.opponent_hand}` : `${r.opponent_hand}HP`;
  };

  const columns = [
    {
      key: "opponent_name",
      label: asPitcher ? "Batter" : "Pitcher",
      render: (r) => (
        <span>
          {r.opponent_name}
          {handLabel(r) && <span className="mono"> · {handLabel(r)}</span>}
          {fmtBlank(r.plate_appearances) && <span className="mono"> · never faced</span>}
        </span>
      ),
    },
    {
      key: "seasons",
      label: "Seasons",
      render: (r) => fmtBlank(r.first_season) ? "—"
        : r.first_season === r.last_season ? String(r.first_season)
        : `${r.first_season}–${r.last_season}`,
    },
    { key: "plate_appearances", label: "PA", render: (r) => fmtVal(r.plate_appearances) },
    { key: "at_bats", label: "AB", render: (r) => fmtVal(r.at_bats) },
    { key: "hits", label: "H", render: (r) => fmtVal(r.hits) },
    { key: "doubles", label: "2B", render: (r) => fmtVal(r.doubles) },
    { key: "triples", label: "3B", render: (r) => fmtVal(r.triples) },
    { key: "home_runs", label: "HR", render: (r) => fmtVal(r.home_runs) },
    { key: "walks", label: "BB", render: (r) => fmtVal(r.walks) },
    { key: "strikeouts", label: "SO", render: (r) => fmtVal(r.strikeouts) },
    { key: "hit_by_pitch", label: "HBP", render: (r) => fmtVal(r.hit_by_pitch) },
    { key: "batting_avg", label: "AVG", render: (r) => fmtRate(r.batting_avg) },
    { key: "on_base_pct", label: "OBP", render: (r) => fmtRate(r.on_base_pct) },
    { key: "slugging_pct", label: "SLG", render: (r) => fmtRate(r.slugging_pct) },
    { key: "ops", label: "OPS", render: (r) => fmtRate(r.ops) },
    { key: "strikeout_pct", label: "K%", render: (r) => fmtPct(r.strikeout_pct) },
    { key: "walk_pct", label: "BB%", render: (r) => fmtPct(r.walk_pct) },
    { key: "whiff_pct", label: "Whiff%", render: (r) => fmtPct(r.whiff_pct) },
    { key: "chase_pct", label: "Chase%", render: (r) => fmtPct(r.chase_pct) },
    { key: "csw_pct", label: "CSW%", render: (r) => fmtPct(r.csw_pct) },
    { key: "avg_pitch_velo", label: "Velo", render: (r) => fmtOne(r.avg_pitch_velo) },
    { key: "avg_exit_velo", label: "Exit Velo", render: (r) => fmtOne(r.avg_exit_velo) },
    { key: "hard_hit_pct", label: "Hard Hit%", render: (r) => fmtPct(r.hard_hit_pct) },
    { key: "barrel_pct", label: "Barrel%", render: (r) => fmtPct(r.barrel_pct) },
    { key: "last_faced_date", label: "Last Faced", render: (r) => fmtBlank(r.last_faced_date) ? "—" : formatGameDate(r.last_faced_date) },
  ];

  const opponentTeam = rows[0]?.opponent_team;

  return (
    <Modal title={`${playerName || "Player " + playerId} — Matchups`} onClose={onClose} wide>
      {matchups.loading ? <Loading /> : matchups.error ? <ErrorBox message={matchups.error} /> :
        !rows.length ? <EmptyState label={asPitcher
          ? "No opposing batters found for this game."
          : "No opposing pitchers found for this game."} /> :
        <>
          <p className="matchup-note">
            Career head-to-head vs the {rows.length} {asPitcher ? "batter" : "pitcher"}{rows.length === 1 ? "" : "s"}
            {opponentTeam ? ` ${asPitcher ? "who batted" : "who pitched"} for ${opponentTeam}` : ""} in this game
            {` · faced ${faced} of them`}. Regular season, every game on file (including games after this one).
            Small samples: weigh the PA column.
          </p>
          <DataTable rows={rows} columns={columns} compact />
        </>}
    </Modal>
  );
}

function KVGrid({ obj, narrow }) {
  if (!obj) return <EmptyState />;
  const entries = Object.entries(obj).filter(([k]) => !k.startsWith("_"));
  if (!entries.length) return <EmptyState />;
  return (
    <div className={"kv-grid" + (narrow ? " kv-grid-narrow" : "")}>
      {entries.map(([k, v]) => (
        <div className="kv" key={k}>
          <div className="kv-label">{k.replace(/_/g, " ")}</div>
          <div className={"kv-value" + (typeof v === "number" ? " num" : "")}>
            {v === null || v === undefined || v === "" ? "—" : String(v)}
          </div>
        </div>
      ))}
    </div>
  );
}

function DataTable({ rows, columns, onRowClick, compact, wrap }) {
  if (!rows) return <Loading />;
  if (!rows.length) return <EmptyState />;
  const cols = columns || Object.keys(rows[0]);
  return (
    <div className="table-scroll">
      <table className={"data-table" + (compact ? " data-table--compact" : "") + (wrap ? " data-table--wrap" : "")}>
        <thead>
          <tr>{cols.map((c) => <th key={c.key || c}>{c.label || String(c).replace(/_/g, " ")}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i} onClick={() => onRowClick && onRowClick(row)}>
              {cols.map((c) => {
                const key = c.key || c;
                const render = c.render;
                return <td key={key}>{render ? render(row) : String(row[key] ?? "—")}</td>;
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// Columns dropped outright from the Game Details panel — internal ids
// that aren't useful to display (pitcher names are shown instead).
const GAME_DETAILS_HIDE = new Set(["winning_pitcher_id", "losing_pitcher_id", "save_pitcher_id", "first_pitch"]);

// "1960-08-18T17:00:00+00:00" -> "8/18/1960 5:00 PM". Parsed from the raw
// string (not `new Date(...)`) so we render the wall-clock time the DB
// gave us, not that time shifted into the browser's local timezone.
function formatFirstPitch(v) {
  if (!v) return v;
  const m = String(v).match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})/);
  if (!m) return v;
  const [, year, month, day, hour, minute] = m;
  let h = parseInt(hour, 10);
  const ampm = h >= 12 ? "PM" : "AM";
  h = h % 12 || 12;
  return `${parseInt(month, 10)}/${parseInt(day, 10)}/${year} ${h}:${minute} ${ampm}`;
}

// "1960-08-18" or "1960-08-18T00:00:00" -> "8/18/1960". Date-only, unlike
// formatFirstPitch above -- game_date has no wall-clock time worth
// preserving.
function formatGameDate(v) {
  if (!v) return v;
  const m = String(v).match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (!m) return v;
  const [, year, month, day] = m;
  return `${parseInt(month, 10)}/${parseInt(day, 10)}/${year}`;
}

// Reshapes the raw `/games/:pk/details` row for display: drops noisy
// id/load columns, collapses every home_*/away_* field down to a single
// team-name row, and formats attendance + first pitch.
function formatGameDetails(obj) {
  if (!obj) return obj;
  const out = {};
  for (const [k, v] of Object.entries(obj)) {
    if (k.startsWith("_")) continue;
    if (GAME_DETAILS_HIDE.has(k)) continue;
    if (/load_id$/i.test(k)) continue;

    if (/^home_/i.test(k)) {
      if (/^home_team_name$/i.test(k)) out["Home Team"] = v;
      continue;
    }
    if (/^away_/i.test(k)) {
      if (/^away_team_name$/i.test(k)) out["Away Team"] = v;
      continue;
    }
    if (k === "attendance") {
      out[k] = v == null || v === "" ? v : Number(v).toLocaleString();
      continue;
    }
    if (k === "first_pitch") {
      out[k] = formatFirstPitch(v);
      continue;
    }
    out[k] = v;
  }
  return out;
}

function BackLink({ onClick, label }) {
  return <button className="back-link" onClick={onClick}>← {label || "Back"}</button>;
}

// ---------------------------------------------------------------------
// Games
// ---------------------------------------------------------------------

function GamesView({ onSelectGame, onSelectTeam }) {
  const [mode, setMode] = useState("season"); // 'season' | 'team'
  const [season, setSeason] = useState("");
  const [teamId, setTeamId] = useState("");
  const [opponentId, setOpponentId] = useState("");

  const seasons = useApi("/seasons");
  const teams = useApi("/teams");

  const gamesPath =
    mode === "season" && season ? `/games?season=${season}` :
    mode === "team" && teamId ? `/games?team_id=${teamId}${opponentId ? `&opponent_id=${opponentId}` : ""}` :
    null;
  const games = useApi(gamesPath, !!gamesPath);

  const gameColumns = [
    { key: "game_date", label: "Date" },
    {
      key: "matchup", label: "Matchup",
      render: (r) => (
        <div className="matchup">
          <span className="abbr" onClick={(e) => { e.stopPropagation(); onSelectTeam(r.away_team_id); }}>
            {r.away_team_abbr}
          </span>
          <span className="at">@</span>
          <span className="abbr gold" onClick={(e) => { e.stopPropagation(); onSelectTeam(r.home_team_id); }}>
            {r.home_team_abbr}
          </span>
        </div>
      ),
    },
  ];

  return (
    <div>
      <h2 className="section-title">Games</h2>

      <div className="controls-row">
        <div className="field">
          <label>Browse by</label>
          <select value={mode} onChange={(e) => { setMode(e.target.value); setSeason(""); setTeamId(""); setOpponentId(""); }}>
            <option value="season">Season</option>
            <option value="team">Team</option>
          </select>
        </div>

        {mode === "season" && (
          <div className="field">
            <label>Season</label>
            <select value={season} onChange={(e) => setSeason(e.target.value)}>
              <option value="">Select a season…</option>
              {seasons.data?.map((s) => <option key={s.season} value={s.season}>{s.season}</option>)}
            </select>
          </div>
        )}

        {mode === "team" && (
          <>
            <div className="field">
              <label>Team</label>
              <select value={teamId} onChange={(e) => { setTeamId(e.target.value); setOpponentId(""); }}>
                <option value="">Select a team…</option>
                {teams.data?.map((t) => <option key={t.team_id} value={t.team_id}>{t.team_name}</option>)}
              </select>
            </div>
            {teamId && (
              <div className="field">
                <label>&nbsp;</label>
                <button className="back-link" style={{ marginBottom: 0 }} onClick={() => onSelectTeam(teamId)}>
                  View team details →
                </button>
              </div>
            )}
            {teamId && (
              <div className="field">
                <label>Opponent (optional)</label>
                <select value={opponentId} onChange={(e) => setOpponentId(e.target.value)}>
                  <option value="">All opponents</option>
                  {teams.data
                    ?.filter((t) => String(t.team_id) !== String(teamId))
                    .sort((a, b) => a.abbreviation.localeCompare(b.abbreviation))
                    .map((t) => <option key={t.team_id} value={t.team_id}>{t.abbreviation} — {t.team_name}</option>)}
                </select>
              </div>
            )}
          </>
        )}
      </div>

      {seasons.error && <ErrorBox message={seasons.error} />}
      {teams.error && <ErrorBox message={teams.error} />}

      {gamesPath ? (
        games.loading ? <Loading label="Loading games…" /> :
        games.error ? <ErrorBox message={games.error} /> :
        <DataTable rows={games.data} columns={gameColumns} onRowClick={(g) => onSelectGame(g.game_pk)} />
      ) : (
        <EmptyState label="Choose a season or team above to see games." />
      )}
    </div>
  );
}

// Column sets for the two stat tables in the Players panel. `sum: true`
// columns get added up in the totals row; rate stats (AVG, ERA) don't —
// summing a batting average or ERA across players is meaningless, so
// those show "—" in the totals row instead.
const BATTER_FIELDER_COLUMNS = [
  { key: "player_name", label: "Player" },
  { key: "position_name", label: "Pos" },
  { key: "batting_at_bats", label: "AB", sum: true },
  { key: "batting_runs", label: "R", sum: true },
  { key: "batting_hits", label: "H", sum: true },
  { key: "batting_doubles", label: "2B", sum: true },
  { key: "batting_triples", label: "3B", sum: true },
  { key: "batting_home_runs", label: "HR", sum: true },
  { key: "batting_rbi", label: "RBI", sum: true },
  { key: "batting_walks", label: "BB", sum: true },
  { key: "batting_strikeouts", label: "SO", sum: true },
  { key: "batting_stolen_bases", label: "SB", sum: true },
  { key: "batting_avg", label: "AVG" },
  { key: "fielding_putouts", label: "PO", sum: true },
  { key: "fielding_assists", label: "A", sum: true },
  { key: "fielding_errors", label: "E", sum: true },
];

const PITCHER_COLUMNS = [
  { key: "player_name", label: "Player" },
  { key: "innings_pitched", label: "IP", innings: true },
  { key: "pitching_hits_allowed", label: "H", sum: true },
  { key: "pitching_runs_allowed", label: "R", sum: true },
  { key: "pitching_earned_runs", label: "ER", sum: true },
  { key: "pitching_walks", label: "BB", sum: true },
  { key: "pitching_strikeouts", label: "SO", sum: true },
  { key: "pitching_home_runs_allowed", label: "HR", sum: true },
  { key: "pitching_era", label: "ERA" },
];

// Baseball innings-pitched notation is thirds, not decimal — "6.1" means
// 6⅓ innings (19 outs), not 6.1 innings. Summing the raw numbers with
// normal addition would silently produce wrong totals (e.g. two 0.2 lines
// should total 1.1, not 0.4), so convert to outs, sum, then convert back.
function sumInningsPitched(rows, key) {
  let outs = 0;
  for (const r of rows) {
    const v = parseFloat(r[key]);
    if (!isNaN(v)) {
      const whole = Math.trunc(v);
      const thirds = Math.round((v - whole) * 10); // the digit after the dot: 0, 1, or 2
      outs += whole * 3 + (thirds === 1 || thirds === 2 ? thirds : 0);
    }
  }
  return `${Math.trunc(outs / 3)}.${outs % 3}`;
}

function StatsTable({ title, rows, columns, onRowClick }) {
  if (!rows.length) return null;
  return (
    <div className="stats-table-block">
      <p className="panel-title">{title}</p>
      <div className="table-scroll">
        <table className="data-table data-table--compact">
          <thead>
            <tr>{columns.map((c) => <th key={c.key}>{c.label}</th>)}</tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i} onClick={() => onRowClick && onRowClick(r)}>
                {columns.map((c) => (
                  <td key={c.key}>
                    {c.render
                      ? c.render(r)
                      : (r[c.key] === null || r[c.key] === undefined || r[c.key] === "" ? "—" : String(r[c.key]))}
                  </td>
                ))}
              </tr>
            ))}
            <tr className="totals-row">
              {columns.map((c, i) => {
                if (i === 0) return <td key={c.key}>Total</td>;
                if (c.innings) return <td key={c.key}>{sumInningsPitched(rows, c.key)}</td>;
                if (c.sum) return <td key={c.key}>{rows.reduce((s, r) => s + (Number(r[c.key]) || 0), 0)}</td>;
                return <td key={c.key}>—</td>;
              })}
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  );
}

// Appends an Actions column ([Matchup] / YTD / Awards / Draft, optionally
// Transactions) onto a base column set. `role` is "batter" or "pitcher" —
// passed straight through to the YTD and matchup endpoints so the backend
// knows which side the player is on. includeTransactions and includeMatchup
// are opt-in: the game box score (GamePlayersStats) shows Matchup, the
// Players tab shows Transactions. includeConnections needs a game (the
// popup compares against that game's roster).
function withActions(baseColumns, role, onAction, includeTransactions = false, includeMatchup = false, includeConnections = false) {
  return [
    ...baseColumns,
    {
      key: "_actions",
      label: "Actions",
      render: (r) => (
        <div className="action-btns">
          {includeMatchup && (
            <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("matchup", r, role); }}>Matchup</button>
          )}
          <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("ytd", r, role); }}>YTD</button>
          <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("awards", r, role); }}>Awards</button>
          <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("draft", r, role); }}>Draft</button>
          {includeTransactions && (
            <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("transactions", r, role); }}>Transactions</button>
          )}
          {includeConnections && (
            <button className="mini-btn" onClick={(e) => { e.stopPropagation(); onAction("connections", r, role); }}>Connections</button>
          )}
        </div>
      ),
    },
  ];
}

function GamePlayersStats({ gamePk }) {
  const stats = useApi(`/games/${gamePk}/players-stats`);
  const [modal, setModal] = useState(null); // {type: 'matchup'|'ytd'|'awards'|'draft'|'connections', id, name, role}

  if (stats.loading) return <Loading />;
  if (stats.error) return <ErrorBox message={stats.error} />;
  const rows = stats.data || [];
  if (!rows.length) return <EmptyState label="No player stats for this game." />;

  const isBatter = (r) => r.player_role === "Batter/Fielder" || r.player_role === "Both";
  const isPitcher = (r) => r.player_role === "Pitcher" || r.player_role === "Both";

  const homeBatters = rows.filter((r) => r.is_home && isBatter(r));
  const homePitchers = rows.filter((r) => r.is_home && isPitcher(r));
  const awayBatters = rows.filter((r) => !r.is_home && isBatter(r));
  const awayPitchers = rows.filter((r) => !r.is_home && isPitcher(r));

  const homeTeam = rows.find((r) => r.is_home)?.team_name || "Home";
  const awayTeam = rows.find((r) => !r.is_home)?.team_name || "Away";

  const openModal = (type, r, role) => setModal({ type, id: r.player_id, name: r.player_name, role });

  return (
    <div>
      <StatsTable title={`${homeTeam} — Batting/Fielding`} rows={homeBatters}
        columns={withActions(BATTER_FIELDER_COLUMNS, "batter", openModal, false, true, true)} />
      <StatsTable title={`${homeTeam} — Pitching`} rows={homePitchers}
        columns={withActions(PITCHER_COLUMNS, "pitcher", openModal, false, true, true)} />
      <StatsTable title={`${awayTeam} — Batting/Fielding`} rows={awayBatters}
        columns={withActions(BATTER_FIELDER_COLUMNS, "batter", openModal, false, true, true)} />
      <StatsTable title={`${awayTeam} — Pitching`} rows={awayPitchers}
        columns={withActions(PITCHER_COLUMNS, "pitcher", openModal, false, true, true)} />

      {modal?.type === "matchup" && (
        <PlayerMatchupModal playerId={modal.id} playerName={modal.name} gamePk={gamePk} role={modal.role} onClose={() => setModal(null)} />
      )}
      {modal?.type === "ytd" && (
        <PlayerYtdModal playerId={modal.id} playerName={modal.name} gamePk={gamePk} role={modal.role} onClose={() => setModal(null)} />
      )}
      {modal?.type === "awards" && (
        <PlayerAwardsModal playerId={modal.id} playerName={modal.name} onClose={() => setModal(null)} />
      )}
      {modal?.type === "draft" && (
        <PlayerDraftModal playerId={modal.id} playerName={modal.name} onClose={() => setModal(null)} />
      )}
      {modal?.type === "connections" && (
        <PlayerConnectionsModal playerId={modal.id} playerName={modal.name} gamePk={gamePk} onClose={() => setModal(null)} />
      )}
    </div>
  );
}

/* ── Team Records / Splits panel ─────────────────────────────────────── */
function fmtRecord(w, l) {
  if (w == null && l == null) return '—';
  const total = (w ?? 0) + (l ?? 0);
  const pct = total > 0 ? ((w ?? 0) / total).toFixed(3).replace(/^0/, '') : '.000';
  return { wl: `${w ?? 0}–${l ?? 0}`, pct };
}

function RecordSplit({ label, wins, losses, highlight }) {
  const r = fmtRecord(wins, losses);
  if (typeof r === 'string') return null;
  return (
    <div className="records-split">
      <span className="records-split-label">{label}</span>
      <span className="records-split-value" style={highlight ? { color: 'var(--gold)' } : undefined}>
        {r.wl}<span className="pct">{r.pct}</span>
      </span>
    </div>
  );
}

function TeamRecordBlock({ row }) {
  const dh = row.double_header;
  const dn = row.day_night;
  const hour = row.start_hour != null ? `${row.start_hour}:xx` : null;

  return (
    <div className={`records-team-block ${row.is_home ? 'home' : 'away'}`}>
      <div className="records-matchup-header">
        <span className={`records-team-name ${row.is_home ? 'home' : 'away'}`}>
          {row.team_name}
        </span>
        <span className="records-vs">{row.is_home ? 'vs' : '@'} {row.opponent_team_name}</span>
      </div>
      <div className="records-grid">
        <RecordSplit label="vs Opponent"  wins={row.wins_to_date_opponent}  losses={row.losses_to_date_opponent}  highlight />
        <RecordSplit label="At This Venue" wins={row.wins_to_date_venue}     losses={row.losses_to_date_venue} />
        <RecordSplit label={`Day/Night — ${dn ?? '?'}`}
          wins={dn === 'N' ? row.wins_to_date_day_night_night : row.wins_to_date_day_night_day}
          losses={dn === 'N' ? row.losses_to_date_day_night_night : row.losses_to_date_day_night_day} />
        {hour && <RecordSplit label={`Start ${hour}`} wins={row.wins_to_date_start_hour} losses={row.losses_to_date_start_hour} />}
        {dh === 'Y' && <RecordSplit label="Doubleheader (Y)" wins={row.wins_to_date_doubleheader_y} losses={row.losses_to_date_doubleheader_y} />}
        {dh === 'S' && <RecordSplit label="Doubleheader (S)" wins={row.wins_to_date_doubleheader_s} losses={row.losses_to_date_doubleheader_s} />}
        {dh === 'N' && <RecordSplit label="Single game"      wins={row.wins_to_date_doubleheader_n} losses={row.losses_to_date_doubleheader_n} />}
        {row.is_interleague === 1 && (
          <RecordSplit label="Interleague" wins={row.wins_to_date_interleague} losses={row.losses_to_date_interleague} />
        )}
        <RecordSplit label="This Series"      wins={row.wins_to_date_series}            losses={row.losses_to_date_series} />
        <RecordSplit label={`Series Gm ${row.series_game_number ?? '?'}`}
          wins={row.wins_to_date_series_game_number} losses={row.losses_to_date_series_game_number} />
        {row.games_in_series != null && (
          <RecordSplit label={`${row.games_in_series}-Gm Series`}
            wins={row.wins_to_date_games_in_series} losses={row.losses_to_date_games_in_series} />
        )}
      </div>
    </div>
  );
}

function GameTeamRecords({ gamePk }) {
  const { data, loading, error } = useApi(`/games/${gamePk}/team-records`);
  if (loading) return <div className="panel records-panel"><Loading /></div>;
  if (error)   return <div className="panel records-panel"><ErrorBox message={error} /></div>;
  if (!data || data.length === 0) return null;

  return (
    <div className="panel records-panel">
      <p className="panel-title">Season Records &amp; Splits (entering this game)</p>
      <div className="records-teams-row">
        {data.map((row, i) => <TeamRecordBlock key={i} row={row} />)}
      </div>
    </div>
  );
}

/* ── Game detail view ─────────────────────────────────────────────────── */
function GameDetailView({ gamePk, onBack, onSelectPlayer }) {
  const details = useApi(`/games/${gamePk}/details`);
  const matchup = useApi(`/games/${gamePk}/matchup`);
  const umpires = useApi(`/games/${gamePk}/umpires`);
  const performance = useApi(`/games/${gamePk}/umpire-performance`);

  // Umpire performance's full schema isn't known ahead of time (SELECT *),
  // so build its column list dynamically: drop ids that aren't useful to
  // show (game_pk is implied by the page, official_id is replaced by the
  // joined umpire name, load_id is dlt/pipeline metadata), and lead with
  // the umpire's name instead of their id.
  const performanceColumns = performance.data?.length
    ? (() => {
        const HIDE = new Set(["game_pk", "load_id", "official_id"]);
        const keys = Object.keys(performance.data[0]).filter(
          (k) => !HIDE.has(k) && !/(^|_)key$/i.test(k) && k !== "full_name"
        );
        const cols = [];
        if ("full_name" in performance.data[0]) cols.push({ key: "full_name", label: "Official" });
        return cols.concat(keys);
      })()
    : undefined;

  return (
    <div>
      <BackLink onClick={onBack} label="Back to games" />
      <h2 className="section-title">
        {matchup.data && matchup.data.away_team_name && matchup.data.home_team_name
          ? <>{matchup.data.away_team_name} <span className="at">@</span> {matchup.data.home_team_name}</>
          : `Game ${gamePk}`}
      </h2>
      {matchup.data && matchup.data.game_date && (
        <p className="game-subtitle">{formatGameDate(matchup.data.game_date)}</p>
      )}

      <GameTeamRecords gamePk={gamePk} />

      <div className="game-detail-grid">
        <div className="panel">
          <p className="panel-title">Game details</p>
          {details.loading ? <Loading /> : details.error ? <ErrorBox message={details.error} /> :
            <KVGrid obj={formatGameDetails(details.data)} narrow />}
        </div>

        <div className="panel">
          <p className="panel-title">Players</p>
          <GamePlayersStats gamePk={gamePk} />
        </div>

        <div>
          <div className="panel">
            <p className="panel-title">Umpires</p>
            {umpires.loading ? <Loading /> : umpires.error ? <ErrorBox message={umpires.error} /> :
              <DataTable rows={umpires.data} columns={["official_type", "full_name"]} />}
          </div>

          <div className="panel">
            <p className="panel-title">Umpire performance</p>
            {performance.loading ? <Loading /> : performance.error ? <ErrorBox message={performance.error} /> :
              <DataTable rows={performance.data} columns={performanceColumns} wrap />}
          </div>
        </div>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// Players
// ---------------------------------------------------------------------

function PlayersView({ activeGamePk, onSelectPlayer }) {
  // Team: "" = default list (this game's players, or all players when no
  // game is selected); otherwise a team_id whose roster is fetched for the
  // active game's season (or the team's latest season with no game).
  // Position: "" = all; filtered client-side from whatever list is shown.
  const [teamId, setTeamId] = useState("");
  const [position, setPosition] = useState("");

  // Picking a different game resets both filters back to that game.
  useEffect(() => { setTeamId(""); setPosition(""); }, [activeGamePk]);

  const teams = useApi("/teams");
  const gameVenue = useApi(activeGamePk ? `/games/${activeGamePk}/venue` : null, !!activeGamePk);

  const listPath = teamId
    ? `/teams/${teamId}/players${activeGamePk ? `?game_pk=${activeGamePk}` : ""}`
    : activeGamePk ? `/games/${activeGamePk}/players` : "/players";
  const list = useApi(listPath);

  const [modal, setModal] = useState(null); // {type, id, name, role}

  // /players (ALL_PLAYERS) and the bio lists use different column names.
  const posOf = (r) => r.position ?? r.position__name ?? "";
  const idOf = (r) => r.id ?? r.player_id;

  const rows = list.data || [];
  const positions = [...new Set(rows.map(posOf).filter(Boolean))].sort();
  const shown = position ? rows.filter((r) => posOf(r) === position) : rows;
  const isBioList = !!teamId || !!activeGamePk;

  const allPlayersColumns = [
    { key: "full_name", label: "Name" },
    { key: "position__name", label: "Position" },
  ];

  // GAME_PLAYER_DETAIL / TEAM_PLAYERS columns -- 'id' is the player key
  // (matches dw.mlbplayers, not 'player_id'), 'height/weight' is accessed
  // via bracket notation since the SQL alias contains a slash.
  const bioColumns = [
    { key: "full_name", label: "Name" },
    { key: "team_name", label: "Team" },
    { key: "position", label: "Position" },
    { key: "current_age", label: "Age" },
    { key: "height/weight", label: "Ht/Wt" },
    { key: "Bats/Throws", label: "Bats/Throws" },
    { key: "debut", label: "MLB Debut" },
    { key: "birth_place", label: "Birthplace" },
  ];

  const openModal = (type, r) => {
    const role = posOf(r) === "Pitcher" ? "pitcher" : "batter";
    setModal({ type, id: idOf(r), name: r.full_name, role });
  };

  const teamName = (teams.data || []).find((t) => String(t.team_id) === String(teamId))?.team_name;
  const listTitle = teamId
    ? `${teamName || "Team"} players${activeGamePk ? ` (season of game ${activeGamePk})` : " (latest season)"}`
    : activeGamePk ? `Players in game ${activeGamePk}` : "All players";

  return (
    <div>
      <h2 className="section-title">Players</h2>

      {activeGamePk && (
        <div className="panel">
          <p className="panel-title">Venue for game {activeGamePk}</p>
          {gameVenue.loading ? <Loading /> : gameVenue.error ? <ErrorBox message={gameVenue.error} /> : <KVGrid obj={gameVenue.data} />}
        </div>
      )}

      <div className="controls-row">
        <div className="field">
          <label htmlFor="playersTeam">Team</label>
          <select id="playersTeam" value={teamId}
            onChange={(e) => setTeamId(e.target.value)}>
            <option value="">{activeGamePk ? `This game (${activeGamePk})` : "All players"}</option>
            {(teams.data || []).map((t) => (
              <option key={t.team_id} value={t.team_id}>{t.team_name}</option>
            ))}
          </select>
        </div>
        <div className="field">
          <label htmlFor="playersPosition">Position</label>
          <select id="playersPosition" value={position}
            onChange={(e) => setPosition(e.target.value)}>
            <option value="">All positions</option>
            {/* keep a selected position listed even if this list has none */}
            {[...new Set([...positions, position].filter(Boolean))].sort().map((pos) => (
              <option key={pos} value={pos}>{pos}</option>
            ))}
          </select>
        </div>
      </div>

      <div className="panel">
        <p className="panel-title">
          {listTitle}{list.data ? ` \u00b7 ${shown.length} player${shown.length === 1 ? "" : "s"}` : ""}
        </p>
        {(() => {
          if (list.loading) return <Loading />;
          if (list.error) return <ErrorBox message={list.error} />;
          if (!shown.length) {
            return <EmptyState label={position ? `No ${position.toLowerCase()}s in this list.` : "No players found."} />;
          }
          if (!isBioList) {
            return <DataTable rows={shown} columns={allPlayersColumns} onRowClick={(p) => onSelectPlayer(idOf(p))} />;
          }
          return (
            <DataTable rows={shown}
              columns={activeGamePk ? withActions(bioColumns, null, openModal, true, false, true) : bioColumns}
              onRowClick={(p) => onSelectPlayer(idOf(p))} />
          );
        })()}
      </div>

      {activeGamePk && modal?.type === "ytd" && (
        <PlayerYtdModal playerId={modal.id} playerName={modal.name} gamePk={activeGamePk} role={modal.role} onClose={() => setModal(null)} />
      )}
      {activeGamePk && modal?.type === "awards" && (
        <PlayerAwardsModal playerId={modal.id} playerName={modal.name} onClose={() => setModal(null)} />
      )}
      {activeGamePk && modal?.type === "draft" && (
        <PlayerDraftModal playerId={modal.id} playerName={modal.name} onClose={() => setModal(null)} />
      )}
      {activeGamePk && modal?.type === "transactions" && (
        <PlayerTransactionsModal playerId={modal.id} playerName={modal.name} onClose={() => setModal(null)} />
      )}
      {activeGamePk && modal?.type === "connections" && (
        <PlayerConnectionsModal playerId={modal.id} playerName={modal.name} gamePk={activeGamePk} onClose={() => setModal(null)} />
      )}
    </div>
  );
}

function PlayerDetailView({ playerId, onBack, onSelectTeam }) {
  const player = useApi(`/players/${playerId}`);
  const isPitcher = (player.data?.primary_position || player.data?.primaryPosition || "").toString().toUpperCase().includes("P");
  const atBats = useApi(`/players/${playerId}/at-bats?role=${isPitcher ? "pitcher" : "batter"}`, !player.loading);
  const draft = useApi(`/players/${playerId}/draft`);
  const awards = useApi(`/players/${playerId}/awards`);

  return (
    <div>
      <BackLink onClick={onBack} label="Back to players" />
      <h2 className="section-title">Player {playerId}</h2>

      <div className="panel">
        <p className="panel-title">Bio</p>
        {player.loading ? <Loading /> : player.error ? <ErrorBox message={player.error} /> : <KVGrid obj={player.data} />}
      </div>

      <div className="panel">
        <p className="panel-title">{isPitcher ? "At-bats faced (pitching)" : "At-bats (batting)"}</p>
        {atBats.loading ? <Loading /> : atBats.error ? <ErrorBox message={atBats.error} /> : <DataTable rows={atBats.data} />}
      </div>

      <div className="panel">
        <p className="panel-title">Draft</p>
        {draft.loading ? <Loading /> : draft.error ? <ErrorBox message={draft.error} /> :
          !draft.data || !Object.keys(draft.data).length ? <EmptyState label="No draft record on file" /> :
          <KVGrid obj={draft.data} />}
      </div>

      <div className="panel">
        <p className="panel-title">Awards</p>
        {awards.loading ? <Loading /> : awards.error ? <ErrorBox message={awards.error} /> : <DataTable rows={awards.data} />}
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// Teams
// ---------------------------------------------------------------------

function TeamDetailView({ teamId, onBack }) {
  const team = useApi(`/teams/${teamId}`);
  const venue = useApi(`/teams/${teamId}/venue`);
  const draft = useApi(`/teams/${teamId}/draft`);

  return (
    <div>
      <BackLink onClick={onBack} label="Back" />
      <h2 className="section-title">Team {teamId}</h2>

      <div className="panel">
        <p className="panel-title">Team info</p>
        {team.loading ? <Loading /> : team.error ? <ErrorBox message={team.error} /> : <KVGrid obj={team.data} />}
      </div>

      <div className="panel">
        <p className="panel-title">Venue</p>
        {venue.loading ? <Loading /> : venue.error ? <ErrorBox message={venue.error} /> : <KVGrid obj={venue.data} />}
      </div>

      <div className="panel">
        <p className="panel-title">Draft picks</p>
        {draft.loading ? <Loading /> : draft.error ? <ErrorBox message={draft.error} /> : <DataTable rows={draft.data} />}
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// Simple list menu pages
// ---------------------------------------------------------------------

function SimpleListView({ title, path }) {
  const { data, loading, error } = useApi(path);
  return (
    <div>
      <h2 className="section-title">{title}</h2>
      <div className="panel">
        {loading ? <Loading /> : error ? <ErrorBox message={error} /> : <DataTable rows={data} />}
      </div>
    </div>
  );
}

function NotSpecifiedView({ title, path }) {
  const { data } = useApi(path);
  return (
    <div>
      <h2 className="section-title">{title}</h2>
      <div className="panel">
        <p className="panel-title">Not specified yet</p>
        <p className="empty-state">{data?.message || "This section wasn't described in the spec — say what it should show and it'll get built out."}</p>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------
// App shell
// ---------------------------------------------------------------------

const TABS = ["Games", "Players", "Awards", "Draft", "Umpires", "Matchups", "Pitcher"];

function App() {
  const [tab, setTab] = useState("Games");
  const [view, setView] = useState(null); // {type: 'gameDetail'|'playerDetail'|'teamDetail', id}
  const [activeGamePk, setActiveGamePk] = useState(null); // last selected game, used by Players tab

  const goTab = (t) => { setTab(t); setView(null); };

  let content;
  if (view?.type === "gameDetail") {
    content = (
      <GameDetailView
        gamePk={view.id}
        onBack={() => setView(null)}
        onSelectPlayer={(id) => setView({ type: "playerDetail", id })}
      />
    );
  } else if (view?.type === "playerDetail") {
    content = <PlayerDetailView playerId={view.id} onBack={() => setView(null)} />;
  } else if (view?.type === "teamDetail") {
    content = <TeamDetailView teamId={view.id} onBack={() => setView(null)} />;
  } else {
    switch (tab) {
      case "Games":
        content = (
          <GamesView
            onSelectGame={(pk) => { setActiveGamePk(pk); setView({ type: "gameDetail", id: pk }); }}
            onSelectTeam={(id) => setView({ type: "teamDetail", id })}
          />
        );
        break;
      case "Players":
        content = <PlayersView activeGamePk={activeGamePk} onSelectPlayer={(id) => setView({ type: "playerDetail", id })} />;
        break;
      case "Awards":
        content = <SimpleListView title="Awards" path="/awards" />;
        break;
      case "Draft":
        content = <SimpleListView title="Draft" path="/draft" />;
        break;
      case "Umpires":
        content = <SimpleListView title="Umpires" path="/umpires" />;
        break;
      case "Matchups":
        content = <NotSpecifiedView title="Matchups" path="/matchups" />;
        break;
      case "Pitcher":
        content = <NotSpecifiedView title="Pitcher" path="/pitchers" />;
        break;
      default:
        content = null;
    }
  }

  return (
    <div>
      <header className="app-header">
        <div className="brand-row">
          <div className="brand">MLB <span>Explorer</span></div>
          <div className="brand-sub">silver schema · live</div>
        </div>
        <nav className="tab-row">
          {TABS.map((t) => (
            <button key={t} className={"tab" + (tab === t && !view ? " active" : "")} onClick={() => goTab(t)}>
              {t}
            </button>
          ))}
        </nav>
      </header>
      <main className="page">{content}</main>
    </div>
  );
}

ReactDOM.createRoot(document.getElementById("root")).render(<App />);
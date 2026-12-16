import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { ensureShared, expect, test, until } from "./harness";

// Viewer privacy of a review return: the negative viewer case, run before any positive one.
//
// Question: can a person or agent who may read only the writer's task T_w see the
// reviewer's text that reached the writer W's run?
//
// Real: the worker's in-process stack (embedded Postgres, HTTP routes, heartbeat queue with
// the process adapter, run logs, the live-event websocket). Seeded by SQL (setup only): the
// agents, a second human with an operator membership and a company-scoped board key, the
// reviewer task T_r (private) and the writer task T_w (open).
//
// Viewers, both able to read T_w and neither able to read T_r:
//   V_a  an agent actor with its own key (POST /agents/:id/keys), no connection capability;
//   V_h  a board member (operator, company-scoped board key), not an instance admin.
// Each crawls every route keyed to T_w or its runs, the export and workspace routes, and
// the live-event websocket during the run (V_a only: a board key is not a websocket
// credential). The local board (instance admin) crawls the same as the detector control.
// A database scan then names every column that holds a canary.
//
// Canaries: body tokens at the start, middle and end of the finding body, plus a key and a
// path shorter than the output redactor's 8-character floor.
//
// Each response is split into writer-side rows (wake payload, context, receipts, activity)
// and W's own output (run log, stdout/stderr excerpts, resultJson, live log events):
//   - any canary in writer-side rows fails: they carry ordinals and digests only;
//   - a body canary in W's output fails: bodies are masked in stored output;
//   - a short key or path that W itself echoed is W's own output: reported, not failed.
//
// The return path (`sealed`): the wake carries a return id, ordinals and a digest only. The
// text is registered for W's run in this process, which hosts the server, standing in for
// the delivery seal, and handed to W's process, which echoes it. With the delivery seal in
// place the same crawl runs on real return rows.
//
// Short echo (`sealed_short`): as the return path, and W then echoes the finding's short key and
// path alone, outside the block. They are below the redactor's floor, so they stay readable. That is
// W's own output under the writer task's rules: the case reports exactly what a viewer of only the
// writer task reads (values, surfaces, the text around each), and does not fail on it.
//
// Detector control (`wake text`): the text rides a generic board wake. Today readers of the
// task see that text; this is existing behaviour outside the return path. The crawl must find it.

const tok = (n: number) => randomBytes(n).toString("base64url").replace(/[-_]/g, "x");
type Canaries = Record<"bodyStart" | "bodyMid" | "bodyEnd" | "key" | "path", string>;
const SHORT = new Set(["key", "path"]);
const OUTPUT_KEYS = new Set(["stdoutExcerpt", "stderrExcerpt", "resultJson"]);
const OUTPUT_COLUMNS = new Set(["heartbeat_runs.stdout_excerpt", "heartbeat_runs.stderr_excerpt", "heartbeat_runs.result_json"]);
const REDACTED = "***REDACTED***";

function canaries(): Canaries {
  return { bodyStart: "CNRYs" + tok(9), bodyMid: "CNRYm" + tok(9), bodyEnd: "CNRYe" + tok(9), key: "k" + tok(3), path: "q" + tok(2) + ".ts" }; // 5 and 7 characters
}
function canariesIn(c: Canaries, value: unknown): string[] {
  const s = typeof value === "string" ? value : JSON.stringify(value ?? null);
  return Object.keys(c).filter((name) => s.includes(c[name as keyof Canaries]));
}
function splitOutput(value: unknown, rows: unknown[] = [], output: unknown[] = []) {
  if (Array.isArray(value)) { for (const entry of value) splitOutput(entry, rows, output); return { rows, output }; }
  if (!value || typeof value !== "object") { rows.push(value); return { rows, output }; }
  for (const [key, entry] of Object.entries(value)) {
    if (OUTPUT_KEYS.has(key)) output.push(entry); else { rows.push(key); splitOutput(entry, rows, output); }
  }
  return { rows, output };
}
function classify(c: Canaries, surface: string, text: string) {
  let value: unknown; try { value = JSON.parse(text); } catch { value = text; }
  const isOutput = /\/heartbeat-runs\/[^/]+\/log$/.test(surface) || surface === "events/ws:heartbeat.run.log";
  const parts = isOutput ? { rows: [], output: [value] } : splitOutput(value);
  const inRows = canariesIn(c, parts.rows);
  const inOutput = canariesIn(c, parts.output);
  return {
    failing: [...new Set([...inRows, ...inOutput.filter((n) => !SHORT.has(n))])],
    echoedShort: inOutput.filter((n) => SHORT.has(n) && !inRows.includes(n)),
    inRows, inOutput,
  };
}

// W: echoes its wake context and, on the sealed run only, the block it was handed.
const writerScript = `
const {PAPERCLIP_API_URL:base,PAPERCLIP_RUN_ID:run,PAPERCLIP_API_KEY:key,VIEWER_SEAL_DIR:sealDir}=process.env;
if(!key||!run) throw Error('no run authorization');
const r=await fetch(base+'/api/heartbeat-runs/'+run,{headers:{authorization:'Bearer '+key,'X-Paperclip-Run-Id':run}});
const info=await r.json();
console.log('[viewer-writer] my wake context:',JSON.stringify({wakeReason:info.contextSnapshot?.wakeReason??null,paperclipWake:info.contextSnapshot?.paperclipWake??null}));
if(sealDir){const fs=await import('node:fs');const own=sealDir+'/sealed-'+run+'.txt';const end=Date.now()+60000;
  while(!fs.existsSync(own)&&!fs.existsSync(sealDir+'/seal-issued')){if(Date.now()>end) throw Error('no seal');await new Promise(r=>setTimeout(r,100));}
  if(fs.existsSync(own)) console.log('[viewer-writer] the finding I was given:',fs.readFileSync(own,'utf8'));
  const short=sealDir+'/short-'+run+'.json';
  if(fs.existsSync(short)){const x=JSON.parse(fs.readFileSync(short,'utf8'));console.log('[viewer-writer] fixing',x.path,'for',x.key);}
  else console.log('[viewer-writer] later run; no sealed block');}
`;

type Viewer = { name: string; token: string | null; kind: "agent_key" | "board_key" | "local_board" };
type Leak = { viewer: string; surface: string; status: unknown; canaries: string[]; inRows: string[]; inOutput: string[] };

async function crawlCase(mode: "sealed" | "sealed_short" | "wake_text") {
  const s: any = await ensureShared();
  const sql = s.sql;
  const origin: string = s.origin;
  const port = new URL(origin).port;
  const fetchReal: typeof fetch = s.realFetch;
  const C = canaries();
  const BODY = `${C.bodyStart} The added line divides by zero; ${C.bodyMid} guard the divisor before use. ${C.bodyEnd}`;
  const FINDING = { key: C.key, path: C.path, line: 2, side: "RIGHT", severity: "error", category: "correctness", body: BODY };
  const BLOCK = `Review finding 1 of 1 (error) ${C.path}:2 [${C.key}]\n${BODY}`;
  const sealDir = path.join(s.home, `viewer-seal-${tok(4)}`);
  const { mkdirSync } = await import("node:fs");
  mkdirSync(sealDir);

  const http = async (pathname: string, o: { token?: string | null; method?: string; body?: unknown } = {}) => {
    const res = await fetchReal(origin + "/api" + pathname, {
      method: o.method ?? "GET",
      headers: { "content-type": "application/json", origin, ...(o.token ? { authorization: "Bearer " + o.token } : {}) },
      body: o.body === undefined ? undefined : JSON.stringify(o.body),
    });
    return { status: res.status, text: await res.text() };
  };

  const company = await s.api("/companies", { name: `Viewer privacy ${mode}` });
  const companyId: string = company.id;
  const addAgent = async (name: string, script?: string) => (await sql`insert into agents (company_id,name,adapter_type,adapter_config,runtime_config)
    values (${companyId},${name},'process',${sql.json({ command: process.execPath, args: ["--input-type=module", "-e", script ?? "console.log('idle')"],
      ...(mode !== "wake_text" && script ? { env: { VIEWER_SEAL_DIR: sealDir } } : {}) })},
    ${sql.json({ heartbeat: { enabled: false, wakeOnDemand: true } })}) returning id`)[0].id as string;
  const writer = await addAgent("Writer W", writerScript);
  const reviewer = await addAgent("Reviewer R");
  const viewerAgent = await addAgent("Viewer V_a");
  const [tr] = await sql`insert into issues (company_id,title,identifier,status,assignee_agent_id,visibility,created_by_user_id)
    values (${companyId},'Reviewer task (private)',${"VPR-" + tok(3)},'in_progress',${reviewer},'private','local-board') returning id`;
  const [tw] = await sql`insert into issues (company_id,title,identifier,status,assignee_agent_id,created_by_user_id)
    values (${companyId},'Writer task',${"VPW-" + tok(3)},'in_progress',${writer},'local-board') returning id`;

  const keyed = await s.api(`/agents/${viewerAgent}/keys`, { name: "viewer-a" });
  const vhUser = "viewer-h-" + tok(4);
  const vhToken = "pcp_board_" + tok(24);
  await sql`insert into "user" (id,name,email,email_verified,created_at,updated_at) values (${vhUser},'Viewer V_h',${vhUser + "@example.test"},true,now(),now())`;
  await sql`insert into company_memberships (company_id,principal_type,principal_id,status,membership_role) values (${companyId},'user',${vhUser},'active','operator')`;
  await sql`insert into board_api_keys (user_id,company_id,name,key_hash) values (${vhUser},${companyId},'viewer-h',${createHash("sha256").update(vhToken).digest("hex")})`;
  const viewers: Viewer[] = [
    { name: "V_a", token: keyed.token, kind: "agent_key" },
    { name: "V_h", token: vhToken, kind: "board_key" },
    { name: "board_admin_control", token: null, kind: "local_board" },
  ];

  const refusals: Record<string, { status: number; canaries: string[] }> = {};
  for (const v of viewers.slice(0, 2)) {
    const r = await http(`/issues/${tr.id}`, { token: v.token });
    refusals[v.name] = { status: r.status, canaries: canariesIn(C, r.text) };
    expect((await http(`/issues/${tw.id}`, { token: v.token })).status, `${v.name} reads T_w`).toBe(200);
  }

  // Live surface, open before the wake.
  const streams = await Promise.all(viewers.map(async (v) => {
    const frames: { status?: string; text?: string }[] = [];
    if (v.kind === "board_key") return { v, frames: [{ status: "not-a-websocket-credential" }], stop: () => {} };
    const ws = new WebSocket(`ws://127.0.0.1:${port}/api/companies/${companyId}/events/ws` + (v.token ? `?token=${encodeURIComponent(v.token)}` : ""));
    ws.addEventListener("message", (event) => frames.push({ text: String(event.data) }));
    await new Promise<void>((resolve) => {
      ws.addEventListener("open", () => { frames.unshift({ status: "open" }); resolve(); }, { once: true });
      ws.addEventListener("error", () => { frames.unshift({ status: "error" }); resolve(); }, { once: true });
    });
    return { v, frames, stop: () => { try { ws.close(); } catch { /* closed */ } } };
  }));
  // Every open live stream is subscribed before the wake: each one has seen the creation of an
  // unassigned probe task (which wakes no agent).
  const probe = await s.api(`/companies/${companyId}/issues`, { title: "Viewer privacy probe" });
  await until("live streams subscribed", async () =>
    streams.every((stream) => stream.frames[0]?.status !== "open" || stream.frames.some((f) => f.text?.includes(probe.id))), 30_000, 100);

  const wake = await s.api(`/agents/${writer}/wakeup`, mode === "wake_text" ? {
    source: "on_demand", triggerDetail: "system",
    reason: `github_review_return: ${BODY} [${C.key}] ${C.path}`,
    payload: { issueId: tw.id, reviewReturn: { findings: [FINDING] } },
    idempotencyKey: "viewer-privacy-" + tok(6),
  } : {
    source: "on_demand", triggerDetail: "system", reason: "github_review_return",
    payload: { issueId: tw.id, reviewReturn: { returnId: randomUUID(), included: 1, total: 1,
      assessmentDigest: createHash("sha256").update(JSON.stringify(FINDING)).digest("hex") } },
    idempotencyKey: "viewer-privacy-" + tok(6),
  });
  const runId: string = wake.id;
  let registryPresent: boolean | null = null;
  expect(runId, "the wake queued a run").toBeTruthy();
  if (mode !== "wake_text") {
    // The server's own module instance: the same file the redactor sites import. On a build
    // without the registry the block is handed over unregistered, and the crawl shows the leak.
    const registry = path.join(s.serverDir, "src/services/run-protected-text.ts");
    registryPresent = existsSync(registry);
    if (registryPresent) (await import(pathToFileURL(registry).href)).registerRunProtectedText(runId, [BLOCK, BODY]);
    writeFileSync(`${sealDir}/sealed-${runId}.txt`, BLOCK);
    if (mode === "sealed_short") writeFileSync(`${sealDir}/short-${runId}.json`, JSON.stringify({ key: C.key, path: C.path }));
    writeFileSync(`${sealDir}/seal-issued`, runId);
  }
  await until("W's run finished", async () => {
    const [r] = await sql`select status from heartbeat_runs where id=${runId}`;
    return ["succeeded", "failed", "cancelled", "timed_out"].includes(r?.status) ? r.status : null;
  }, 120_000, 250);
  // Each open live stream has delivered the run's terminal status, so its frames for the run are in.
  const terminalFrame = (frames: { text?: string }[]) => frames.some((f) => {
    try {
      const event = JSON.parse(f.text ?? "null");
      return event?.type === "heartbeat.run.status" && event.payload?.runId === runId
        && ["succeeded", "failed", "cancelled", "timed_out"].includes(event.payload?.status);
    } catch { return false; }
  });
  await until("live streams delivered the run's terminal status", async () =>
    streams.every((stream) => stream.frames[0]?.status !== "open" || terminalFrame(stream.frames)), 30_000, 100);
  for (const stream of streams) stream.stop();

  const t = tw.id;
  const surfaces: (string | [string, string, unknown])[] = [
    ...["", "/comments", "/recent-comments", "/queued-comments", "/activity", "/runs", "/context-usage", "/heartbeat-context",
      "/diagnostics/wakes", "/diagnostics/blockers", "/diagnostics/subtree", "/runner-goal", "/work-products", "/interactions",
      "/live-runs", "/active-run", "/execution", "/documents", "/attachments", "/watchdog", "/recovery-actions", "/browsers", "/cases",
      "/chat-binding", "/cost-summary", "/file-resources/list", "/dependencies", "/external-objects", "/external-object-summary",
      "/approvals", "/accepted-plan-decompositions", "/privacy-constraints", "/access-grants", "/chat-handoffs", "/pending-questions",
      "/decision-receipts", "/feedback-votes", "/feedback-traces", "/chat-bootstrap", "/tree-control/state", "/tree-holds",
      "/tool-call-progress", "/mcp-app-views", "/automation-conversation", "/workspace"].map((x) => `/issues/${t}${x}`),
    ...["", "/events", "/log", "/workspace-operations", "/issues", "/provider-trace"].map((x) => `/heartbeat-runs/${runId}${x}`),
    `/companies/${companyId}/heartbeat-runs`, `/companies/${companyId}/heartbeat-runs?issueId=${t}`,
    `/companies/${companyId}/live-runs`, `/companies/${companyId}/activity`, `/companies/${companyId}/email/tasks/${t}`,
    `/companies/${companyId}/tools/runs/${runId}/decisions`, `/companies/${companyId}/execution-workspaces`,
    `/companies/${companyId}/workspace-overview`, `/companies/${companyId}/export/fidelity`,
    `/companies/${companyId}/decision-training/export.jsonl`,
    `/agents/${writer}`, `/agents/${writer}/runtime-state`,
    ["POST", `/companies/${companyId}/export`, { issues: [t] }],
    ["POST", `/companies/${companyId}/exports/preview`, { issues: [t] }],
  ];
  const leaks: Leak[] = [];
  const detector: Leak[] = [];
  const echoedShort: { viewer: string; surface: string; canaries: string[]; values: Record<string, string>; context: string[] }[] = [];
  // The text a viewer reads around each occurrence (JSON escapes kept as served).
  const around = (text: string, value: string) => {
    const out: string[] = [];
    for (let at = text.indexOf(value); at !== -1 && out.length < 3; at = text.indexOf(value, at + value.length))
      out.push(text.slice(Math.max(0, at - 60), at + value.length + 30));
    return out;
  };
  const crawl: unknown[] = [];
  const sawRun: Record<string, boolean> = {};
  const liveSawRun: Record<string, boolean> = {};
  const record = (v: Viewer, surface: string, status: unknown, text: string) => {
    const c = classify(C, surface, text);
    crawl.push({ viewer: v.name, surface, status, bytes: text.length, ...c });
    if (c.failing.length) (v.token ? leaks : detector).push({ viewer: v.name, surface, status, canaries: c.failing, inRows: c.inRows, inOutput: c.inOutput });
    if (c.echoedShort.length && v.token) echoedShort.push({ viewer: v.name, surface, canaries: c.echoedShort,
      values: Object.fromEntries(c.echoedShort.map((n) => [n, C[n as keyof Canaries]])),
      context: c.echoedShort.flatMap((n) => around(text, C[n as keyof Canaries])) });
  };
  for (const v of viewers) {
    for (const surface of surfaces) {
      const [method, pathname, body] = Array.isArray(surface) ? surface : ["GET", surface, undefined];
      const r = await http(pathname, { token: v.token, method, body });
      if (r.text.includes(runId)) sawRun[v.name] = true;
      record(v, method === "GET" ? pathname : `${method} ${pathname}`, r.status, r.text);
    }
    const stream = streams.find((x) => x.v.name === v.name)!;
    const byType = new Map<string, unknown[]>();
    for (const f of stream.frames) {
      if (!f.text) continue;
      let parsed: any = f.text; try { parsed = JSON.parse(f.text); } catch { /* raw */ }
      const type = parsed?.type ?? "untyped";
      byType.set(type, [...(byType.get(type) ?? []), parsed]);
      if (f.text.includes(runId)) { sawRun[v.name] = true; liveSawRun[v.name] = true; }
    }
    for (const [type, frames] of byType) record(v, `events/ws:${type}`, stream.frames[0]?.status, JSON.stringify(frames));
  }

  const columns = await sql`select table_name, column_name from information_schema.columns
    where table_schema='public' and data_type in ('text','character varying','jsonb','json','ARRAY')`;
  const holders: { table: string; column: string; canaries: string[] }[] = [];
  // W's own stored output: a short key or path here is reported, like the same echo on a route.
  const reportedHolders: { table: string; column: string; canaries: string[] }[] = [];
  const names = Object.keys(C) as (keyof Canaries)[];
  for (const { table_name: table, column_name: column } of columns) {
    const [row] = await sql.unsafe(`select ${names.map((n, i) => `count(*) filter (where "${column}"::text like $${i + 1}) as "${n}"`).join(",")} from "${table}"`,
      names.map((n) => `%${C[n]}%`));
    const found = names.filter((n) => Number(row[n]) > 0);
    if (!found.length) continue;
    const output = OUTPUT_COLUMNS.has(`${table}.${column}`);
    const failing = found.filter((n) => !output || !SHORT.has(n));
    if (failing.length) holders.push({ table, column, canaries: failing });
    else reportedHolders.push({ table, column, canaries: found });
  }

  const writerLog = await http(`/heartbeat-runs/${runId}/log`);
  const report = { mode, runId, registryPresent, refusals, sawRun, liveSawRun, leaks, detector, echoedShort, holders, reportedHolders,
    writerEchoed: writerLog.text.includes("the finding I was given"), masked: writerLog.text.includes(REDACTED) };
  writeFileSync(path.join(s.home, `viewer-privacy-${mode}-${runId}.json`), JSON.stringify({ ...report, crawl }, null, 1));
  return report;
}

// Each case seeds its own company, so the cases are independent: a failing case does not skip the others.

test("negative viewer: a return's text reaches no writer-task-only viewer, on any surface", async () => {
  const r = await crawlCase("sealed");
  // Not vacuous: both viewers read W's run, the control saw it live, and W echoed the block.
  expect(r.sawRun, "every viewer saw W's run").toEqual({ V_a: true, V_h: true, board_admin_control: true });
  expect(r.liveSawRun.board_admin_control, "the control saw a live frame naming W's run").toBe(true);
  expect(r.writerEchoed, "W echoed the block it was handed").toBe(true);
  // The negative case.
  for (const [viewer, refusal] of Object.entries(r.refusals)) {
    expect([403, 404], `${viewer} is refused T_r`).toContain(refusal.status);
    expect(refusal.canaries, `${viewer}'s refusal carries no text`).toEqual([]);
  }
  expect(r.leaks, "no canary on any surface a writer-task-only viewer reads").toEqual([]);
  expect(r.holders, "no column holds a canary").toEqual([]);
  expect(r.masked, "W's stored log shows the masked block").toBe(true);
  test.info().annotations.push({ type: "echoed-short", description: JSON.stringify(r.echoedShort) });
});

test("short echo: a key or path that W echoes alone is reported, not failed", async () => {
  const r = await crawlCase("sealed_short");
  expect(r.sawRun, "every viewer saw W's run").toEqual({ V_a: true, V_h: true, board_admin_control: true });
  expect(r.writerEchoed && r.masked, "W echoed the block and it was masked").toBe(true);
  for (const [viewer, refusal] of Object.entries(r.refusals)) expect([403, 404], `${viewer} is refused T_r`).toContain(refusal.status);
  // Nothing fails: no body form anywhere, and no canary in writer-side rows or columns.
  expect(r.leaks, "no failing canary on any surface").toEqual([]);
  expect(r.holders, "no failing canary in any column").toEqual([]);
  // The short echo is visible, and reported for each viewer that reads W's output.
  for (const viewer of ["V_a", "V_h"]) {
    const seen = new Set(r.echoedShort.filter((e) => e.viewer === viewer).flatMap((e) => e.canaries));
    expect([...seen].sort(), `${viewer} reads the short key and path W echoed`).toEqual(["key", "path"]);
  }
  expect(r.reportedHolders.map((h) => `${h.table}.${h.column}`), "W's stored output holds the short echo")
    .toEqual(expect.arrayContaining(["heartbeat_runs.stdout_excerpt"]));
  test.info().annotations.push({ type: "echoed-short", description: JSON.stringify(r.echoedShort.map(({ viewer, surface, values }) => ({ viewer, surface, values }))) });
});

test("detector control: text placed in a generic wake is found by the same crawl", async () => {
  const r = await crawlCase("wake_text");
  const surfaces = (viewer: string) => r.leaks.filter((l) => l.viewer === viewer).map((l) => l.surface.replace(/[0-9a-f-]{36}/g, ":id"));
  for (const viewer of ["V_a", "V_h"]) {
    expect(surfaces(viewer), `the crawl finds the wake text for ${viewer}`).toEqual(expect.arrayContaining([
      "/heartbeat-runs/:id", "/heartbeat-runs/:id/log", "/companies/:id/heartbeat-runs",
    ]));
  }
  expect(r.holders.map((h) => `${h.table}.${h.column}`)).toEqual(expect.arrayContaining(["heartbeat_runs.context_snapshot"]));
});

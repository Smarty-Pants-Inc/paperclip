import { nativeSessionScopeDigest, runnerStateScopeDigest } from "../../src/services/native-runtime/native-session-scope.js";
import { sql, type SQL } from "drizzle-orm";
import { boundRunIssueIdSql } from "../../src/services/run-task-binding.js";
import { Reader, list, timestamp } from "./database.js";
import { type Group, opaque, roots, sha256, uuid } from "./report.js";

export class Links {
  private readonly sets = new Map<string, Set<string>>();
  constructor(readonly group: Group) {}
  add(key: string, value?: string | null) {
    if (!value) return;
    if (!this.sets.has(key)) this.sets.set(key, new Set());
    this.sets.get(key)!.add(value);
  }
  get(key: string) { return [...(this.sets.get(key) ?? [])]; }
}

const orderTime = timestamp(sql`coalesce(started_at, created_at)`);
const runFields = {
  task: boundRunIssueIdSql(), start: orderTime, agent: sql`agent_id`,
  native: sql`native_session_id`, before: sql`session_id_before`, after: sql`session_id_after`,
  // The writer records the oldest source *time* under the recipient's own id.
  // A copied retry context can also contain another run's (stale) stamp.
  received: sql`context_snapshot->'paperclipConversationSource'->>(id::text)`,
};

function sessions(refs: Record<string, string | null>) {
  const keys: string[] = [];
  if (refs.native) keys.push(refs.native);
  for (const token of [refs.before, refs.after]) {
    if (token && token !== refs.native) keys.push(opaque(JSON.stringify([refs.agent, token])));
  }
  return keys;
}

export async function discover(reader: Reader) {
  const { report } = reader;
  const { kind, id: target } = report.target;
  const own = new Links("Its own"), given = new Links("Was given its words");
  own.add(kind, target);
  const tasks = new Set<string>(), authors = new Set<string>();
  let since = "", found = false;
  const rootFields: Record<string, SQL> = {};
  if (kind === "run") Object.assign(rootFields, runFields);
  if (kind === "comment" || kind === "attachment") {
    rootFields.task = sql`issue_id`;
    rootFields.author = kind === "comment" ? sql`created_by_run_id` : sql`originating_run_id`;
  }
  for await (const row of reader.rows(roots[kind], sql`id = ${target}`, rootFields)) {
    found = true;
    since = row.refs.start ?? row.time!;
    if (row.refs.task) tasks.add(row.refs.task);
    if (row.refs.author) authors.add(row.refs.author);
    if (kind === "issue") tasks.add(target);
    if (kind === "run") {
      const old = [row.refs.before, row.refs.after].filter((v): v is string => !!v);
      if (old.length) {
        const peers = sql`agent_id = ${row.refs.agent} and (session_id_before in (${list(old)}) or session_id_after in (${list(old)}))`;
        const keys = new Set(sessions(row.refs));
        for await (const peer of reader.rows("heartbeat_runs", peers, runFields)) {
          for (const key of sessions(peer.refs)) if (keys.has(key)) {
            if (!report.sessions.has(key)) report.sessions.set(key, new Set());
            report.sessions.get(key)!.add(peer.keys[0]!);
          }
        }
      }
    }
  }
  report.step = "target";
  if (!found) throw new Error("not found in company");
  if (kind === "document") {
    for await (const row of reader.rows("issue_documents", sql`document_id = ${target}`, { task: sql`issue_id` })) {
      tasks.add(row.refs.task!);
    }
    for await (const row of reader.rows("document_revisions", sql`document_id = ${target}`, { author: sql`created_by_run_id` })) {
      if (row.refs.author) authors.add(row.refs.author);
    }
  }
  const predicates: SQL[] = [];
  if (tasks.size) predicates.push(sql`${boundRunIssueIdSql()} in (${list([...tasks])})`);
  if (kind === "run") predicates.push(sql`id = ${target}`);
  if (authors.size) predicates.push(sql`id in (${list([...authors])})`);
  if (!predicates.length) return [own, given];
  const runs = new Map<string, { keys: string[]; start: string; received: boolean }>();
  const receivedSessions = new Set<string>();
  for await (const row of reader.rows("heartbeat_runs", sql.join(predicates, sql` or `), runFields)) {
    const keys = sessions(row.refs);
    const received = !!row.refs.received;
    if (received) for (const key of keys) receivedSessions.add(key);
    runs.set(row.keys[0]!, { keys, start: row.refs.start!, received });
  }
  // Do not expand through the parent task for a single comment, file or run.
  // It is a source of candidate recipients, not an ownership edge.
  for (const [runId, run] of runs) {
    const received = run.received || run.keys.some(k => receivedSessions.has(k));
    const isRoot = kind === "run" && runId === target;
    const later = run.start >= since && !isRoot;
    if (!isRoot && kind !== "issue" && !later && !received && !authors.has(runId)) continue;
    const links = isRoot || (kind === "issue" && !received) ? own : given;
    links.add("run", runId);
    report.turns.set(runId, links.group);
    for (const key of run.keys) {
      if (!report.sessions.has(key)) report.sessions.set(key, new Set());
      report.sessions.get(key)!.add(runId);
      if (uuid.test(key)) links.add("session", key);
    }
  }
  // Name even earlier co-tenants, without asserting that those turns read a later one.
  for (const [runId, run] of runs) for (const key of run.keys) report.sessions.get(key)?.add(runId);
  const native = [...report.sessions.keys()].filter(k => uuid.test(k));
  if (native.length) {
    for await (const row of reader.rows("heartbeat_runs", sql`native_session_id in (${list(native)})`, { session: sql`native_session_id` })) {
      report.sessions.get(row.refs.session!)!.add(row.keys[0]!);
    }
  }
  return [own, given];
}

export async function collectRuns(reader: Reader, links: Links) {
  const runs = links.get("run");
  if (!runs.length) return;
  const company = reader.report.target.company;
  for (const session of links.get("session")) {
    links.add("legacyScope", sha256(JSON.stringify([company, session])));
    for (const peer of reader.report.sessions.get(session) ?? []) {
      if (!reader.report.turns.has(peer)) links.add("sessionRun", peer);
    }
  }
  let seen = 0;
  for await (const row of reader.rows("heartbeat_runs", sql`id in (${list(runs)})`, {
    agent: sql`agent_id`, log: sql`log_ref`, wake: sql`wakeup_request_id`,
    execution: sql`runner_profile_json->'nativeExecutionInput'`,
    contract: sql`completion_contract_id`, session: sql`native_session_id`,
    stamp: sql`runner_profile_json #>> '{nativeHarnessBackup,sessionScopeSha256}'`,
  })) {
    // The finding covers the whole row, including both excerpts, runner profile,
    // result and context. Only the binding is used to locate durable sessions.
    seen++;
    reader.record(links.group, "heartbeat_runs", row);
    const run = row.keys[0]!, r = row.refs;
    links.add("wake", r.wake);
    links.add("scope", r.stamp);
    links.add("contract", r.contract);
    links.add("log", r.log);
    links.add("log", `${company}/${r.agent}/${run}`);
    if (r.execution) {
      const { parseNativeExecutionInput } = await import("../../src/vendor/paperclip-runner/index.js");
      const { antigravityUsesRunScopedState } = await import("../../src/services/native-runtime/antigravity-release.js");
      const input = parseNativeExecutionInput(JSON.parse(r.execution));
      if (input.binding.companyId !== company || input.binding.runId !== run || input.binding.agentId !== r.agent ||
        (r.session && input.session.normalizedSessionId && input.session.normalizedSessionId !== r.session)) {
        throw new Error("inconsistent session binding");
      }
      links.add("scope", nativeSessionScopeDigest(input));
      links.add("scope", runnerStateScopeDigest(input, antigravityUsesRunScopedState(input)));
      if (input.binding.executionWorkspaceId !== run) links.add("workspace", input.binding.executionWorkspaceId);
    }
  }
  if (seen !== runs.length) throw new Error("run disappeared");
}

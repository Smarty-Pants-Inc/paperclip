import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { runInNewContext } from "node:vm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { applyPendingMigrations, createDb, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";

// Fork. PostgreSQL may keep one plan for all values of a prepared statement. Such a plan cannot use an index that
// holds only the rows of some statuses when the status arrives as a value. The real server runs here as its own
// process, with prepared statements on, and claims a task's run for two agents. auto_explain sends a report of each
// statement back to the server as a notice, which the server prints: that is the database's account of what the server
// really sent. Those two texts, with the server's values, are then prepared again on rows shaped like a working queue.

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
// Another PostgreSQL than the embedded one may be named. The test writes to it, so it must be a test database.
const externalDatabaseUrl = process.env.PAPERCLIP_KEPT_PLAN_TEST_DATABASE_URL?.trim() || undefined;
if (externalDatabaseUrl && !new URL(externalDatabaseUrl).pathname.endsWith("_test")) {
  throw new Error("PAPERCLIP_KEPT_PLAN_TEST_DATABASE_URL must name a database ending in _test");
}
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();

const INDEX = "heartbeat_runs_agent_active_status_idx";
const RUNNING_COUNT = /^select count\(\*\) from "heartbeat_runs" where \("heartbeat_runs"\."agent_id" = (\$1) and "heartbeat_runs"\."status" = (\$2|'running')\)$/;
const QUEUED_ORDER = /^select "id", "company_id", "agent_id", "status", .*jsonb_build_object\(.*"heartbeat_runs"\."agent_id" = (\$\d+) and "heartbeat_runs"\."status" = (\$\d+|'queued')\) order by "heartbeat_runs"\."created_at" asc$/s;

type PlanNode = { "Index Name"?: string; "Index Cond"?: string; Plans?: PlanNode[] };
type Report = { "Query Text": string; "Query Parameters"?: string };

const nodes = (node: PlanNode): PlanNode[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
const indexNodes = (plan: PlanNode) => nodes(plan).filter(node => node["Index Name"] === INDEX);

/** The auto_explain reports among the notices that the server printed. */
function reports(output: string): Report[] {
  return [...output.matchAll(/message: (`(?:[^`\\]+|\\[\s\S])*`|'(?:[^'\\]+|\\[\s\S])*'|"(?:[^"\\]+|\\[\s\S])*")/g)].flatMap(([, printed]) => {
    const message = runInNewContext(`(${printed})`) as string;
    const start = message.indexOf("plan:\n");
    return start < 0 ? [] : [JSON.parse(message.slice(start + "plan:\n".length)) as Report];
  });
}

/** `$1 = 'a', $2 = NULL` as auto_explain writes a statement's values. */
const values = (text: string) => [...text.matchAll(/\$\d+ = (?:'((?:[^']|'')*)'|NULL)/g)]
  .map(match => match[1]?.replaceAll("''", "'") ?? null);

const literal = (value: string | null) => value === null ? "NULL" : `'${value.replaceAll("'", "''")}'`;

// The stopped server leaves read-only bundle directories. Unlinking their children needs write access
// on the directories, not on the files. Dirent.isDirectory() excludes symlinks.
async function makeDirectoriesWritable(dir: string): Promise<void> {
  await chmod(dir, 0o700);
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(join(dir, entry.name));
  }
}

describe.skipIf(!support.supported)("kept plans for the running count and the queued order, on a real server process", () => {
  let database: { connectionString: string; cleanup: () => Promise<void> };
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  let output = "";
  let origin = "";
  const agents = { busy: "", quiet: "" };
  let companyId = "";
  let sent: { count: Report; order: Report };

  const query = async <T = Record<string, any>>(text: string) => [...await db.$client.unsafe(text)] as T[];

  async function until<T>(what: string, check: () => Promise<T | false | undefined> | T | false | undefined): Promise<T> {
    const deadline = Date.now() + 180_000;
    for (;;) {
      const value = await check();
      if (value) return value;
      if (child?.exitCode !== null) throw new Error(`the server exited while waiting for ${what}:\n${output.slice(-3_000)}`);
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}:\n${output.slice(-3_000)}`);
      await new Promise(resolve => setTimeout(resolve, 200));
    }
  }

  const post = async (url: string, body: unknown) => {
    const res = await fetch(`${origin}${url}`, { method: "POST", headers: { "content-type": "application/json", origin }, body: JSON.stringify(body) });
    const text = await res.text();
    if (!res.ok) throw new Error(`POST ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return JSON.parse(text) as { id: string };
  };

  const stopServer = async () => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise<void>(resolve => child!.once("exit", () => resolve()));
    child.kill("SIGTERM");
    const kill = setTimeout(() => child!.kill("SIGKILL"), 30_000);
    await exited;
    clearTimeout(kill);
  };

  beforeAll(async () => {
    if (externalDatabaseUrl) {
      await applyPendingMigrations(externalDatabaseUrl);
      database = { connectionString: externalDatabaseUrl, cleanup: async () => {} };
    } else {
      database = await startEmbeddedPostgresTestDatabase("kept-plan-fixed-status-");
    }
    // One connection, opened before the settings below, so that the test's own statements send no reports.
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0 });
    // The index as HQ has it. Migration 0542 of the fix line makes it under this name.
    await query(`create index if not exists ${INDEX} on heartbeat_runs (agent_id, status, created_at desc nulls last, started_at desc nulls last) where status in ('queued', 'running')`);
    const [{ name, version }] = await query<{ name: string; version: string }>(
      "select current_database() as name, current_setting('server_version') as version",
    );
    console.info(`PostgreSQL ${version} (${externalDatabaseUrl ? "external" : "embedded"})`);
    const reporting = [["session_preload_libraries", "auto_explain"], ["client_min_messages", "notice"], ["auto_explain.log_min_duration", "0"],
      ["auto_explain.log_level", "notice"], ["auto_explain.log_format", "json"]] as const;
    for (const [setting, value] of reporting) await query(`alter database "${name}" set ${setting} = '${value}'`);

    home = await mkdtemp(join(tmpdir(), "kept-plan-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    // Node prints each notice as an object. Keep its text in one piece, however long it is.
    const wholeNotices = "data:text/javascript,import u from 'node:util';u.inspect.defaultOptions.breakLength=Infinity;u.inspect.defaultOptions.maxStringLength=Infinity;";
    child = spawn(process.execPath, ["--import", wholeNotices, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "kept-plan",
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "warn", PAPERCLIP_TELEMETRY_DISABLED: "1",
      },
    });
    child.stdout!.setEncoding("utf8").on("data", (chunk: string) => { output += chunk; });
    child.stderr!.setEncoding("utf8").on("data", (chunk: string) => { output += chunk; });
    await until("the health route", async () => (await fetch(`${origin}/api/health`).catch(() => null))?.ok);

    companyId = (await post("/api/companies", { name: "Made-up company" })).id;
    for (const key of ["busy", "quiet"] as const) {
      agents[key] = (await post(`/api/companies/${companyId}/agents`, { name: `${key} agent`, role: "engineer",
        adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] } })).id;
    }
    for (const key of ["busy", "quiet"] as const) {
      await post(`/api/companies/${companyId}/issues`, { title: `A task for the ${key} agent`, status: "todo", assigneeAgentId: agents[key] });
      await until(`the ${key} agent's run`, async () => (await query(
        `select 1 from heartbeat_runs where agent_id = '${agents[key]}' and started_at is not null`)).length > 0);
    }
    sent = await until("the reports of both statements", () => {
      const all = reports(output);
      const count = all.find(report => RUNNING_COUNT.test(report["Query Text"]));
      const order = all.find(report => QUEUED_ORDER.test(report["Query Text"]));
      return count && order && { count, order };
    });
    await stopServer();
    for (const [setting] of reporting) await query(`alter database "${name}" reset ${setting}`);

    // With the server stopped: a long history for the busy agent, runs that wait and run for both, and for others.
    await query(`insert into heartbeat_runs (company_id, agent_id, status, created_at, started_at, finished_at)
      select '${companyId}', '${agents.busy}', 'succeeded', now() - g * interval '1 minute', now() - g * interval '1 minute', now() - g * interval '1 minute'
      from generate_series(1, 20000) g`);
    await query(`insert into agents (company_id, name, adapter_type)
      select '${companyId}', 'other agent ' || g, 'process' from generate_series(1, 20) g`);
    await query(`insert into heartbeat_runs (company_id, agent_id, status, created_at, context_snapshot)
      select '${companyId}', who.id, case when g % 40 = 0 then 'running' else 'queued' end, now() - g * interval '1 second',
        jsonb_build_object('issueId', gen_random_uuid()::text, 'wakeReason', 'issue_assigned')
      from (select id, case when id = '${agents.busy}' then 400 when id = '${agents.quiet}' then 40 else 100 end as runs
        from agents where company_id = '${companyId}') who, generate_series(1, who.runs) g`);
    await query("analyze heartbeat_runs");
  }, 420_000);

  afterAll(async () => {
    await stopServer();
    await db?.$client.end();
    await database?.cleanup();
    if (home) {
      await makeDirectoriesWritable(home);
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  for (const [name, key, status] of [["running count", "count", "running"], ["queued order", "order", "queued"]] as const) {
    it(`${name}: the kept plan uses the index, busy agent first and quiet agent first, and the rows are the same`, async () => {
      const text = sent[key]["Query Text"];
      const given = values(sent[key]["Query Parameters"] ?? "");
      // Use the slots from the actual predicates, not the first occurrence of an agent's ID in the values.
      const [, agentSlot, statusTerm] = text.match(key === "count" ? RUNNING_COUNT : QUEUED_ORDER)!;
      const agentAt = Number(agentSlot.slice(1)) - 1;
      expect([agents.busy, agents.quiet]).toContain(given[agentAt]);
      if (statusTerm.startsWith("$")) expect(given[Number(statusTerm.slice(1)) - 1]).toBe(status);
      console.info(`auto_explain: ${name}: agent_id = ${agentSlot}, status = ${statusTerm}`);
      // The same statement with its status sent as a value, as it was before.
      const before = text.replace(`"status" = '${status}'`, `"status" = $${given.length + 1}`);
      const args = (agentId: string) => given.map((value, at) => literal(at === agentAt ? agentId : value));

      // "auto" is what a server runs with: PostgreSQL decides for itself whether to keep a plan.
      for (const mode of ["force_generic_plan", "auto"]) {
        for (const [first, order] of [["busy", [agents.busy, agents.quiet]], ["quiet", [agents.quiet, agents.busy]]] as const) {
          // A new session each time, as PostgreSQL keeps what it learned for the session's lifetime.
          const session = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0 });
          try {
            const run = async (statement: string) => [...await session.$client.unsafe(statement)] as Record<string, any>[];
            await run("set jit = off");
            await run(`set plan_cache_mode = ${mode}`);
            await run(`prepare now_sent as ${text}`);
            if (before !== text) await run(`prepare sent_before as ${before}`);
            for (const agentId of order) {
              for (let i = 0; i < 6; i++) await run(`execute now_sent(${args(agentId).join(", ")})`);
            }
            for (const agentId of order) {
              const at = `${mode}, ${first} agent first, ${agentId === agents.busy ? "busy" : "quiet"} agent`;
              const [explained] = await run(`explain (format json) execute now_sent(${args(agentId).join(", ")})`);
              const used = indexNodes(explained!["QUERY PLAN"][0].Plan).map(node => node["Index Cond"]);
              expect(used, `${at}: ${INDEX}`).toEqual([expect.stringContaining("agent_id = ")]);
              if (mode === "force_generic_plan") expect(used[0], at).toContain(`agent_id = ${agentSlot}`);
              const rows = await run(`execute now_sent(${args(agentId).join(", ")})`);
              const expected = agentId === agents.busy ? (status === "running" ? 10 : 390) : (status === "running" ? 1 : 39);
              expect(key === "count" ? Number(rows[0]!.count) : rows.length, at).toBeGreaterThanOrEqual(expected);
              if (before !== text) {
                expect(rows, at).toEqual(await run(`execute sent_before(${[...args(agentId), literal(status)].join(", ")})`));
              }
            }
          } finally {
            await session.$client.end();
          }
        }
      }
    }, 120_000);
  }
});

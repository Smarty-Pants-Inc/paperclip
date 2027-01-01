import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { runInNewContext } from "node:vm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, applyPendingMigrations, companies, createDb, getEmbeddedPostgresTestSupport, issues,
  startEmbeddedPostgresTestDatabase } from "@paperclipai/db";

// Fork. The sweep for stranded tasks asks which of its tasks still have an unfinished session goal. The real server runs
// here as its own process, on saved tasks that wait, and sweeps them as it starts. auto_explain sends the server a
// report of each statement as a notice, which the server prints: that is the database's account of what the server
// really sent, and of the pages it cost.

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
// Another PostgreSQL than the embedded one may be named. The test writes to it, so it must be an empty test database.
const externalDatabaseUrl = process.env.PAPERCLIP_STRANDED_GOAL_TEST_DATABASE_URL?.trim() || undefined;
if (externalDatabaseUrl && !new URL(externalDatabaseUrl).pathname.endsWith("_test")) {
  throw new Error("PAPERCLIP_STRANDED_GOAL_TEST_DATABASE_URL must name a database ending in _test");
}
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();

const INDEX = "agent_task_sessions_company_task_updated_idx";
const GOAL_READ = /^select "company_id", "agent_id", "task_key" from "agent_task_sessions" where .*"agent_task_sessions"\."goal_status" <> 'complete'\)$/;
// The table holds some 600 pages or more, so a read of all of it is far above this.
const PAGE_LIMIT = 20;
// The server has two checks that start a waiting task, and it runs both as it starts. The check of assigned work leaves
// a task that never ran to this sweep until 90 seconds after its creation. A slow start uses that time up, and then
// either check may come first. These tasks are therefore dated ahead: for the whole test they are new.
const CREATED_AHEAD_MS = 60 * 60_000;
const SWEEP_START = "assigned_todo_liveness_dispatch";
// Many companies: PostgreSQL 18 could otherwise skip over a few in the index without being given the company.
const OTHER_COMPANIES = 300;

// What each waiting task has saved about a goal, and whether the sweep should start the task.
const CASES = {
  "a paused goal": false,
  "a blocked goal": false,
  "a finished goal": true,
  "an empty goal": true,
  "no session": true,
  "another agent's unfinished goal": true,
  "an unfinished goal saved under the other company": true,
} as const;
type Case = keyof typeof CASES;

type PlanNode = { "Index Name"?: string; "Index Cond"?: string; "Shared Hit Blocks"?: number; "Shared Read Blocks"?: number; Plans?: PlanNode[] };
type Report = { "Query Text": string; "Query Parameters"?: string; Plan: PlanNode };

const nodes = (node: PlanNode): PlanNode[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
const pages = (plan: PlanNode) => (plan["Shared Hit Blocks"] ?? 0) + (plan["Shared Read Blocks"] ?? 0);

/** The auto_explain report in a line that the server printed, if it has one. */
function report(line: string): Report | undefined {
  const printed = line.match(/message: (`(?:[^`\\]|\\.)*`|'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")/)?.[1];
  if (!printed) return;
  const message = runInNewContext(`(${printed})`) as string;
  const start = message.indexOf("plan:\n");
  return start < 0 ? undefined : JSON.parse(message.slice(start + "plan:\n".length)) as Report;
}

/** `$1 = 'a', $2 = NULL` as auto_explain writes a statement's values. */
const values = (text: string) => [...text.matchAll(/\$\d+ = (?:'((?:[^']|'')*)'|NULL)/g)]
  .map(match => match[1]?.replaceAll("''", "'") ?? null);
const literal = (value: string | null) => value === null ? "NULL" : `'${value.replaceAll("'", "''")}'`;

describe.skipIf(!support.supported)("the stranded sweep's read of unfinished goals, on a real server process", () => {
  let database: { connectionString: string; cleanup: () => Promise<void> };
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  const output: string[] = [];
  const goalReads: Report[] = [];
  const tasks: { id: string; companyId: string; company: string; saved: Case }[] = [];

  const query = async <T = Record<string, any>>(text: string) => [...await db.$client.unsafe(text)] as T[];

  async function until(what: string, check: () => Promise<boolean> | boolean) {
    const deadline = Date.now() + 180_000;
    while (!(await check())) {
      if (child?.exitCode !== null) throw new Error(`the server exited while waiting for ${what}:\n${output.join("\n")}`);
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}:\n${output.join("\n")}`);
      await new Promise(resolve => setTimeout(resolve, 200));
    }
  }

  const stopServer = async () => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise<void>(resolve => child!.once("exit", () => resolve()));
    child.kill("SIGTERM");
    const kill = setTimeout(() => child!.kill("SIGKILL"), 30_000);
    await exited;
    clearTimeout(kill);
  };

  async function seed() {
    const main: { name: string; id: string; worker: string; other: string }[] = [];
    for (const name of ["first", "second"]) {
      const id = randomUUID(), worker = randomUUID(), other = randomUUID();
      await db.insert(companies).values({ id, name: `Made-up ${name} company`, issuePrefix: `M${name.slice(0, 1).toUpperCase()}` });
      await db.insert(agents).values([worker, other].map((agentId, at) => ({ id: agentId, companyId: id, name: `${name} agent ${at}`,
        adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] } })));
      main.push({ name, id, worker, other });
    }
    const createdAt = new Date(Date.now() + CREATED_AHEAD_MS);
    for (const [at, company] of main.entries()) {
      const elsewhere = main[1 - at]!;
      for (const saved of Object.keys(CASES) as Case[]) {
        const id = randomUUID();
        tasks.push({ id, companyId: company.id, company: company.name, saved });
        await db.insert(issues).values({ id, companyId: company.id, title: `A task with ${saved}`, status: "todo",
          assigneeAgentId: company.worker, createdAt });
        if (saved === "no session") continue;
        const holder = saved === "an unfinished goal saved under the other company" ? { companyId: elsewhere.id, agentId: elsewhere.worker }
          : { companyId: company.id, agentId: saved === "another agent's unfinished goal" ? company.other : company.worker };
        await db.insert(agentTaskSessions).values({ ...holder, adapterType: "process", taskKey: id,
          goalStatus: saved === "a blocked goal" ? "blocked" : saved === "a finished goal" ? "complete"
            : saved === "an empty goal" ? null : "paused" });
      }
    }
    await query(`insert into companies (name, issue_prefix, status)
      select 'Filler company ' || g, 'F' || g, 'archived' from generate_series(1, ${OTHER_COMPANIES}) g`);
    await query(`insert into agents (company_id, name, adapter_type)
      select id, 'Filler agent', 'process' from companies where name like 'Filler company %'`);
    await query(`insert into agent_task_sessions (company_id, agent_id, adapter_type, task_key, session_params_json, goal_status)
      select a.company_id, a.id, 'process', gen_random_uuid()::text, jsonb_build_object('sessionId', gen_random_uuid()::text),
        case when g % 10 = 0 then 'complete' when g % 33 = 0 then 'paused' end
      from agents a, generate_series(1, ${30_000 / OTHER_COMPANIES}) g where a.name = 'Filler agent'`);
    await query("vacuum analyze agent_task_sessions");
  }

  /** What each wake of a task says started it, the oldest first. A wake that follows a run names nothing. */
  async function wakes() {
    const rows = await query<{ id: string; mutation: string | null }>(`select payload ->> 'issueId' as id, payload ->> 'mutation' as mutation
      from agent_wakeup_requests order by created_at, id`);
    return (taskId: string) => rows.filter(row => row.id === taskId).map(row => row.mutation ?? "names nothing");
  }

  const readFor = (taskId: string) => goalReads.find(read => values(read["Query Parameters"] ?? "").includes(taskId));

  beforeAll(async () => {
    if (externalDatabaseUrl) {
      await applyPendingMigrations(externalDatabaseUrl);
      database = { connectionString: externalDatabaseUrl, cleanup: async () => {} };
    } else {
      database = await startEmbeddedPostgresTestDatabase("stranded-sweep-goal-read-");
    }
    // One connection, opened before the settings below, so that the test's own statements send no reports.
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0 });
    await seed();
    const [{ name }] = await query<{ name: string }>("select current_database() as name");
    const reporting = [["session_preload_libraries", "auto_explain"], ["client_min_messages", "notice"], ["auto_explain.log_min_duration", "0"],
      ["auto_explain.log_level", "notice"], ["auto_explain.log_format", "json"], ["auto_explain.log_analyze", "on"],
      ["auto_explain.log_buffers", "on"]] as const;
    for (const [setting, value] of reporting) await query(`alter database "${name}" set ${setting} = '${value}'`);

    home = await mkdtemp(join(tmpdir(), "stranded-goal-read-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    const origin = `http://127.0.0.1:${port}`;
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
    // Node prints each notice as an object. Keep its text in one line, however long it is.
    const wholeNotices = "data:text/javascript,import u from 'node:util';u.inspect.defaultOptions.breakLength=Infinity;u.inspect.defaultOptions.maxStringLength=Infinity;";
    child = spawn(process.execPath, ["--import", wholeNotices, "--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "stranded-goal-read",
        DATABASE_URL: database.connectionString, DATABASE_PREPARED_STATEMENTS: "true", PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "warn", PAPERCLIP_TELEMETRY_DISABLED: "1",
      },
    });
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", line => {
        if (line.includes("message: ")) {
          if (!line.includes("goal_status")) return;
          const read = report(line);
          if (read && GOAL_READ.test(read["Query Text"])) goalReads.push(read);
          return;
        }
        output.push(line.slice(0, 300));
        if (output.length > 100) output.shift();
      });
    }
    // The server marks a check of a company done only when it has looked at every task it found there.
    await until("both checks of both companies", async () => (await query(`select 1 from issue_recovery_full_passes
      where queue in ('stranded-assignments', 'assigned-work-invariant')
        and company_id in (select id from companies where name like 'Made-up %')`)).length === 4);
    await until("the reports of every task's read", () => tasks.every(task => readFor(task.id)));
    await stopServer();
    for (const [setting] of reporting) await query(`alter database "${name}" reset ${setting}`);
  }, 420_000);

  // The server leaves read-only bundle directories. To unlink their contents we need
  // write access to the directories, not the files. Don't follow symlinks out of home.
  async function makeDirectoriesWritable(dir: string): Promise<void> {
    await chmod(dir, 0o700);
    for (const entry of await readdir(dir, { withFileTypes: true })) {
      if (entry.isDirectory()) await makeDirectoriesWritable(join(dir, entry.name));
    }
  }

  afterAll(async () => {
    await stopServer();
    await db?.$client.end();
    await database?.cleanup();
    if (home) {
      await makeDirectoriesWritable(home);
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  it("starts the waiting tasks of two companies that hold no unfinished goal of their own, and only those", async () => {
    // The first wake is what started a task. Later ones follow its run. A task that should wait has none at all.
    const wakesOf = await wakes();
    const seen = tasks.map(task => ({ name: `${task.company} company, ${task.saved}`, wakes: wakesOf(task.id), starts: CASES[task.saved] }));
    expect(Object.fromEntries(seen.map(task => [task.name, task.starts ? task.wakes.slice(0, 1) : task.wakes])), JSON.stringify(seen))
      .toEqual(Object.fromEntries(seen.map(task => [task.name, task.starts ? [SWEEP_START] : []])));
  });

  it("ran alongside the assigned-work check, which scheduled a recheck for each task still waiting", async () => {
    // For a task it leaves alone, it saves when to look again: once the task is no longer new. A started task may have lost
    // that note since, so only the tasks that still wait are asked about.
    const left = new Set((await query<{ id: string }>(`select d.issue_id as id from issue_recovery_deferrals d
      join issues i on i.id = d.issue_id where d.queue = 'assigned-work-invariant' and d.due_at > i.created_at`)).map(row => row.id));
    const waiting = tasks.filter(task => !CASES[task.saved]);
    expect(waiting.map(task => [`${task.company} company, ${task.saved}`, left.has(task.id)]))
      .toEqual(waiting.map(task => [`${task.company} company, ${task.saved}`, true]));
  });

  it("reads a few pages of the sessions for each task, not the whole table", () => {
    const cost = tasks.map(task => pages(readFor(task.id)!.Plan));
    expect(Math.max(...cost), `pages for each task: ${cost.join(", ")}`).toBeLessThanOrEqual(PAGE_LIMIT);
  });

  it("uses the company and task index with the plan kept", async () => {
    const read = readFor(tasks[0]!.id)!;
    const session = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0 });
    try {
      const run = async (statement: string) => [...await session.$client.unsafe(statement)] as Record<string, any>[];
      await run("set plan_cache_mode = force_generic_plan");
      await run(`prepare goal_read as ${read["Query Text"]}`);
      const args = values(read["Query Parameters"] ?? "").map(literal).join(", ");
      const [explained] = await run(`explain (analyze, buffers, format json) execute goal_read(${args})`);
      const plan = explained!["QUERY PLAN"][0].Plan as PlanNode;
      const condition = nodes(plan).find(node => node["Index Name"] === INDEX)?.["Index Cond"];
      expect(condition, JSON.stringify(plan)).toMatch(/company_id = (ANY \()?\$\d+/);
      expect(condition).toMatch(/task_key = (ANY \()?\$\d+/);
      expect(pages(plan), JSON.stringify(plan)).toBeLessThanOrEqual(PAGE_LIMIT);
    } finally {
      await session.$client.end();
    }
  });
});

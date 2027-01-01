import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { connect, createServer, type AddressInfo, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath, pathToFileURL } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: beside the marked ones, a server prepares at most 1,000 different statement texts, and PostgreSQL plans every
// other text again at each call. A text takes a slot at its first use, or with DATABASE_PREPARE_AFTER_USES only when it
// is used often, and never gives it up.
// The real server runs as its own process and is used only through its HTTP API. Its connections to PostgreSQL pass
// through a relay that forwards every byte unchanged and notes which statement the server runs by name (prepared) and
// which without one. How often PostgreSQL planned a statement is read from pg_stat_statements with the plain driver.

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const POOL = 2;
// PostgreSQL plans a prepared statement five times on each connection before it may keep one plan, its sixth.
const PLANS_WHEN_KEPT = 6 * POOL;

type Json = Record<string, any>;
type Execution = { text: string; named: boolean };
type PlainClient = { unsafe(text: string, values?: unknown[]): Promise<Json[]>; end(): Promise<void> };
const databaseRequire = createRequire(createRequire(import.meta.url).resolve("@paperclipai/db"));
const plainPostgres = (await import(pathToFileURL(databaseRequire.resolve("postgres")).href)).default as
  (url: string, options: Json) => PlainClient;

/** Reads the messages of one connection (Frontend/Backend Protocol): Parse gives a text its name, Bind runs a name. */
function statementReader(onExecution: (execution: Execution) => void) {
  const texts = new Map<string, string>();
  let rest = Buffer.alloc(0), started = false;
  return (chunk: Buffer) => {
    rest = Buffer.concat([rest, chunk]);
    for (;;) {
      const type = started ? 1 : 0; // The first message of a connection has no type byte.
      if (rest.length < type + 4 || rest.length < type + rest.readInt32BE(type)) return;
      const end = type + rest.readInt32BE(type), kind = started ? String.fromCharCode(rest[0]!) : "";
      let at = type + 4;
      const word = () => { const from = at; at = rest.indexOf(0, from) + 1; return rest.toString("utf8", from, at - 1); };
      if (kind === "P") texts.set(word(), word());
      if (kind === "B") {
        word();
        const name = word();
        onExecution({ text: texts.get(name) ?? "", named: name !== "" });
      }
      rest = rest.subarray(end);
      started = true;
    }
  };
}

type TestServer = {
  api(method: string, path: string, body?: unknown): Promise<Json>;
  sql(): PlainClient;
  /** The executions of matching statements since the server started, in the order in which it sent them. */
  executions(matches: (execution: Execution) => boolean): Execution[];
  plans(like: string): Promise<number>;
};

function suite(label: string, env: Record<string, string> | ((databaseHost: string) => Record<string, string>), tests: (server: TestServer) => void) {
  describe(label, () => {
    let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
    let sql: PlainClient;
    let relay: Server;
    let home: string;
    let origin: string;
    let child: ChildProcess | undefined;
    let exited = false;
    const sent: Execution[] = [];

    beforeAll(async () => {
      database = await startEmbeddedPostgresTestDatabase("prepared-slots-", { trackPlanning: true });
      sql = plainPostgres(database.connectionString, { max: 1, prepare: false, onnotice() {} });
      await sql.unsafe("create extension if not exists pg_stat_statements");
      const direct = new URL(database.connectionString);
      relay = createServer(client => {
        const upstream = connect(Number(direct.port), direct.hostname);
        client.on("data", statementReader(execution => sent.push(execution)));
        client.pipe(upstream).pipe(client);
        client.on("error", () => upstream.destroy());
        upstream.on("error", () => client.destroy());
      });
      await new Promise<void>(resolve => relay.listen(0, "127.0.0.1", resolve));
      const relayed = new URL(direct);
      relayed.port = String((relay.address() as AddressInfo).port);

      home = await mkdtemp(join(tmpdir(), "prepared-slots-"));
      await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
      const reservation = createServer();
      await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
      const port = (reservation.address() as AddressInfo).port;
      await new Promise<void>(resolve => reservation.close(() => resolve()));
      origin = `http://127.0.0.1:${port}`;
      const configPath = join(home, "config.json");
      await writeFile(configPath, JSON.stringify({
        $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
        database: { mode: "postgres", connectionString: relayed.href, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
        logging: { mode: "file", logDir: join(home, "logs") },
        server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
        storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
        secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
        telemetry: { enabled: false }, updates: { checkEnabled: false },
      }), { mode: 0o600 });
      child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
        cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
        env: {
          PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
          PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "prepared-slots",
          PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"), PAPERCLIP_PUBLIC_URL: origin,
          DATABASE_URL: relayed.href, DATABASE_PREPARED_STATEMENTS: "true",
          // Connections that stay, so that the number of plans is the number of connections times six at most.
          DATABASE_POOL_MAX: String(POOL), DATABASE_IDLE_TIMEOUT_SECONDS: "0", DATABASE_MAX_LIFETIME_SECONDS: "3600",
          PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
          PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
          PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
          PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", ...(typeof env === "function" ? env(relayed.host) : env),
        },
      });
      child.once("exit", () => { exited = true; });
      const output: string[] = [];
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`Server not ready by the deadline:\n${output.join("\n")}`)), 180_000);
        child!.once("exit", () => { clearTimeout(timer); reject(new Error(`Server exited before it was ready:\n${output.join("\n")}`)); });
        for (const stream of [child!.stdout!, child!.stderr!]) {
          createInterface({ input: stream }).on("line", text => {
            output.push(text.slice(0, 400));
            if (output.length > 40) output.shift();
            if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
          });
        }
      });
    }, 300_000);

    afterAll(async () => {
      if (child && !exited) {
        child.kill("SIGTERM");
        await new Promise<void>(resolve => child!.once("exit", () => resolve()));
      }
      await sql?.end();
      if (relay) await new Promise<void>(resolve => relay.close(() => resolve()));
      await database?.cleanup();
      if (home) { execFileSync("chmod", ["-R", "u+w", home]); await rm(home, { recursive: true, force: true }); }
    }, 120_000);

    tests({
      sql: () => sql,
      executions: matches => sent.filter(matches),
      async api(method, path, body) {
        // A request that gets no answer fails here and not at the end of the test.
        const response = await fetch(`${origin}/api${path}`, { method, signal: AbortSignal.timeout(30_000),
          headers: body === undefined ? {} : { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
        const text = await response.text();
        expect(response.ok, `${method} ${path} -> ${response.status} ${text.slice(0, 300)}`).toBe(true);
        return text ? JSON.parse(text) : null;
      },
      async plans(like) {
        const [row] = await sql.unsafe(`select coalesce(sum(plans), 0)::int as plans from pg_stat_statements
          where dbid = (select oid from pg_database where datname = current_database()) and query like $1`, [like]);
        return row!.plans;
      },
    });
  });
}

const named = (executions: Execution[]) => executions.map(execution => execution.named);
const repeat = async (times: number, action: () => Promise<unknown>) => { for (let i = 0; i < times; i++) await action(); };

// A statement that needs one of the 1,000 slots to be sent by name. Marked ones have slots of their own, and the driver
// itself names what it sends for a transaction (savepoint, commit).
const inSlot = ({ text, named }: Execution) => named && /^\s*(select|insert|update|delete|with)\b/i.test(text) && !text.includes("/* paperclip:prepare-");
// Statements on goals. Only the routes that the tests call send them. The insert is the first one of its transaction.
const oneGoal = ({ text }: Execution) => /^select "id", "company_id", "title".* from "goals" where "goals"\."id" = \$1$/.test(text);
const goalsOfCompany = ({ text }: Execution) => /^select "id", "company_id", "title".* from "goals" where "goals"\."company_id" = \$1$/.test(text);
const newGoal = ({ text }: Execution) => text.startsWith('insert into "goals" ');

suite("the slots for prepared statements with the 30th use set", { DATABASE_PREPARE_AFTER_USES: "30" }, server => {
  it("prepares a statement text from its 30th use on, not at its first", async () => {
    const company = await server.api("POST", "/companies", { name: "Slots" });
    const goal = await server.api("POST", `/companies/${company.id}/goals`, { title: "Goal" });
    await repeat(120, async () => expect((await server.api("GET", `/goals/${goal.id}`)).title).toBe("Goal"));
    const uses = named(server.executions(oneGoal));
    const plans = await server.plans('select "id", "company_id", "title"%from "goals" where "goals"."id" = $1');
    console.log(`first use by name: ${uses.indexOf(true) + 1} of ${uses.length}; plans: ${plans}`);
    expect(uses).toEqual([...Array(29).fill(false), ...Array(uses.length - 29).fill(true)]);
    expect(uses.length).toBeGreaterThanOrEqual(120);
    // One plan for each use without a slot, then those of a prepared statement, with room for the plan that a
    // connection makes again after an ANALYZE of the table.
    expect(plans).toBeGreaterThan(29);
    expect(plans).toBeLessThan(29 + 2 * PLANS_WHEN_KEPT);
  }, 120_000);
});

suite("the slots for prepared statements of a server without the setting", {}, server => {
  it("gives a slot at the first use, and once all are taken none to a late text, also not that of a statement that failed", async () => {
    const company = await server.api("POST", "/companies", { name: "Slots" });
    /** Adds a goal and says how its insert was sent: by name or not, once for each attempt. */
    const addGoal = async () => {
      const earlier = server.executions(newGoal).length;
      expect(await server.api("POST", `/companies/${company.id}/goals`, { title: "Goal" })).toMatchObject({ companyId: company.id, title: "Goal" });
      return named(server.executions(newGoal).slice(earlier));
    };
    const lateText = () => repeat(20, () => server.api("GET", `/companies/${company.id}/goals`));
    const holding = () => new Set(server.executions(inSlot).map(({ text }) => text));
    // While slots are free, a text gets one at its first use.
    await repeat(6, async () => expect(await addGoal()).toEqual([true]));

    // Each length of this list is a text of its own. With the server's own statements they take all 1,000 slots.
    for (let length = 1; length <= 700; length++) {
      await server.api("GET", `/companies/${company.id}/issues/count?attention=blocked&status=${Array(length).fill("todo")}`);
    }
    await lateText();
    expect(named(server.executions(goalsOfCompany))).toEqual(Array(20).fill(false));

    // As a migration does while an older server still runs: PostgreSQL then refuses the statements that it had prepared.
    // On a connection that had it, the insert by name fails. The server then begins the transaction again and sends the
    // insert without a name, so the request still answers with the goal. It does so from then on.
    const before = holding();
    expect(before.size).toBeGreaterThanOrEqual(1_000);
    await server.sql().unsafe("alter table goals alter column title type varchar(500)");
    let attempts: boolean[] = [];
    for (let i = 0; i < 40 && attempts.length < 2; i++) attempts = await addGoal();
    expect(attempts).toEqual([true, false]);
    await repeat(3, async () => expect(await addGoal()).toEqual([false]));
    await lateText();
    const added = [...holding()].filter(text => !before.has(text)).map(text => text.slice(0, 200));
    console.log(`the insert that failed, by name: ${attempts.join(", then ")}; texts sent by name before it: ${before.size}, new ones after it: ${added.length}`);
    expect(added).toEqual([]);
    expect(named(server.executions(goalsOfCompany))).toEqual(Array(40).fill(false));
  }, 600_000);
});

// A server that serves requests and owns no runs sends one statement at a time on each connection of its main pool.
suite("a statement that gets its slot late on a server in the api role", databaseHost => ({
  DATABASE_PREPARE_AFTER_USES: "30", PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "api",
  PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: databaseHost,
}), server => {
  it("still answers, and adds each goal once, after a column of the prepared insert has changed", async () => {
    const company = await server.api("POST", "/companies", { name: "Slots" });
    let goals = 0;
    const addGoal = async () => {
      const earlier = server.executions(newGoal).length;
      expect(await server.api("POST", `/companies/${company.id}/goals`, { title: `Goal ${++goals}` })).toMatchObject({ title: `Goal ${goals}` });
      return named(server.executions(newGoal).slice(earlier));
    };
    for (let use = 1; use <= 60; use++) expect(await addGoal(), `use ${use}`).toEqual([use >= 30]);

    await server.sql().unsafe("alter table goals alter column title type varchar(500)");
    let attempts: boolean[] = [];
    for (let i = 0; i < 40 && attempts.length < 2; i++) attempts = await addGoal();
    console.log(`the insert that failed, by name: ${attempts.join(", then ")}`);
    expect(attempts).toEqual([true, false]);
    await repeat(4, async () => expect(await addGoal()).toEqual([false]));
    const titles = await server.sql().unsafe("select title from goals where company_id = $1 order by title", [company.id]);
    expect(titles.map(row => row.title)).toEqual(Array.from({ length: goals }, (_, i) => `Goal ${i + 1}`).sort());
  }, 300_000);
});

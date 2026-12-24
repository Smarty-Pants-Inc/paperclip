import http from "node:http";
import { createRequire } from "node:module";
import { mock } from "node:test";

// Fork-only e2e bootstrap. When PAPERCLIP_E2E_TEST_CLOCK=1, install Node's
// built-in fake clock before the unchanged upstream bootstrap imports the
// server, so server timers and Date.now() advance with the clock. A real-time
// pump keeps ordinary waits moving; POST /advance on loopback adds virtual time
// on top (bounded to the maintenance harness's 30 s step).
const realNow = Date.now;
const realSetTimeout = globalThis.setTimeout;
const realInterval = globalThis.setInterval;
const realClearInterval = globalThis.clearInterval;
const clockEnabled = process.env.PAPERCLIP_E2E_TEST_CLOCK === "1";
const clockPort = Number(
  process.env.PAPERCLIP_E2E_CLOCK_PORT ??
    (Number(process.env.PORT ?? process.env.PAPERCLIP_E2E_PORT ?? 3199) + 1),
);

const realSleep = (ms: number) => new Promise<void>(resolve => realSetTimeout(resolve, ms));

// Postgres now()/clock_timestamp() stay on host time while Date/timers are on
// the test clock. The throwaway database learns the virtual offset here so rows
// that take a database default timestamp, or write a controller lease from the
// database clock, stay ordered with the server's virtual Date. This touches test
// data only and no server product file.
type Sql = {
  (strings: TemplateStringsArray, ...values: unknown[]): Promise<Record<string, unknown>[]>;
  unsafe(query: string, parameters?: unknown[]): Promise<Record<string, unknown>[]>;
  end(options?: { timeout?: number }): Promise<void>;
};

const TIMESTAMP_TABLES = [
  "heartbeat_runs",
  "heartbeat_run_events",
  "agent_wakeup_requests",
  "issues",
  "issue_comments",
  "issue_recovery_actions",
  "agents",
  "companies",
  "environment_leases",
];

let clockSql: Sql | undefined;
let clockReady: Promise<void> | undefined;

async function installClockDatabase() {
  const deadline = realNow() + 120_000;
  while (!process.env.DATABASE_URL && realNow() < deadline) await realSleep(10);
  if (!process.env.DATABASE_URL) return;
  const dbRequire = createRequire(new URL("../../packages/db/package.json", import.meta.url));
  const postgres = dbRequire("postgres") as (
    connectionString: string,
    options?: { max?: number },
  ) => Sql;
  const sql = postgres(process.env.DATABASE_URL, { max: 1 });
  clockSql = sql;
  for (;;) {
    try {
      await sql`
        CREATE TABLE IF NOT EXISTS paperclip_e2e_clock (
          id integer PRIMARY KEY,
          offset_ms bigint NOT NULL DEFAULT 0
        )`;
      await sql`
        INSERT INTO paperclip_e2e_clock (id, offset_ms) VALUES (1, 0)
        ON CONFLICT (id) DO UPDATE SET offset_ms = 0`;
      break;
    } catch (error) {
      if ((error as { code?: string }).code === "42P01" && realNow() < deadline) {
        await realSleep(50);
        continue;
      }
      console.error("fork clock: offset table not installed:", error);
      return;
    }
  }
  for (const table of TIMESTAMP_TABLES) {
    for (;;) {
      try {
        const columns = await sql`
          SELECT column_name FROM information_schema.columns
          WHERE table_schema = 'public' AND table_name = ${table}
            AND data_type LIKE 'timestamp%'
            AND column_name NOT LIKE '%lease_expires_at'`;
        const assignments = columns
          .map(row => String(row.column_name))
          .filter(column => /^[a-z_][a-z0-9_]*$/.test(column))
          .map(column => `
            IF NEW."${column}" IS NOT NULL
              AND NEW."${column}" BETWEEN v_real - interval '2 seconds' AND v_real + interval '2 seconds' THEN
              NEW."${column}" := NEW."${column}" + (v_offset_ms || ' milliseconds')::interval;
            END IF;`)
          .join("\n");
        if (!assignments) break;
        const fn = `paperclip_e2e_shift_ts_${table}`;
        const trigger = `paperclip_e2e_shift_${table}`;
        await sql.unsafe(`
          CREATE OR REPLACE FUNCTION ${fn}() RETURNS trigger AS $$
          DECLARE
            v_offset_ms bigint;
            v_real timestamptz := clock_timestamp();
          BEGIN
            SELECT offset_ms INTO v_offset_ms FROM paperclip_e2e_clock WHERE id = 1;
            IF COALESCE(v_offset_ms, 0) <> 0 THEN
              ${assignments}
            END IF;
            RETURN NEW;
          END;
          $$ LANGUAGE plpgsql`);
        await sql.unsafe(`DROP TRIGGER IF EXISTS ${trigger} ON "${table}"`);
        await sql.unsafe(`
          CREATE TRIGGER ${trigger}
          BEFORE INSERT OR UPDATE ON "${table}"
          FOR EACH ROW EXECUTE FUNCTION ${fn}()`);
        break;
      } catch (error) {
        const code = (error as { code?: string }).code;
        if (code === "42P01" && realNow() < deadline) {
          await realSleep(50);
          continue;
        }
        console.error(`fork clock: timestamp guard for ${table} not installed:`, error);
        break;
      }
    }
  }
  for (;;) {
    try {
      await sql`
        CREATE OR REPLACE FUNCTION paperclip_e2e_extend_legacy_lease() RETURNS trigger AS $$
        DECLARE
          v_offset_ms bigint;
        BEGIN
          IF NEW.status = 'running' AND NEW.controller_lease_expires_at IS NOT NULL
            AND (TG_OP = 'INSERT' OR NEW.controller_lease_expires_at IS DISTINCT FROM OLD.controller_lease_expires_at) THEN
            SELECT offset_ms INTO v_offset_ms FROM paperclip_e2e_clock WHERE id = 1;
            NEW.controller_lease_expires_at := NEW.controller_lease_expires_at
              + (COALESCE(v_offset_ms, 0) || ' milliseconds')::interval;
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql`;
      await sql`DROP TRIGGER IF EXISTS paperclip_e2e_extend_legacy_lease ON heartbeat_runs`;
      await sql`
        CREATE TRIGGER paperclip_e2e_extend_legacy_lease
        BEFORE INSERT OR UPDATE OF status, controller_lease_expires_at ON heartbeat_runs
        FOR EACH ROW EXECUTE FUNCTION paperclip_e2e_extend_legacy_lease()`;
      return;
    } catch (error) {
      const code = (error as { code?: string }).code;
      if (code === "42P01" && realNow() < deadline) {
        await realSleep(50);
        continue;
      }
      console.error("fork clock: lease guard not installed:", error);
      return;
    }
  }
}

let clockServer: http.Server | undefined;
let pump: ReturnType<typeof setInterval> | undefined;

if (clockEnabled) {
  clockReady = installClockDatabase();
  mock.timers.enable({ apis: ["Date", "setTimeout", "setInterval"], now: realNow() });
  let previous = realNow();
  pump = realInterval(() => {
    const now = realNow();
    mock.timers.tick(Math.max(0, now - previous));
    previous = now;
  }, 10);

  const sendJson = (res: http.ServerResponse, status: number, body: unknown) => {
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(body));
  };

  clockServer = http.createServer((req, res) => {
    if (req.method === "GET" && req.url === "/now") {
      sendJson(res, 200, { now: Date.now() });
      return;
    }
    if (req.method !== "POST" || req.url !== "/advance") {
      sendJson(res, 404, { error: "not found" });
      return;
    }
    let body = "";
    req.setEncoding("utf8");
    req.on("data", (chunk: string) => {
      body += chunk;
      if (body.length > 1024) req.destroy();
    });
    req.on("end", () => {
      void (async () => {
        try {
          const parsed = JSON.parse(body || "{}") as { ms?: unknown };
          const ms = parsed.ms;
          if (typeof ms !== "number" || !Number.isInteger(ms) || ms < 0 || ms > 30_000) {
            sendJson(res, 400, { error: "ms must be an integer from 0 to 30000" });
            return;
          }
          await clockReady;
          if (clockSql) {
            await clockSql`UPDATE paperclip_e2e_clock SET offset_ms = offset_ms + ${ms} WHERE id = 1`;
          }
          mock.timers.tick(ms);
          sendJson(res, 200, { now: Date.now() });
        } catch (error) {
          sendJson(res, 500, { error: String(error) });
        }
      })();
    });
  });

  await new Promise<void>((resolve, reject) => {
    clockServer!.once("error", reject);
    clockServer!.listen(clockPort, "127.0.0.1", () => resolve());
  });
}

try {
  await import("./start-e2e-server.js");
} catch (error) {
  if (pump) realClearInterval(pump);
  clockServer?.close();
  throw error;
}

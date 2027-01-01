import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, executionWorkspaces, issues, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { executionWorkspaceRoutes } from "../routes/execution-workspaces.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("archive cleanup lifecycle lock", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let root: string;
  const app = express();

  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "archive-lock-"));
    database = await startEmbeddedPostgresTestDatabase("archive-lock-");
    const url = new URL(database.connectionString);
    url.searchParams.set("idle_in_transaction_session_timeout", "2s");
    db = createDb(url.toString());
    const [settings] = await db.$client`select current_setting('server_version') as version,
      current_setting('idle_in_transaction_session_timeout') as idle`;
    console.info("cleanup lock database", settings);
    expect(settings?.idle).toBe("2s");
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "local_trusted" }));
    app.use("/api", executionWorkspaceRoutes(db));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(root))));
    app.use(errorHandler);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
  });

  it.each(["idle timeout", "backend termination"])("guards the next teardown step after %s", async (cause) => {
    // No project or source issue lock to mask the lifecycle lock. A finished task
    // still has the isolated folder bound to it and can reopen it via a comment.
    const companyId = randomUUID(), id = randomUUID(), issueId = randomUUID();
    const cwd = join(root, id);
    await mkdir(cwd);
    const gate = createServer();
    gate.listen(0, "127.0.0.1");
    await once(gate, "listening");
    const { port } = gate.address() as AddressInfo;
    try {
      await db.insert(companies).values({ id: companyId, name: "Archive", issuePrefix: "A" + id.slice(0, 6).toUpperCase() });
      await db.insert(executionWorkspaces).values({
        id, companyId, name: "Folder", cwd, providerType: "local_fs", mode: "isolated_workspace",
        strategyType: "project_primary", status: "active", metadata: { createdByRuntime: true, config: {
          cleanupCommand: `node -e "require('node:net').connect(${port}, '127.0.0.1').resume()"`,
          teardownCommand: `echo teardown > ../${id}.next`,
        } },
      });
      await db.insert(issues).values({ id: issueId, companyId, executionWorkspaceId: id, title: "Finished",
        status: "done", completedAt: new Date() });
      const path = `/api/execution-workspaces/${id}`;
      const api = request(app);
      const started = once(gate, "connection", { signal: AbortSignal.timeout(30_000) });
      const archive = api.patch(path).send({ status: "archived" }).then(response => response);
      const [socket] = await Promise.race([started, archive.then(response => {
        throw new Error(`Archive ended before cleanup: ${response.status} ${response.body.error}`);
      })]);
      let lost = false;
      try {
        const key = `execution_workspace_lifecycle:${id}`;
        const holders = await db.$client`select pid from pg_locks where locktype = 'advisory' and granted
          and database = (select oid from pg_database where datname = current_database())
          and objsubid = 1 and ((classid::bigint << 32) | objid::bigint) = hashtextextended(${key}, 0)`;
        expect(holders).toHaveLength(1);
        if (cause === "backend termination") {
          const [result] = await db.$client`select pg_terminate_backend(${holders[0]!.pid}, 5000) as ended`;
          expect(result?.ended).toBe(true);
          lost = true;
        } else {
          // Let PostgreSQL decide the race: the contender must hit its own
          // lock deadline, not acquire the key at the earlier idle deadline.
          try {
            await db.$client.begin(async tx => {
              await tx`set local lock_timeout = '4s'`;
              await tx`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`;
            });
            lost = true;
          } catch (error) {
            expect(error).toMatchObject({ code: "55P03" });
          }
        }
        if (lost) {
          const reopened = await api.patch(`/api/issues/${issueId}`).send({ status: "todo", comment: "Another change" });
          expect(reopened.status, reopened.body.error).toBe(200);
          expect((await api.get(path)).body.status).toBe("active");
          await writeFile(join(cwd, "new-work"), "keep");
        }
      } finally {
        socket.end();
        await archive;
      }
      const result = await archive;
      const status = (await api.get(path)).body.status;
      const next = existsSync(join(root, id + ".next"));
      console.info({ cause, lost, archive: result.status, status, next, folder: existsSync(cwd) });
      if (cause === "idle timeout") {
        expect(lost).toBe(false);
        expect(result.status).toBe(200);
        expect(status).toBe("archived");
        expect(next).toBe(true);
        expect(existsSync(cwd)).toBe(false);
      } else {
        expect(result.status).toBe(500);
        expect(status).toBe("active");
        expect(next).toBe(false);
        expect(await readFile(join(cwd, "new-work"), "utf8")).toBe("keep");
      }
    } finally {
      gate.close();
    }
  }, 60_000);
});

// Fork: a run's key ends with the run. A real server with its routes and passes, a real database and a real program that gets its key
// as every agent's program does. The program and what it was told are the test's own.
import { randomUUID } from "node:crypto";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq } from "drizzle-orm";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { nativeRestartFixture } from "./helpers/native-restart.js";
import { objectStorage, sandboxConversation } from "./helpers/sandbox-conversation-hq.fork.js";

/** It reports readiness, and is at work until it is told how to end. */
const PROGRAM = `const { existsSync, readFileSync, writeFileSync } = require("node:fs"), own = process.env.WORKER_DIR + "/" + process.env.PAPERCLIP_RUN_ID;
if (!process.env.PAPERCLIP_API_KEY) process.exit(2);
writeFileSync(own + ".ready", "ready");
setInterval(() => { if (existsSync(own + ".end")) process.exit(Number(readFileSync(own + ".end", "utf8"))); }, 100);`;

describe("the key of a run that is over", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>;
  afterEach(async () => { await t?.close(); }, 60_000);
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeAll(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID()); return () => vi.unstubAllEnvs(); });

  it.each([["succeeded", 0], ["failed", 1]] as const)("opens nothing any more after it %s, while a person writes at once and the next run is at work", async (status, code) => {
    t = await sandboxConversation(fixture);
    // The person at the board of this server, for whom the runs work.
    await t.db.insert(authUsers).values({ id: "local-board", name: "Board", email: "board@example.test", emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: "local-board", principalType: "user", status: "active", membershipRole: "owner" }).onConflictDoNothing();
    const dir = join(fixture.current.runtimeRoot, `worker-${status}`);
    await mkdir(dir, { recursive: true });
    const [agent] = await t.db.insert(agents).values({ companyId: t.companyId, name: `Program ${status}`, role: "engineer", status: "active", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", PROGRAM], env: { WORKER_DIR: dir } }, runtimeConfig: {}, permissions: {} }).returning();
    await t.db.update(issues).set({ assigneeAgentId: agent!.id }).where(eq(issues.id, t.issueId));
    const server = await t.startController();
    await server.serveWithRecovery();
    const runs = () => t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent!.id)).orderBy(asc(heartbeatRuns.createdAt));
    const until = async (what: string, holds: () => Promise<unknown> | unknown) => {
      for (const deadline = Date.now() + 60_000; !await holds(); await new Promise(resolve => setTimeout(resolve, 100)))
        if (Date.now() > deadline) throw new Error(`Never: ${what}\n${JSON.stringify((await runs()).map(run => [run.status, run.errorCode, run.error]))}`);
    };
    const comments = `/api/issues/${t.issueId}/comments`;
    const say = async (body: string) => expect((await server.request("POST", comments, { body })).status).toBe(201);
    /** Issue the same claims in memory so the test program never writes a key to disk. */
    const keyOf = async (at: number) => {
      await until(`the program of run ${at + 1} is at work`, async () => { const run = (await runs())[at]; return run && existsSync(join(dir, `${run.id}.ready`)); });
      const { id } = (await runs())[at]!;
      return { key: createLocalAgentJwt(agent!.id, t.companyId, "process", id, "local-board")!, end: (how: number) => writeFile(join(dir, `${id}.end`), String(how)) };
    };
    /** What the key opens: reading the task, its thread and the agent itself, and writing to the task. */
    const opens = async (key: string) => [await server.request("GET", `/api/issues/${t.issueId}`, undefined, key), await server.request("GET", comments, undefined, key),
      await server.request("GET", "/api/agents/me", undefined, key), await server.request("POST", comments, { body: "Half done." }, key),
      await server.request("PATCH", `/api/issues/${t.issueId}`, { priority: "low" }, key)].map(answer => answer.status);

    await say("Check March.");
    const first = await keyOf(0);
    expect(await opens(first.key)).toEqual([200, 200, 200, 201, 200]);
    await first.end(code);
    await say("And May, please.");
    await until("the first run is over", async () => (await runs())[0]!.status === status);
    const second = await keyOf(1);
    try {
      expect(await opens(first.key)).toEqual([401, 401, 401, 401, 401]);
      expect((await runs())[1]!.status).toBe("running");
      expect(await opens(second.key)).toEqual([200, 200, 200, 201, 200]);
    } finally {
      await second.end(0);
    }
    await until("the second run is over", async () => (await runs())[1]!.status === "succeeded");
  }, 180_000);
});

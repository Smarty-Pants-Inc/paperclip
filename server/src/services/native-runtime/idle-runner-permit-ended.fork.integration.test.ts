// Fork: an idle Runner outlives its server, or the server still holds it after a refused idle close.
// The permit lasts an hour. Stop the processes and set the three fields record_recoverable_transport_failure
// writes (runner.rs). The queue, PostgreSQL, object store, executor and Runner are real; the sandbox provider
// and model are the existing fixture's. No recovery sweep gets a turn ahead of the person's message.
import { createHash } from "node:crypto";
import { once } from "node:events";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getRunLogStore } from "../run-log-store.js";

const FIRST = "Check March.";
const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner whose permit ended while idle", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // Hooks run in registration order. Finish the warm close before the fixture ends its database clients.
  afterEach(() => t?.close());
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  async function firstTurn(here: boolean) {
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const other = here ? null : await t.otherServer();
    const ended = other && once(other.child, "exit");
    if (!other) {
      await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":30000}'::jsonb` })
        .where(eq(agents.id, t.agentId));
      await t.say(FIRST);
      await t.drain();
    } else {
      // The child answers by IPC. If it dies before answering there will never be a reply.
      await Promise.race([
        t.say(FIRST, {}, other.wakeup),
        ended!.then(([code, signal]) => { throw new Error(`First server exited during the turn: ${signal ?? code}`); }),
      ]);
    }
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    if (other) {
      other.child.kill("SIGKILL");
      await ended;
    }
    return first!;
  }

  /** Another task's run holds the execution lock when the idle timer tries to save. */
  async function refuseIdleClose(runId: string) {
    const { companyId, agentId, db } = t;
    const [task] = await db.insert(issues).values({ companyId, title: "Another task", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: t.owner }).returning();
    const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id,
      responsibleUserId: t.owner, status: "running", startedAt: new Date() }).returning();
    await db.update(issues).set({ status: "in_progress", completedAt: null, executionRunId: other!.id,
      checkoutRunId: other!.id, executionLockedAt: new Date() }).where(eq(issues.id, t.issueId));
    const failure = async () => (await db.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed"))))[0]?.payload;
    await expect.poll(failure, { timeout: 90_000 }).toMatchObject({ failureCode: "native_runner_checkpoint_owner_lost" });
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
    return async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null, executionLockedAt: null }).where(eq(issues.id, t.issueId));
    };
  }

  async function permitEnds(more: Record<string, unknown> = {}) {
    const [box] = t.boxes.values();
    box!.halt();
    await expect.poll(() => box!.runners(), { timeout: 10_000 }).toBe(0);
    const files = box!.outside("/box");
    const paths = (await readdir(files, { recursive: true })).filter(name => name.endsWith("/runner-state.json"));
    expect(paths).toHaveLength(1);
    const path = join(files, paths[0]!);
    const state = JSON.parse(await readFile(path, "utf8"));
    expect(state).toMatchObject({ lifecycle: "ready", recoverableFailure: null, outbox: [] });
    await writeFile(path, JSON.stringify({ ...state, lifecycle: "recoverable_failure", recoverableFailure: "lease_expired_requires_bootstrap",
      diagnostics: [...state.diagnostics, "active connection lease expired"], ...more }));
    return path;
  }

  async function next() {
    const message = await t.say(WORDS);
    // A recovery run after a failed delivery must not make this pass.
    const [, reply, ...later] = (await t.drain()).filter(run => run.issueId === t.issueId);
    expect(reply!.contextSnapshot).toMatchObject({ wakeReason: "issue_commented", wakeCommentId: message.id });
    return { reply: reply!, later };
  }

  async function checkLog(run: Awaited<ReturnType<typeof firstTurn>>) {
    expect(run.logStore).toBe("s3_segments");
    expect(run.logBytes).toBeGreaterThan(0);
    const { content, nextOffset } = await getRunLogStore().read({ store: "s3_segments", logRef: run.logRef! },
      { limitBytes: run.logBytes!, requireSealedBytes: run.logBytes! });
    expect(nextOffset).toBeUndefined();
    expect(Buffer.byteLength(content)).toBe(run.logBytes);
    expect(createHash("sha256").update(content).digest("hex")).toBe(run.logSha256);
    expect(content).toContain("turn.completed");
  }

  boxIt.each([
    ["another server", "still up", false, false],
    ["another server", "stopped and woken again", false, true],
    ["the server that still holds the session", "still up", true, false],
    ["the server that still holds the session", "stopped and woken again", true, true],
  ] as const)("goes on in the same conversation on %s, the sandbox %s", async (_where, _how, here, bootsAnew) => {
    const first = await firstTurn(here);
    const unlock = here ? await refuseIdleClose(first.id) : undefined;
    const [before] = await t.histories();
    expect(before).toBeTruthy();
    t.provider.bootsAnew = bootsAnew;
    await permitEnds();
    await unlock?.();
    const { reply: run, later } = await next();
    expect(run.status, run.errorCode ?? run.error ?? "next turn").toBe("succeeded");
    expect(later.map(row => row.status)).toEqual([]);
    expect(first.nativeSessionId).toBeTruthy();
    expect(run.nativeSessionId).toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
    const turns = await t.turns();
    expect(turns).toMatchObject([{ before: 0, text: expect.stringContaining(FIRST) }, { before: 1, text: expect.stringContaining(WORDS) }]);
    // Check the actual session file, not only the count of earlier turns reported by the model.
    const [after] = await t.histories();
    expect(after!.startsWith(before!)).toBe(true);
    expect(after!.trimEnd().split("\n").map(line => JSON.parse(line))).toEqual([
      { type: "session", version: 3, id: turns[0]!.thread },
      ...turns.flatMap(turn => [
        { type: "message", message: { role: "user", content: turn.text } },
        { type: "message", message: { role: "assistant", content: "Checked." } },
      ]),
    ]);
    await checkLog(first);
    await checkLog(run);
  }, 240_000);

  boxIt("keeps the live Runner after a refused idle close", async () => {
    const first = await firstTurn(true);
    const unlock = await refuseIdleClose(first.id);
    await unlock();
    expect((await next()).reply).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId });
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([1]);
    expect(await t.opens()).toHaveLength(1);
    expect(await t.heard(WORDS)).toBe(0);
  }, 240_000);

  boxIt.each([false, true])("refuses an event no server has and leaves the journal untouched (owner here: %s)", async here => {
    const first = await firstTurn(here);
    const unlock = here ? await refuseIdleClose(first.id) : undefined;
    const path = await permitEnds({ outbox: [{ eventType: "item.completed" }] });
    const before = await readFile(path, "utf8");
    await unlock?.();
    expect((await next()).reply).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId });
    expect(await t.heard(WORDS)).toBe(0);
    expect(await readFile(path, "utf8")).toBe(before);
    expect([...t.boxes.values()].map(box => box.runners())).toEqual([0]);
  }, 240_000);
});

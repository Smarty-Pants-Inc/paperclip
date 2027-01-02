// Fork: a start for a person's message fell while the provider opened the saved conversation, and the server goes on there by itself. Somebody
// moves the task from In progress to To do meanwhile. The message is still answered, in the same conversation, and nobody presses anything.
// Real board route, queue, worker, PostgreSQL, object store, executor, Runner and background passes. Only the provider and the model are stand-ins.
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { agents, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a message whose start fell, on a task that somebody moves", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => {
    // The next case's servers look at every task of the company.
    await t?.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await t?.close();
  });

  /** The board's own route, as the signed-in person. */
  async function move(status: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] } as never; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await request(app).patch(`/api/issues/${t.issueId}`).send({ status });
    expect([answer.status, answer.body.status]).toEqual([200, status]);
  }
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  /** The start that the server makes by itself after the fallen one. */
  const nextStart = async () => (await t.runs())[2];
  const seen = async () => JSON.stringify({ task: (await task()).status, runs: (await t.runs()).map(run => [run.status, run.errorCode, run.contextSnapshot?.wakeReason]),
    holds: (await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome, hold.evidence.continuationDelivery]), opens: await t.opens() });

  /** An answered turn, its computer asleep, and a message whose start falls: the model never answers the opening of the conversation. */
  async function fallen(meanwhile?: () => Promise<void>) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const box of t.boxes.values()) box.halt();
    await t.holdNextResume();
    await t.say(WORDS);
    if (meanwhile) {
      const over = t.drain();
      await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBe(2);
      await meanwhile();
      await over;
    }
    expect((await t.runs().then(runs => meanwhile ? runs : t.drain()))[1], await seen()).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    if (!meanwhile) expect((await task()).status).toBe("in_progress");
  }

  /** The server's own work for more than an hour, or until the message is heard. */
  async function later() {
    for (const minutes of [0, 2, 10, 60]) {
      if (await t.heard(WORDS)) break;
      if (minutes) await advanceStoredTimeBesideWork(t.db, minutes * 60_000);
      await serverWorksUntil(t, async () => await t.heard(WORDS) > 0, 12_000);
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.drain();
    }
  }

  /** Once the next start is being prepared, which wakes its computer. */
  function whilePrepared(then: () => Promise<void>) {
    let done = false;
    t.provider.before = async method => {
      if (done || method !== "environmentResumeLease" || (await nextStart())?.status !== "running") return;
      done = true;
      await then();
    };
  }

  const moments: Record<string, () => Promise<void>> = {
    "right after the fall": () => move("todo"),
    "right after the fall, and back again": async () => { await move("todo"); await move("in_progress"); },
    "while the next start waits in line": async () => {
      // Somebody else has the only place.
      vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
      try {
        const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", status: "idle", adapterType: "process",
          adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} }).returning();
        const [place] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: other!.id, status: "running",
          invocationSource: "automation", triggerDetail: "system", startedAt: new Date() }).returning();
        await serverWorksUntil(t, async () => !!await nextStart(), 60_000);
        expect((await nextStart())?.status, await seen()).toBe("queued");
        await move("todo");
        await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, place!.id));
      } finally {
        vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", undefined);
        vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
      }
    },
    "while the next start is being prepared": async () => whilePrepared(() => move("todo")),
  };
  boxIt.each(Object.keys(moments))("is answered once in the same conversation: to To do %s", async moment => {
    await fallen();
    await moments[moment]!();
    await later();
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "failed", "succeeded"]);
    expect((await t.turns()).map(turn => turn.before), "the answer knew the turn before").toEqual([0, 1]);
    expect(new Set((await t.opens()).map(open => open.thread)).size, await seen()).toBe(1);
    expect((await task()).status).toBe("done");
  }, 300_000);

  boxIt("is answered when the start that went along falls, too", async () => {
    await fallen();
    whilePrepared(async () => { await t.holdNextResume(); await move("todo"); });
    await later();
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(new Set((await t.opens()).map(open => open.thread)).size, await seen()).toBe(1);
  }, 300_000);

  boxIt("is answered when the task was moved before the start fell", async () => {
    await fallen(() => move("todo"));
    await later();
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
  }, 300_000);

  boxIt("control: waits on a task that a person puts into the backlog", async () => {
    await fallen();
    await move("backlog");
    await later();
    expect(await t.heard(WORDS), await seen()).toBe(0);
    expect((await task()).status).toBe("backlog");
  }, 300_000);
});

// Fork: a start that fails before any turn saves the person's message for the next turn. The model must be given that message
// once: in the opening of the author's next turn, and not again as an addition to a running turn. Real comment, Retry, Stop and
// queue routes, queue, worker, PostgreSQL, executor and Runner; the provider and its model are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { authUsers, companyMemberships, issues } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

const SAVED = "Check April too.", SECOND = "And May, please.", LATER = "June as well.", NEXT = "Now July.";

describeEmbeddedPostgres("a message that a failed start saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** What the provider does when it is asked for a sandbox. */
  let sandboxes: "come" | "are refused" | "take long", arrive = () => {}, letAnswer = async () => {};
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    sandboxes = "come";
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    t.pluginWorkerManager.call = (async (...args: Parameters<typeof call>) => {
      if (args[1] === "environmentAcquireLease") {
        if (sandboxes === "are refused") throw new JsonRpcCallError({ code: -32000, message: "Boat refused: no sandbox" });
        if (sandboxes === "take long") await new Promise<void>(resolve => { arrive = resolve; });
      }
      return call(...args);
    }) as never;
  });
  afterEach(async () => {
    arrive();
    await letAnswer();
    await t?.close();
  });

  /** The board's own routes, as this signed-in person. */
  function board(userId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] } as never;
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use("/api", agentRoutes(t.db), issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  }
  async function post(userId: string, path: string, body: Record<string, unknown>) {
    const response = await board(userId).post(path).send(body);
    expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
  }
  const says = (userId: string, body: string) => post(userId, `/api/issues/${t.issueId}/comments`, { body, clientRequestId: randomUUID() });
  const pressesRetry = async (userId: string) =>
    post(userId, `/api/issues/${t.issueId}/retry`, { observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
  const pressesStop = async (userId: string) => post(userId, `/api/heartbeat-runs/${(await t.runs()).at(-1)!.id}/cancel`, {});
  /** The messages this person still sees as saved on the task. */
  const saved = async (userId: string) => ((await board(userId).get(`/api/issues/${t.issueId}/queued-comments`)).body.entries as
    { comment: { body: string } }[]).map(entry => entry.comment.body);
  async function colleague() {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    return id;
  }

  /** Runs the act, then the queue, until a new run has this status. */
  async function newRun(status: string, act: () => Promise<unknown>) {
    const before = (await t.runs()).length;
    await act();
    await expect.poll(async () => {
      await t.heartbeat.resumeQueuedRuns();
      return (await t.runs())[before]?.status;
    }, { timeout: 40_000 }).toBe(status);
  }
  async function startFails(words: string) {
    sandboxes = "are refused";
    await newRun("failed", () => says(t.owner, words));
    await t.drain();
    sandboxes = "come";
    expect(await t.turns()).toEqual([]);
    // The queue shows the oldest saved message first, one at a time.
    expect(await saved(t.owner)).toEqual([SAVED]);
  }
  /** Every time the model was given these words: in the opening of a turn, or as an addition to a running one. */
  const given = async (words: string) => (await t.model()).filter(entry => entry.text?.includes(words)).map(entry => entry.event);

  /** The act starts a turn. The server adds waiting messages to it oldest first, so what it had to add is there before LATER. */
  async function works(act: () => Promise<unknown>, userId = t.owner) {
    const turns = (await t.turns()).length, additions = (await given(LATER)).filter(event => event === "steer").length;
    await t.hold("answer");
    letAnswer = () => t.release("answer");
    await act();
    await expect.poll(async () => {
      await t.heartbeat.resumeQueuedRuns();
      return (await t.turns()).length;
    }, { timeout: 40_000 }).toBe(turns + 1);
    await says(userId, LATER);
    await expect.poll(async () => (await given(LATER)).filter(event => event === "steer").length, { timeout: 40_000 }).toBe(additions + 1);
    await letAnswer();
    await answered();
  }
  async function answered() {
    await expect.poll(async () => {
      await t.drain();
      return (await t.runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
    }, { timeout: 40_000 }).toBe(false);
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
  }

  boxIt("is given to the model once after Retry", async () => {
    await startFails(SAVED);
    await works(() => pressesRetry(t.owner));
    expect(await given(SAVED)).toEqual(["turn"]);
    expect(await saved(t.owner)).toEqual([]);
  }, 120_000);

  boxIt("is not given again with the person's next message when the turn after Retry was short", async () => {
    await startFails(SAVED);
    await newRun("succeeded", () => pressesRetry(t.owner));
    await answered();
    await works(() => says(t.owner, NEXT));
    expect(await given(SAVED)).toEqual(["turn"]);
    expect(await given(NEXT)).toEqual(["turn"]);
  }, 120_000);

  boxIt.each(["starts", "fails to start too, then Retry"])("comes before the person's second message, each once: the second one %s", async second => {
    await startFails(SAVED);
    if (second === "starts") await works(() => says(t.owner, SECOND));
    else {
      await startFails(SECOND);
      await works(() => pressesRetry(t.owner));
    }
    expect(await given(SAVED)).toEqual(["turn"]);
    expect(await given(SECOND)).toEqual(["turn"]);
    const opening = (await t.turns())[0]!.text!;
    expect(opening.indexOf(SAVED)).toBeLessThan(opening.indexOf(SECOND));
    expect(await saved(t.owner)).toEqual([]);
  }, 120_000);

  boxIt.each(["message", "Retry"])("waits for its author's own turn while a colleague's %s is worked on", async how => {
    await startFails(SAVED);
    const other = await colleague();
    await works(() => how === "Retry" ? pressesRetry(other) : says(other, SECOND), other);
    // The colleague's turn may read it in the task's history. It isn't handed to that turn, and stays saved.
    expect(await given(SAVED)).not.toContain("steer");
    expect(await saved(t.owner)).toEqual([SAVED]);
    await works(() => says(t.owner, NEXT));
    const own = (await t.turns()).at(-1)!.text!;
    expect(own).toContain(SAVED);
    expect(own.indexOf(SAVED)).toBeLessThan(own.indexOf(NEXT));
    expect(await given(SAVED)).not.toContain("steer");
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  boxIt.each(["the failed start's Retry", "the first start"])("is given to the model once when a Stop ended %s and Retry follows", async stopped => {
    if (stopped === "the failed start's Retry") await startFails(SAVED);
    sandboxes = "take long";
    await newRun("running", () => stopped === "the first start" ? says(t.owner, SAVED) : pressesRetry(t.owner));
    await pressesStop(t.owner);
    sandboxes = "come";
    arrive();
    await t.drain();
    expect((await t.runs()).at(-1)!.status).toBe("cancelled");
    expect(await t.turns()).toEqual([]);
    await works(() => pressesRetry(t.owner));
    expect(await given(SAVED)).toEqual(["turn"]);
  }, 120_000);

  boxIt("is given to the model once in a chat, as before", async () => {
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review" })
      .where(eq(issues.id, t.issueId));
    await startFails(SAVED);
    await works(() => pressesRetry(t.owner));
    expect(await given(SAVED)).toEqual(["turn"]);
    expect(await saved(t.owner)).toEqual([]);
  }, 120_000);
});

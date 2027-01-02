// Fork: a start that fails before any turn saves the person's message for the next turn. The model must be given that message
// once: in the opening of its author's next turn, before anything newer of his, and in nobody else's turn (saved-input.fork.ts).
// Counted are the words in the model's actual input, history included. Real comment, Retry, Stop and queue routes, queue, worker,
// PostgreSQL, executor and Runner; the sandbox provider and its model are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, assets, authUsers, companyMemberships, issueAttachments, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { reconsiderQueuedCommentSteering } from "../../modules/wake-queue/index.js";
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
    room("messages");
    room("files");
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
  const queue = async (userId: string) => (await board(userId).get(`/api/issues/${t.issueId}/queued-comments`).expect(200)).body as
    { queueId: string; revision: string; entries: { comment: { body: string; id: string } }[] };
  /** The messages this person still sees as saved on the task. */
  const saved = async (userId: string) => (await queue(userId)).entries.map(entry => entry.comment.body);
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
  async function startFails(words: string, files = 0) {
    sandboxes = "are refused";
    await newRun("failed", () => says(t.owner, words));
    await t.drain();
    sandboxes = "come";
    expect(await t.turns()).toEqual([]);
    // The queue shows the oldest saved message first, one at a time.
    expect(await saved(t.owner)).toEqual([SAVED]);
    for (let file = 0; file < files; file++) {
      const [asset] = await t.db.insert(assets).values({ companyId: t.companyId, originalFilename: `page-${file}.txt`, provider: "local_disk", objectKey: randomUUID(),
        contentType: "text/plain", byteSize: 1, sha256: "a".repeat(64) }).returning();
      await t.db.insert(issueAttachments).values({ companyId: t.companyId, issueId: t.issueId, issueCommentId: await idOf(words), assetId: asset!.id });
    }
  }
  const idOf = async (words: string) => (await t.db.select({ id: issueComments.id }).from(issueComments)
    .where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, words))))[0]!.id;
  /** What the model was given of these messages, input by input, in order, wherever in that input: as its request, as an addition or as history.
   * An input with none of them is left out. The long form of a turn says its own request once more in its history: that counts once. */
  const heard = async (...words: string[]) => (await t.model()).flatMap(({ event, text }) => {
    const found = (event === "turn" || event === "steer") && text?.match(new RegExp(words.map(word => word.replaceAll(".", "\\.")).join("|"), "g"));
    return found ? [[event as string, ...new Set(found)]] : [];
  });
  /** Every time the model was given these words: in the opening of a turn, or as an addition to a running one. */
  const given = async (words: string) => (await t.model()).filter(entry => entry.text?.includes(words)).map(entry => entry.event);

  /** The act starts a turn. The server adds waiting messages to it oldest first, so what it had to add is there before LATER. */
  async function works(act: () => Promise<unknown>, userId = t.owner, during?: () => Promise<void>) {
    const turns = (await t.turns()).length, additions = (await given(LATER)).filter(event => event === "steer").length;
    await t.hold("answer");
    letAnswer = () => t.release("answer");
    await act();
    await expect.poll(async () => {
      await t.heartbeat.resumeQueuedRuns();
      return (await t.turns()).length;
    }, { timeout: 40_000 }).toBe(turns + 1);
    await during?.();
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

  boxIt.each(["board", "second worker"])("delivers in order when the author writes during a colleague's turn (%s)", async source => {
    await startFails(SAVED);
    const other = await colleague();
    const worker = source === "second worker" ? await t.otherServer() : null;
    await works(() => says(other, SECOND), other, async () => {
      expect((await t.runs()).at(-1)!.responsibleUserId).toBe(other);
      if (worker) await t.say(NEXT, {}, worker.wakeup);
      else await says(t.owner, NEXT);
    });

    // LATER, the colleague's own next message, shows that the server had gone through the queue before his turn ended.
    expect((await t.steers()).map(entry => entry.text!.includes(LATER))).toEqual([true]);
    expect(await heard(SAVED, NEXT)).toEqual([["turn", SAVED, NEXT]]);
    expect((await t.turns()).at(-1)!.text!.split(NEXT), "not in the history of that turn as well").toHaveLength(2);
    expect((await t.turns())[0]!.text).toContain(SECOND);
    expect((await t.runs()).slice(1).map(run => [run.responsibleUserId, run.status])).toEqual([[other, "succeeded"], [t.owner, "succeeded"]]);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  boxIt("takes the edited saved message once when two Retry requests race", async () => {
    await startFails(SAVED);
    const { queueId, revision, entries } = await queue(t.owner);
    const id = entries[0]!.comment.id;
    await board(t.owner).patch(`/api/issues/${t.issueId}/queued-comments/${id}`)
      .send({ queueId, revision, body: SECOND }).expect(200);
    expect(await saved(t.owner)).toEqual([SECOND]);
    const observedRunId = (await t.runs()).at(-1)!.id;
    const retry = () => post(t.owner, `/api/issues/${t.issueId}/retry`, { observedRunId, idempotencyKey: randomUUID() });
    await works(() => Promise.all([retry(), retry()]));
    expect(await given(SECOND)).toEqual(["turn"]);
    expect(await given(SAVED)).toEqual([]);
    expect((await t.turns()).map(turn => turn.text!.split(SECOND).length - 1)).toEqual([1]);
    expect(await saved(t.owner)).toEqual([]);
  }, 120_000);

  boxIt("is not given any more when it was deleted while it waited; what the person had saved after it is", async () => {
    await startFails(SAVED);
    await startFails(SECOND);
    const { queueId, revision, entries } = await queue(t.owner);
    await board(t.owner).delete(`/api/issues/${t.issueId}/queued-comments/${entries[0]!.comment.id}`).send({ queueId, revision }).expect(200);
    const other = await colleague();
    await works(() => says(other, "Any news?"), other, () => says(t.owner, NEXT));
    expect(await heard(SAVED, SECOND, NEXT)).toEqual([["turn", SECOND, NEXT]]);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  boxIt("comes in order when a Stop ends the colleague's turn that it waited behind", async () => {
    await startFails(SAVED);
    const other = await colleague();
    await t.hold("answer");
    letAnswer = () => t.release("answer");
    await newRun("running", () => says(other, SECOND));
    await expect.poll(async () => (await t.turns()).length, { timeout: 40_000 }).toBe(1);
    await says(t.owner, NEXT);
    await pressesStop(other);
    await letAnswer();
    await expect.poll(async () => (await t.drain()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status)), { timeout: 40_000 }).toBe(false);
    if (!(await heard(NEXT)).length) await newRun("succeeded", () => pressesRetry(t.owner));
    expect(await heard(SAVED, NEXT)).toEqual([["turn", SAVED, NEXT]]);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  boxIt("comes before the person's answer to a card, and the colleague's turn gets neither", async () => {
    await startFails(SAVED);
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, kind: "ask_user_questions",
      status: "pending", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "which", prompt: "Which one first?", selectionMode: "single",
        options: [{ id: "other", label: "Another one", freeText: true }] }] } }).returning();
    const other = await colleague();
    await works(() => says(other, SECOND), other, () => post(t.owner, `/api/issues/${t.issueId}/interactions/${card!.id}/respond`,
      { answers: [{ questionId: "which", optionIds: ["other"], otherText: NEXT }] }));
    const given = await heard(SAVED, NEXT);
    expect(given.map(([event]) => event)).not.toContain("steer");
    expect(given[0]![1]).toBe(SAVED);
    expect(given.flat()).toContain(NEXT);
    expect((await t.turns())[0]!.text).not.toContain(NEXT);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  /** The most that one opening takes. Without a number: as always. */
  function room(of: "messages" | "files", most?: number) {
    const limit = of === "files" ? "PAPERCLIP_WAKE_INPUT_MAX_ATTACHMENTS" : "PAPERCLIP_WAKE_INPUT_MAX_COMMENTS";
    if (most === undefined) delete process.env[limit];
    else process.env[limit] = String(most);
  }

  boxIt("is followed by the rest at once when a Retry's opening has no room for all that is saved", async () => {
    await startFails(SAVED);
    await startFails(SECOND);
    room("messages", 1);
    const rest = await idOf(SECOND);
    await t.hold("answer");
    letAnswer = () => t.release("answer");
    await newRun("running", () => pressesRetry(t.owner));
    await expect.poll(async () => (await t.turns()).length, { timeout: 40_000 }).toBe(1);
    await says(t.owner, NEXT);
    // The server goes through the queue once more while the first turn is at work.
    await reconsiderQueuedCommentSteering(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
    room("messages");
    await letAnswer();
    await answered();
    expect(await heard(SAVED, SECOND, NEXT)).toEqual([["turn", SAVED], ["turn", SECOND, NEXT]]);
    expect((await t.turns())[0]!.text, "the first turn does not name it either").not.toContain(rest);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

  /** The act starts a turn, and `during` happens while it is at work. Then the task goes on until nothing is left to begin. */
  async function atWork(act: () => Promise<unknown>, during?: () => Promise<unknown>) {
    const turns = (await t.turns()).length;
    await t.hold("answer");
    letAnswer = () => t.release("answer");
    await act();
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 40_000 }).toBe(turns + 1);
    await during?.();
    await letAnswer();
    await quiet();
  }
  const quiet = () => expect.poll(async () => (await t.drain()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status)), { timeout: 60_000 }).toBe(false);
  /** The runs that began a turn, in order. */
  const begun = async () => (await t.runs()).filter(run => run.status !== "failed" || run.resultJson?.firstTurnDispatchCommitted === true);
  /** The person whom each of them worked for. */
  const persons = async () => (await begun()).map(run => run.responsibleUserId);
  /** What each of them brought as its request, without the ones that brought no message. A turn can also be told what was said and answered before,
   * when it begins a new conversation, or when the turn before failed. That is no request. */
  const brought = async () => {
    const words = new Map((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(comment => [comment.id, comment.body]));
    return (await begun()).map(({ contextSnapshot: context }) => [...new Set([...(context?.wakeCommentIds as string[] | undefined) ?? [],
      ...(context?.firstTurnQueuedInput as { commentIds?: string[] } | undefined)?.commentIds ?? []])].map(id => words.get(id))).filter(found => found.length);
  };

  /** A turn that begins by itself, for the owner: nobody wrote or pressed Retry. */
  const worksOn = async () => {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
  };
  for (const limit of ["messages", "files"] as const) boxIt.each(["nobody", "its author", "a colleague"])(
    `has a turn of its author's right after one that began by itself and had too many ${limit}, when %s writes meanwhile`, async writes => {
      await startFails(SAVED, limit === "files" ? 2 : 0);
      if (limit === "messages") await startFails(SECOND);
      const rest = limit === "messages" ? SECOND : SAVED, other = await colleague(), id = await idOf(rest);
      room(limit, 1);
      await atWork(worksOn, async () => {
        expect((await t.turns())[0]!.text).not.toContain(id);
        expect(await saved(t.owner), "it is still saved").toEqual([rest]);
        if (writes !== "nobody") await says(writes === "its author" ? t.owner : other, NEXT);
        await reconsiderQueuedCommentSteering(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
        room(limit);
      });
      const first = limit === "messages" ? [["turn", SAVED]] : [];
      expect(await heard(SAVED, SECOND, NEXT)).toEqual([...first, ...writes === "its author" ? [["turn", rest, NEXT]]
        : writes === "a colleague" ? [["turn", rest], ["turn", NEXT]] : [["turn", rest]]]);
      expect(await persons()).toEqual([t.owner, t.owner, ...writes === "a colleague" ? [other] : []]);
      expect(await saved(t.owner)).toEqual([]);
      // It is through.
      await newRun("succeeded", worksOn);
      await quiet();
      expect((await heard(rest)).filter(([event]) => event === "steer")).toEqual([]);
      expect((await t.runs()).at(-1)!.contextSnapshot).not.toHaveProperty("parkedInputTaken");
    }, 240_000);

  boxIt.each(["edits", "deletes"])("is as its author left it when he %s it while a turn that had no room for it is at work", async change => {
    await startFails(SAVED);
    await startFails(SECOND);
    room("messages", 1);
    await atWork(worksOn, async () => {
      room("messages");
      const { queueId, revision, entries } = await queue(t.owner), path = `/api/issues/${t.issueId}/queued-comments/${entries[0]!.comment.id}`;
      expect(entries.map(entry => entry.comment.body)).toEqual([SECOND]);
      await (change === "edits" ? board(t.owner).patch(path).send({ queueId, revision, body: LATER }) : board(t.owner).delete(path).send({ queueId, revision })).expect(200);
    });
    expect(await heard(SAVED, SECOND, LATER)).toEqual([["turn", SAVED], ...change === "edits" ? [["turn", LATER]] : []]);
    expect(await saved(t.owner)).toEqual([]);
    await newRun("succeeded", () => says(t.owner, NEXT));
    await quiet();
    expect((await brought()).at(-1), "nothing is left for his next turn").toEqual([NEXT]);
  }, 240_000);

  boxIt("has a turn of its author's after a colleague's turn that failed at work", async () => {
    await startFails(SAVED);
    const other = await colleague();
    await t.refuseNextTurn("after work");
    await newRun("failed", () => says(other, NEXT));
    await quiet();
    expect((await heard(SAVED, NEXT)).map(words => words[1])).toEqual([NEXT, SAVED]);
    expect(await brought()).toEqual([[NEXT], [SAVED]]);
    expect(await persons()).toEqual([other, t.owner]);
    expect(await saved(t.owner)).toEqual([]);
  }, 240_000);

  boxIt.each(["a colleague's Stop", "a pause", "a person's Blocked"])("waits after %s, and then opens its author's turn", async held => {
    await startFails(SAVED);
    await startFails(SECOND);
    const other = await colleague();
    room("messages", 1);
    await atWork(worksOn, async () => {
      room("messages");
      if (held === "a colleague's Stop") await pressesStop(other);
      else if (held === "a pause") await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      // After the turn's good end, and before the task is released: hold just the run's request, which is written in between.
      else await t.db.transaction(async tx => {
        const turn = (await t.runs()).at(-1)!;
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, turn.wakeupRequestId!)).for("no key update");
        await letAnswer();
        await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded");
        await board(other).patch(`/api/issues/${t.issueId}`).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the report." } }).timeout(20_000).expect(200);
      });
    });
    expect(await heard(SAVED, SECOND)).toEqual([["turn", SAVED]]);
    expect(await saved(t.owner)).toEqual([SECOND]);
    // With the end of the pause, and when somebody sets the task to go on, it follows by itself. After a Stop its author writes again.
    if (held === "a pause") await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
    else if (held === "a person's Blocked") expect((await board(other).patch(`/api/issues/${t.issueId}`).send({ status: "todo" })).status).toBe(200);
    else await says(t.owner, NEXT);
    for (let pass = 0; pass < 3; pass++) { await quiet(); await t.heartbeat.resumeDeferredExecutionReceipts({}); }
    await quiet();
    expect((await heard(SAVED, SECOND, NEXT)).map(words => words[1])).toEqual([SAVED, SECOND]);
    // The first turn names what it had taken, and doesn't show it. It is the second one's.
    expect((await brought()).at(-1)).toEqual([SECOND, ...held === "a colleague's Stop" ? [NEXT] : []]);
    expect((await t.runs()).at(-1)!.responsibleUserId).toBe(t.owner);
    expect(await saved(t.owner)).toEqual([]);
  }, 240_000);

  boxIt("keeps its place among all that its author has saved, with a file or without, before his newer one", async () => {
    await startFails(SAVED);
    await startFails(SECOND, 1);
    const other = await colleague();
    await atWork(() => says(other, "Any news?"), () => says(t.owner, NEXT));
    expect(await heard(SAVED, SECOND, NEXT)).toEqual([["turn", SAVED, SECOND, NEXT]]);
    expect((await t.turns())[1]!.text).toContain("page-0.txt");
    expect(await persons()).toEqual([other, t.owner]);
    expect(await saved(t.owner)).toEqual([]);
  }, 240_000);

  boxIt("opens a turn that stays its author's when a colleague writes meanwhile", async () => {
    await startFails(SAVED);
    const other = await colleague();
    await works(() => pressesRetry(t.owner), t.owner, () => says(other, SECOND));
    expect((await heard(SAVED, SECOND))[0]).toEqual(["turn", SAVED]);
    expect(await brought()).toEqual([[SAVED], [SECOND]]);
    expect(await persons()).toEqual([t.owner, other]);
  }, 240_000);

  boxIt.each(["a Retry", "a turn that begins by itself"])("opens its author's turn with as many files as fit when it has more than any opening takes: %s", async how => {
    await startFails(SAVED, 2);
    room("files", 1);
    await newRun("succeeded", () => how === "a Retry" ? pressesRetry(t.owner) : worksOn());
    await answered();
    const turns = await t.turns();
    // His Retry is such a turn. One that began by itself is not, and is followed by it.
    expect(turns.map(turn => turn.text!.includes(SAVED))).toEqual(how === "a Retry" ? [true] : [false, true]);
    expect(new Set(turns.at(-1)!.text!.match(/page-\d\.txt/g)).size).toBe(1);
    expect(await saved(t.owner)).toEqual([]);
  }, 180_000);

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

  boxIt.each(["message", "Retry"])("is not handed to a colleague's turn that starts with their %s, and then opens its author's own", async how => {
    await startFails(SAVED);
    const other = await colleague(), before = (await t.runs()).length;
    await works(() => how === "Retry" ? pressesRetry(other) : says(other, SECOND), other);
    // When the colleague succeeds the server starts a separate turn for the author.
    expect((await t.runs()).slice(before).map(run => [run.responsibleUserId, run.status])).toEqual([[other, "succeeded"], [t.owner, "succeeded"]]);
    expect(await given(SAVED)).not.toContain("steer");
    expect(await heard(SAVED, SECOND)).toEqual([...how === "message" ? [["turn", SECOND]] : [], ["turn", SAVED]]);
    expect(await saved(t.owner)).toEqual([]);
    // It is through: the author's next message opens a turn without it as input.
    const times = (await given(SAVED)).length;
    await works(() => says(t.owner, NEXT));
    expect((await given(SAVED)).slice(times)).not.toContain("steer");
    expect((await t.runs()).at(-1)!.contextSnapshot).not.toHaveProperty("parkedInputTaken");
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

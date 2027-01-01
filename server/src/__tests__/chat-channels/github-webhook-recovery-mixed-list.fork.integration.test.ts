import { beforeAll, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { chatActions, chatSdkState } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { chatChannelService } from "../../services/chat-channels.js";
import { createChatSdkRuntime } from "../../services/chat-sdk-runtime.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";

// GitHub lists the recent deliveries of every kind of event an app receives. The scan looks for missed comments only, so
// whatever else stands in the list must not keep it from them. Real server service, real scan, real PostgreSQL; GitHub is
// faked only at its HTTP boundary.
describeEmbeddedPostgres("chat channels: github webhook recovery from a list of mixed events", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  let gitHubHttp!: typeof globalThis.fetch;
  const { githubPreIngressRecoveryFixture, signedGitHubWebhookRequest } = createGitHubHarness(Object.create(h, {
    createService: { value: (...args: Parameters<typeof h.createService>) => { gitHubHttp = args[1]!; return h.createService(...args); } },
  }) as typeof h);
  type Context = Awaited<ReturnType<typeof githubPreIngressRecoveryFixture>>;

  /** The page GitHub answers with, newest first. Its entries have shapes the fixture's own comment row does not. */
  const answerWith = (context: Context, rows: Array<Record<string, unknown>>) =>
    context.setDeliveries(rows as unknown as Array<Context["original"]>);
  const scan = async (context: Context) => {
    await context.makeScanDue();
    await context.service.processFailedGitHubWebhookDeliveries(5, context.endpoint.id);
    return (await context.checkpoint()).value;
  };
  const listReads = (context: Context) => context.requests.filter((entry) => entry.pathname === "/app/hook/deliveries").length;
  const receipts = (context: Context) => db.select({ id: chatActions.providerActionId }).from(chatActions)
    .where(and(eq(chatActions.endpointId, context.endpoint.id), eq(chatActions.kind, "github_webhook_recovery")));

  it("asks once for the missed comment, and for nothing else in the list", async () => {
    const context = await githubPreIngressRecoveryFixture();
    try {
      const row = (id: number, secondsAgo: number, fields: Record<string, unknown>) => ({
        ...context.original, id, guid: randomUUID(), delivered_at: new Date(Date.now() - secondsAgo * 1000).toISOString(), ...fields,
      });
      const arrivedLater = randomUUID();
      answerWith(context, [
        row(91005, 14, { event: "projects_v2_item", action: "edited", repository_id: null }),
        // The second comment: its first try failed, its second got through.
        row(91004, 16, { guid: arrivedLater, redelivery: true, status_code: 200 }),
        row(91003, 18, { event: "repository_dispatch", action: "Deploy-42.production" }),
        row(0, 20, { event: "check_run", action: "completed", installation_id: 0 }),
        context.original,
        row(91001, 40, { guid: arrivedLater }),
      ]);

      expect(await scan(context)).toMatchObject({ outcome: "scanned", requested: 1 });
      expect(context.posts).toEqual([`/app/hook/deliveries/${context.deliveryId}/attempts`]);
      expect(await receipts(context)).toEqual([{ id: `github_webhook_recovery:${context.guid}` }]);

      expect(await scan(context)).toMatchObject({ outcome: "scanned", requested: 0 });
      expect(listReads(context)).toBe(2);
      expect(context.posts).toHaveLength(1);
    } finally {
      await context.service.shutdown();
    }
  });

  const at = (secondsAgo: number, rest: string) => new Date(Date.now() - secondsAgo * 1000).toISOString().replace(/\.\d{3}Z$/, rest);
  /**
   * A service with the real chat runtime takes over the fixture's database, as after a restart. Only GitHub's HTTP answers are
   * made up. The comment was written `secondsAgo`, in whole seconds as GitHub gives it. The window starts 60 seconds ago.
   */
  const takeOver = async (secondsAgo: number) => {
    const context = await githubPreIngressRecoveryFixture();
    await context.service.shutdown();
    const service = chatChannelService(db, {
      fetch: gitHubHttp, publicBaseUrl: "https://paperclip.example", runtime: createChatSdkRuntime(),
      heartbeat: { cancelRun: async () => ({ status: "cancelled" }), wakeup: h.receiptBackedWakeup(vi.fn(async () => ({ accepted: true }))) },
    });
    h.fixtureServices.add(service);
    const second = at(secondsAgo, ""), windowStart = `${at(60, "")}.250Z`, written = { created_at: `${second}Z`, updated_at: `${second}Z` };
    Object.assign(context.payload.comment, written);
    context.setCanonicalComment(written);
    const asked = [`/app/hook/deliveries/${context.deliveryId}/attempts`];
    return {
      context, second, asked,
      async check() {
        const { id, value } = await context.checkpoint();
        await db.update(chatSdkState).set({ value: { ...(value as object), floor: windowStart, nextScanAt: new Date(0).toISOString() } }).where(eq(chatSdkState.id, id));
        await service.processFailedGitHubWebhookDeliveries(5, context.endpoint.id);
        return (await context.checkpoint()).value;
      },
      /** GitHub sends the comment again, by the server's request or because a person pressed "Redeliver", and then once more. */
      async arrivesTwice() {
        for (let time = 0; time < 2; time += 1) {
          const response = await service.handleWebhook(context.endpoint.publicId, "github", signedGitHubWebhookRequest({
            delivery: context.guid, event: "issue_comment", payload: context.payload, webhookSecret: context.webhookSecret,
            url: `https://paperclip.example/api/chat-webhooks/${context.endpoint.publicId}/github`,
          }));
          expect(response.status).toBeLessThan(300);
        }
      },
      stored: () => h.readChatDeliveriesByEndpointId(context.endpoint.id),
    };
  };

  // Each row is one missed comment: how the single delivery writes the time that the list gives with nine places, when the
  // comment was written, and whether the server asks GitHub for it.
  it.each([
    ["the same places", ".876543219Z", 30, 1],
    ["fewer places", ".876Z", 30, 1],
    ["no places", "Z", 30, 1],
    ["another time", ".877Z", 30, 0],
    ["the same places, for a comment from the second in which the window starts", ".876543219Z", 60, 0],
  ])("reads a list with nanoseconds and a single delivery with %s, and always takes a later delivery", async (_form, places, secondsAgo, requested) => {
    const { context, second, asked, check, arrivesTwice, stored } = await takeOver(secondsAgo);
    const other = (id: number, delivered_at: string) => ({
      ...context.original, id, guid: randomUUID(), event: "check_run", action: "completed", delivered_at,
    });
    answerWith(context, [
      other(91003, at(20, ".456900001Z")),
      other(91002, at(20, ".45610001Z")),
      { ...context.original, delivered_at: `${second}.876543219Z` },
    ]);
    // What GitHub answers for the delivery alone.
    Object.assign(context.original, { delivered_at: `${second}${places}` });

    expect(await check()).toMatchObject({ outcome: "scanned", requested });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(context.posts).toEqual(requested ? asked : []);

    await arrivesTwice();
    await vi.waitFor(async () => expect(await context.ingress()).toMatchObject({ status: "processed" }), { timeout: 20_000 });
    expect(await stored()).toMatchObject([{ providerEventId: "github:paperclipai/paperclip:issue:91:9191" }]);
  });

  it("looks once at comments that a time keeps out, and then reaches the older one behind them", async () => {
    const { context, second, asked, check } = await takeOver(30);
    const keptOut = Array.from({ length: 5 }, (_, index) => ({ ...context.original, id: String(10_000 + index), guid: randomUUID(), delivered_at: at(20, ".123456789Z") }));
    for (const row of keptOut) context.setDetail({ ...row, delivered_at: at(20, ".124Z") }, context.payload);
    answerWith(context, [...keptOut, { ...context.original, delivered_at: `${second}.876543219Z` }]);
    Object.assign(context.original, { delivered_at: `${second}.876543219Z` });

    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 1 });
    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    expect(context.posts).toEqual(asked);
    expect(context.requests.filter((entry) => /^\/app\/hook\/deliveries\/\d+$/.test(entry.pathname))).toHaveLength(6);
  });

  it("does not store the old text of a comment that was edited since, also when a time keeps it from being asked for", async () => {
    const { context, second, check, arrivesTwice, stored } = await takeOver(60);
    Object.assign(context.original, { delivered_at: `${second}.876543219Z` });
    context.setCanonicalComment({ body: "The text as it stands now", updated_at: at(20, "Z") });

    expect(await check()).toMatchObject({ outcome: "scanned", requested: 0 });
    await arrivesTwice();
    expect(context.posts).toEqual([]);
    expect(await context.ingress()).toBeUndefined();
    expect(await stored()).toEqual([]);
  });

  it.each([0, "private-value"])("still refuses a list whose comment has the installation id %j, and says where, not what", async (installationId) => {
    const context = await githubPreIngressRecoveryFixture();
    const warn = vi.spyOn(logger, "warn");
    try {
      answerWith(context, [
        { ...context.original, id: 91002, guid: randomUUID(), delivered_at: new Date(Date.now() - 20_000).toISOString(), installation_id: installationId },
        context.original,
      ]);

      expect(await scan(context)).toMatchObject({ outcome: "scan_failed", requested: 0 });
      expect(listReads(context)).toBe(1);
      expect(context.posts).toEqual([]);
      expect(await receipts(context)).toEqual([]);
      expect(warn.mock.calls.filter(([, message]) => message === "GitHub webhook recovery deferred")).toEqual([[{
        endpointId: context.endpoint.id,
        error: "GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call deliveries; field installation_id).",
      }, "GitHub webhook recovery deferred"]]);
    } finally {
      warn.mockRestore();
      await context.service.shutdown();
    }
  });
});

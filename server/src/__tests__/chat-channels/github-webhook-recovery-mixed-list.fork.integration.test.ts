import { beforeAll, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { chatActions } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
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
  const { githubPreIngressRecoveryFixture } = createGitHubHarness(h);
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

  it("asks for the missed comment from a list whose times have nanoseconds, also when two entries share a millisecond", async () => {
    const context = await githubPreIngressRecoveryFixture();
    try {
      const at = (secondsAgo: number, rest: string) => new Date(Date.now() - secondsAgo * 1000).toISOString().replace("Z", `${rest}Z`);
      const shared = at(20, "");
      const missed = { ...context.original, delivered_at: at(30, "456789") };
      const other = (id: number, delivered_at: string) => ({
        ...context.original, id, guid: randomUUID(), event: "check_run", action: "completed", delivered_at,
      });
      answerWith(context, [
        other(91003, shared.replace("Z", "900001Z")),
        other(91002, shared.replace("Z", "10000Z")),
        missed,
      ]);
      Object.assign(context.original, { delivered_at: missed.delivered_at });

      expect(await scan(context)).toMatchObject({ outcome: "scanned", requested: 1 });
      expect(context.posts).toEqual([`/app/hook/deliveries/${context.deliveryId}/attempts`]);
    } finally {
      await context.service.shutdown();
    }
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

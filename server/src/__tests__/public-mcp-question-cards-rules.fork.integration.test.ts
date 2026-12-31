import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, issues } from "@paperclipai/db";
import { questionCardServer } from "./helpers/question-card-server.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";

describe.skipIf(!recoveryPostgresSupport.supported)("what an assistant connection says of a question card", () => {
  let p: Awaited<ReturnType<typeof questionCardServer>>;
  beforeAll(async () => { p = await questionCardServer(); }, 90_000);
  afterAll(async () => { await p?.close(); });

  it("of two confirmations for Ada only the newest waits, as in her Inbox, also once she archived it there", async () => {
    const second = randomUUID();
    await p.db.insert(agents).values({ id: second, companyId: p.companyId, name: "Another agent", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "active" });
    const taskId = await p.task(p.ada, { title: "Confirm" }), forAda = { addresseeUserId: p.adaId };
    const older = await p.confirmation(await p.agentOn(taskId), taskId, "The older one", forAda);
    await p.db.update(issues).set({ assigneeAgentId: second }).where(eq(issues.id, taskId));
    const newer = await p.confirmation(await p.agentOn(taskId, second), taskId, "The newer one", forAda);
    const inbox = async () => (await p.done(p.ada, `/api/companies/${p.companyId}/attention?view=mine`)).items.map((item: { subject: { id: string } }) => item.subject.id)
      .filter((id: string) => [older, newer].includes(id));
    const waiting = async () => (await p.read(taskId, { status: "pending" })).cards.map((card) => card.id);
    expect(await inbox()).toEqual([newer]);
    expect.soft(await waiting()).toEqual([newer]);
    expect.soft((await p.read(taskId)).cards).toMatchObject([{ id: newer, waiting: true }, { id: older, status: "pending", waiting: false }]);
    // Archived in her own Inbox, it waits all the same.
    await p.done(p.ada, `/api/companies/${p.companyId}/inbox-dismissals`, { itemKey: `attention:interaction:${newer}` });
    expect(await inbox()).toEqual([]);
    expect.soft(await waiting()).toEqual([newer]);
    // Her answer to the newer one doesn't bring the older one back.
    await p.done(p.ada, `/api/issues/${taskId}/interactions/${newer}/accept`, {});
    expect.soft(await waiting()).toEqual([]);
  }, 60_000);

  // "Skipped" is somebody's decision too, and so is the reason they gave.
  it("a card for Ada that Ben skipped is only \"resolved\": nothing of his reason or of how it ended", async () => {
    const taskId = await p.task(p.ada, { title: "Ben skips it" }), reason = `Ben's reason ${randomUUID()}`;
    const id = await p.question(await p.agentOn(taskId), taskId, "For Ada", { addresseeUserId: p.adaId });
    await p.done(p.ben, `/api/issues/${taskId}/interactions/${id}/skip`, { reason });
    const got = await p.read(taskId);
    expect.soft(got.cards).toMatchObject([{ id, status: "resolved", waiting: false, answer: null }]);
    for (const his of [reason, p.benId, "cancelled"]) expect.soft(got.text).not.toContain(his);
  }, 60_000);

  it("turned off, the general call neither finds the call nor runs it", async () => {
    const taskId = await p.task(p.ada, { title: "For the general call" }), mine = await p.question(await p.agentOn(taskId), taskId, "For Ada", { addresseeUserId: p.adaId });
    const find = async () => JSON.stringify(await p.runCall("paperclip_search_api", { query: "question cards" }));
    const run = () => p.runCall("paperclip_call_api", { operationId: p.TOOL, arguments: { companyId: p.companyId, taskId } });
    expect.soft(await find()).toContain(p.TOOL);
    expect.soft((await run()).structuredContent?.questions).toMatchObject([{ id: mine }]);
    await p.turn(false);
    try {
      expect.soft(await find()).not.toContain(p.TOOL);
      const refused = await run();
      expect.soft(refused.isError).toBe(true);
      expect.soft(JSON.stringify(refused)).not.toContain(mine);
    } finally { await p.turn(true); }
  }, 60_000);
});

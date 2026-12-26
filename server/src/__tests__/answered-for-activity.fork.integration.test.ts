// Fork suite: the activity of an answer that a person's primary agent gave for them says who answered, for whom and how, and
// names the person's message only to a reader who may open the chat it stands in. Plugins and the live event never get it.
// Black box through the real routes on a real database; the fixture says who is who.
import { eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { activityLog, issues, principalPermissionGrants } from "@paperclipai/db";
import { setPluginEventBus } from "../services/activity-log.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { NONE, touchesFixture, WHY } from "./helpers/item-touches.fork.js";

describeEmbeddedPostgres("the person's message in the activity of an answer given for them (fork)", () => {
  const ctx = useEmbeddedPostgres("answered-for-activity-");
  const { app, world, ask, turn, tried } = touchesFixture(ctx);

  it("AC1: every list of activity names the message only to who may open that chat; plugins and the live event never do; the saved rows stay whole", async () => {
    const w = await world();
    const events: Array<{ eventType: string; text: string }> = [], live: string[] = [];
    setPluginEventBus({ forPlugin: () => ({}), emit: async (event: { eventType: string }) => { events.push({ eventType: event.eventType, text: JSON.stringify(event) }); return { errors: [] }; } } as never);
    const unsubscribe = subscribeCompanyLiveEvents(w.companyId, event => { live.push(JSON.stringify(event)); });
    const card = await ask(w, "request_confirmation", { touches: NONE });
    const approval = await ask(w, "request_board_approval", { touches: NONE });
    const sp = await turn(w);
    for (const item of [card, approval]) expect(await tried(sp.http, item, { touches: NONE, touchesReason: WHY, citedMessageId: sp.said })).toEqual([200, null]);
    unsubscribe();

    const saved = await ctx.db.select({ action: activityLog.action, details: activityLog.details }).from(activityLog).where(eq(activityLog.companyId, w.companyId));
    const answers = saved.filter(row => (row.details as Record<string, unknown> | null)?.answeredForUserId === w.P && (row.details as Record<string, unknown>).originCommentId);
    expect(answers.map(row => [row.action, (row.details as Record<string, unknown>).originCommentId]).sort()).toEqual([
      ["approval.approved", sp.said], ["issue.thread_interaction_accepted", sp.said]]);

    // Both may read the list of the agents' actions, which needs a right of its own.
    await ctx.db.insert(principalPermissionGrants).values([w.P, w.K].map(principalId => ({ companyId: w.companyId, principalType: "user", principalId,
      permissionKey: "audit:view_agent_actions" }) as never));
    const lists = [`/api/issues/${card.task}/activity`, `/api/issues/${card.task}/activity?view=recent`, `/api/companies/${w.companyId}/activity`,
      `/api/companies/${w.companyId}/audit/agent-actions`, `/api/issues/${card.task}/chat-bootstrap`,
      `/api/companies/${w.companyId}/issues/chat-bootstrap?ids=${card.task}`];
    const read = async (actor: unknown) => Object.fromEntries(await Promise.all(lists.map(async list => {
      const res = await request(app(actor)).get(list);
      return [list, [res.status, res.text.includes("answeredForUserId"), res.text.includes(sp.said)]] as const;
    })));
    const shown = (id: boolean) => Object.fromEntries(lists.map(list => [list, [200, true, id]]));
    expect(await read(w.asP)).toEqual(shown(true));
    // K is an owner here, so that every list opens to them; the chat does not.
    const admin = { ...w.asK, memberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] };
    expect((await request(app(admin)).get(`/api/issues/${w.chat}`)).status).toBe(404);
    expect(await read(admin)).toEqual(shown(false));
    // The rest of the row is there: who answered, for whom.
    const [row] = (await request(app(admin)).get(`/api/issues/${card.task}/activity`)).body.filter((one: { action: string }) => one.action === "issue.thread_interaction_accepted");
    expect(row.details).toMatchObject({ answeredForUserId: w.P, ownerAudienceReason: "addressee", resolverAuthorizationReason: "allow_owner_primary_agent" });
    expect(row.details).not.toHaveProperty("originCommentId");
    // Once the chat is open to the company, K reads the words there anyway.
    await ctx.db.update(issues).set({ visibility: "open" }).where(eq(issues.id, w.chat));
    expect(await read(admin)).toEqual(shown(true));

    const audit = await buildHostServices(ctx.db, "plugin-record-id", "paperclip.audit", { forPlugin: () => ({ emit: async () => ({ errors: [] }) }) } as never)
      .authorization.searchAudit({ companyId: w.companyId } as never);
    expect([JSON.stringify(audit).includes("answeredForUserId"), JSON.stringify(audit).includes(sp.said)]).toEqual([true, false]);
    const decided = events.filter(({ eventType }) => eventType === "approval.decided");
    expect(decided.length).toBeGreaterThan(0);
    expect([decided.some(({ text }) => text.includes("answeredForUserId")), events.some(({ text }) => text.includes(sp.said))]).toEqual([true, false]);
    expect([live.some(text => text.includes("answeredForUserId")), live.some(text => text.includes("originCommentId"))]).toEqual([true, false]);
  }, 90_000);
});

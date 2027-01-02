import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { beforeAll, expect, it } from "vitest";
import { chatDeliveries, chatEndpoints, chatGitHubConfigurations, companyMemberships, issues } from "@paperclipai/db";
import type { RoutineStartActivity, RoutineStartList } from "@paperclipai/shared";
import { errorHandler } from "../../middleware/index.js";
import { routineStartRoutes } from "../../routes/routine-starts.js";
import { ensureHumanRoleDefaultGrants } from "../../services/principal-access-compatibility.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// GitHub review connections in the list of what starts by itself. Signed GitHub events go through the connection's real
// webhook entry point into a real PostgreSQL, and people read the real routes. GitHub is faked only at its HTTP boundary.
const REPOSITORY = { id: 97531, full_name: "paperclipai/paperclip", name: "paperclip", owner: { id: 1357, login: "paperclipai" } };
const NOTHING = { new_task: 0, added: 0, skipped: 0, could_not_start: 0, rejected: 0 };

describeEmbeddedPostgres("GitHub review connections in the list of what starts by itself", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const reviews = createGitHubReviewHarness(h, gh);

  async function fixture() {
    const f = await reviews.reviewBotFixture();
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: saved.revision, configuration: { ...saved.configuration, toolsEnabled: true,
      defaults: { ...saved.configuration.defaults, invocation: "linked_authors", events: ["opened", "synchronize", "mention"] } } }, "owner-user");
    f.setSupplementalProviderFetch(async (input) => {
      const { pathname } = new URL(String(input));
      return pathname.endsWith("/check-runs") ? Response.json({ id: 1, html_url: "https://github.example/checks/1", check_runs: [] }) : undefined;
    });
    const deliver = async (action: string, number: number, head: string, more: Record<string, unknown> = {}) => {
      const response = await f.service.handleWebhook(f.endpoint.publicId, "github", gh.signedGitHubWebhookRequest({
        event: "pull_request", delivery: randomUUID(), webhookSecret: f.webhookSecret,
        payload: { action, installation: { id: 2468 }, repository: REPOSITORY, sender: { id: 42, login: "octocat" },
          pull_request: { number, title: `Change ${number}`, body: "", draft: false, base: { sha: "a".repeat(40), ref: "master" },
            head: { sha: head.repeat(40), ref: `change/${number}`, repo: { full_name: REPOSITORY.full_name } }, user: { id: 42, login: "octocat", type: "User" }, labels: [], ...more } } }));
      expect(response.status).toBeLessThan(300);
    };
    /** Every delivery so far has its task, or was left out by the rules. The agent's start may still be waiting. */
    const settled = (deliveries: number) => expect.poll(async () => (await f.service.processPendingDeliveries(), await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id)))
      .filter((row) => row.state === "filtered" || row.conversationId).length, { timeout: 45_000, interval: 250 }).toBe(deliveries);
    const reader = async (membershipRole: string | null) => {
      const userId = `person-${randomUUID()}`;
      if (membershipRole) {
        await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userId, membershipRole, status: "active" });
        await ensureHumanRoleDefaultGrants(db, { companyId: f.companyId, principalId: userId, membershipRole, grantedByUserId: null });
      }
      const app = express();
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, isInstanceAdmin: false, companyIds: membershipRole ? [f.companyId] : [],
          memberships: membershipRole ? [{ companyId: f.companyId, membershipRole, status: "active" }] : [] } as never;
        next();
      });
      app.use("/api", routineStartRoutes(db));
      app.use(errorHandler);
      const get = (path: string) => request(app).get(`/api/companies/${f.companyId}/routine-starts${path}${path.includes("?") ? "&" : "?"}timeZone=UTC`);
      return { get, row: async () => ((await get("").expect(200)).body as RoutineStartList).rows.find((row) => row.kind === "github_review"),
        activity: async (query = "") => (await get(`/${f.endpoint.id}/activity${query}`).expect(200)).body as RoutineStartActivity };
    };
    return { ...f, deliver, settled, reader };
  }

  it("shows the connection with its rules, and each event with what became of it", async () => {
    const f = await fixture();
    await f.deliver("opened", 7, "b");
    await f.settled(1);
    await f.deliver("synchronize", 7, "c");
    await f.settled(2);
    await f.deliver("opened", 8, "d", { draft: true });
    await f.deliver("reopened", 7, "c");
    await f.settled(4);

    const owner = await f.reader("owner");
    const row = (await owner.row())!;
    expect(row).toMatchObject({ id: f.endpoint.id, agent: { id: f.assignedAgentId }, canChange: true });
    expect(row.starts).toEqual([expect.objectContaining({ id: f.endpoint.id, kind: "event", sender: "GitHub", enabled: true, canChange: true, schedule: null,
      github: { events: ["opened", "synchronize"], repositories: ["paperclipai/paperclip"] }, last: { at: expect.any(String), result: "skipped" } })]);
    // The reopened event is none that the rules take, so it is no skipped start.
    expect(row.starts[0]!.days.at(-1)!.counts).toEqual({ ...NOTHING, new_task: 1, added: 1, skipped: 1 });
    const { items, rejected } = await owner.activity();
    expect(rejected).toBeNull();
    expect(items.map((item) => [item.result, item.reason])).toEqual([["skipped", "draft"], ["added", null], ["new_task", null]]);
    expect(items[0]!.task).toBeNull();
    expect(items[1]!.task!.id).toBe(items[2]!.task!.id);
    const first = await owner.activity("?limit=2");
    expect(first.items).toEqual(items.slice(0, 2));
    expect((await owner.activity(`?limit=2&cursor=${encodeURIComponent(first.nextCursor!)}`))).toMatchObject({ items: items.slice(2), nextCursor: null });
  }, 90_000);

  it("shows nothing of a review task to somebody who can't open it, and says who may change the connection", async () => {
    const f = await fixture();
    await f.deliver("opened", 9, "e");
    await f.settled(1);
    const [task] = await db.update(issues).set({ visibility: "private" }).where(eq(issues.companyId, f.companyId)).returning();
    expect(task).toBeDefined();
    const operator = await f.reader("operator");
    const row = (await operator.row())!;
    expect(row).toMatchObject({ canChange: true, starts: [{ canChange: true, last: null }] });
    expect(row.starts[0]!.days.at(-1)!.counts).toEqual(NOTHING);
    expect((await operator.activity()).items).toEqual([]);
    expect(await (await f.reader("viewer")).row()).toMatchObject({ canChange: false, starts: [{ canChange: false }] });
    const outsider = await f.reader(null);
    await outsider.get("").expect(403);
    await outsider.get(`/${f.endpoint.id}/activity`).expect(403);
  }, 90_000);

  it("is off while its reviews are paused or the connection is, and is no start when it only answers mentions", async () => {
    const f = await fixture();
    const owner = await f.reader("owner");
    const configure = async (change: (configuration: any) => unknown) => {
      const [saved] = await db.select().from(chatGitHubConfigurations).where(eq(chatGitHubConfigurations.endpointId, f.endpoint.id));
      await db.update(chatGitHubConfigurations).set({ configuration: change(saved!.configuration) as never }).where(eq(chatGitHubConfigurations.endpointId, f.endpoint.id));
    };
    await configure((configuration) => ({ ...configuration, reviewsPausedAt: new Date().toISOString() }));
    expect((await owner.row())!.starts[0]).toMatchObject({ enabled: false });
    await configure(({ reviewsPausedAt: _, ...configuration }) => configuration);
    expect((await owner.row())!.starts[0]).toMatchObject({ enabled: true });
    await db.update(chatEndpoints).set({ status: "paused" }).where(eq(chatEndpoints.id, f.endpoint.id));
    expect(await owner.row()).toMatchObject({ status: "paused", starts: [{ enabled: false }] });
    await configure((configuration) => ({ ...configuration, defaults: { ...configuration.defaults, invocation: "mentions_only" } }));
    expect(await owner.row()).toBeUndefined();
    await owner.get(`/${f.endpoint.id}/activity`).expect(404);
  }, 90_000);
});

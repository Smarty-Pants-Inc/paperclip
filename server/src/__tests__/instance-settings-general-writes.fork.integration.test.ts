// test-budget:allow-standalone-db: two connections stand for two server processes that write the one settings row.
import { randomUUID } from "node:crypto";
import { agents, companies, createDb, instanceSettings, issueComments, issues } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { feedbackService } from "../services/feedback.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("general settings written by two server processes at once", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let first: ReturnType<typeof createDb>, second: ReturnType<typeof createDb>, observer: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase(`general-settings-${randomUUID()}`);
    [first, second, observer] = [createDb(database.connectionString), createDb(database.connectionString), createDb(database.connectionString)];
  });
  afterAll(async () => { await database?.cleanup(); });

  /** Another transaction holds the row until both writes wait for it, so they overlap every time. */
  async function overlap(start: () => Promise<unknown>[]) {
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; });
    const holder = observer.transaction(async tx => {
      await tx.select().from(instanceSettings).for("update");
      held();
      await released;
    });
    await holding;
    const writes = Promise.all(start());
    try {
      await vi.waitFor(async () => {
        const [row] = await observer.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock'`);
        expect(row!.waiting).toBe(2);
      }, { timeout: 20_000, interval: 25 });
    } finally { release(); }
    await holder;
    await writes;
    return (await instanceSettingsService(observer).getReadOnly())!.general;
  }

  it("keeps both changes of two saves", async () => {
    await instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: false, feedbackDataSharingPreference: "prompt" });
    expect(await overlap(() => [
      instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: true }),
      instanceSettingsService(second).updateGeneral({ feedbackDataSharingPreference: "not_allowed" }),
    ])).toMatchObject({ censorUsernameInLogs: true, feedbackDataSharingPreference: "not_allowed" });
  });

  it("keeps a setting that is saved while a person's first feedback vote stores their sharing answer", async () => {
    const [companyId, agentId, issueId, commentId] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    await first.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "GSW", requireBoardApprovalForNewAgents: false });
    await first.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "active", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await first.insert(issues).values({ id: issueId, companyId, title: "Vote", status: "todo", priority: "medium", createdByUserId: "user-1" });
    await first.insert(issueComments).values({ id: commentId, companyId, issueId, authorAgentId: agentId, body: "Update" });
    await instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: false, feedbackDataSharingPreference: "prompt" });
    expect(await overlap(() => [
      instanceSettingsService(first).updateGeneral({ censorUsernameInLogs: true }),
      feedbackService(second).saveIssueVote({ issueId, targetType: "issue_comment", targetId: commentId, vote: "up", authorUserId: "user-1" }),
    ])).toMatchObject({ censorUsernameInLogs: true, feedbackDataSharingPreference: "not_allowed" });
  });
});

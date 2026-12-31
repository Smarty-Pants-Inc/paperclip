// test-budget:allow-standalone-db: count cursor reads on a real runner search under enforced task and channel privacy.
import { randomUUID } from "node:crypto";
import { expect, it, vi } from "vitest";
import { agents, channelAccessMembers, channels, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueAccessGrants, issues, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

it("pages only visible matches past multilingual tasks without returning every non-ASCII candidate", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("visible-pages-");
  const db = createDb(postgres.connectionString);
  vi.stubEnv("PAPERCLIP_ISSUE_PRIVACY_MODE", "enforce");
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const member = randomUUID(), denied = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Search", issuePrefix: "SEARCH" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "active", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Root", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: { issueId } });
    await db.$client`update issues set execution_run_id = ${runId} where id = ${issueId}`;
    await db.insert(channels).values([{ companyId, id: member, path: "inside", visibility: "private" },
      { companyId, id: denied, path: "outside", visibility: "private" }]);
    await db.insert(channelAccessMembers).values({ companyId, channelId: member, subjectType: "agent", subjectId: agentId });
    const ids = Array.from({ length: 104 }, () => randomUUID()).sort();
    await db.insert(issues).values(ids.map<typeof issues.$inferInsert>((id, i) => {
      const channelId = i === 99 ? member : i === 100 ? denied : null;
      const privateTask = Boolean(channelId) || i === 97 || i === 98;
      return { id, companyId, status: "done", title: i < 96 ? "日本語 — other" : "Résumé",
        description: i === 96 ? "Kİ" : i === 101 ? "🌍".repeat(1199) + "KI" : i > 96 ? "KI" : null,
        hiddenAt: i === 102 ? new Date() : null, scope: channelId ? "channel" : "board", channelId,
        visibility: privateTask ? "private" : "open", privacyRootIssueId: privateTask ? id : null };
    }));
    await db.insert(issueAccessGrants).values({ issueId: ids[98]!, subjectType: "agent", subjectId: agentId, source: "explicit" });
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    let pages = 0;
    db.$client.options.debug = (_, query) => {
      if (query.includes('from "issues"') && query.includes('order by "issues"."id" asc limit')) pages++;
    };
    const search = (args: Record<string, unknown>) => authority.execute({ tool: "search_tasks", callId: randomUUID(),
      arguments: { query: "ki", limit: 2, ...args } }) as Promise<{ tasks: { id: string }[]; hasMore: boolean; nextCursor: string | null }>;
    const first = await search({});
    expect(first.tasks.map(t => t.id)).toEqual([ids[96], ids[98]]);
    expect(first).toMatchObject({ hasMore: true, nextCursor: ids[98] });
    const last = await search({ cursor: first.nextCursor });
    expect(last.tasks.map(t => t.id)).toEqual([ids[99], ids[103]]);
    expect(last).toMatchObject({ hasMore: false, nextCursor: null });
    const pageCount = pages;
    expect((await search({ channel: "outside" })).tasks).toEqual([]);
    expect((await search({ channel: "inside" })).tasks.map(t => t.id)).toEqual([ids[99]]);
    expect((await search({ query: "résumé", limit: 10 })).tasks.map(t => t.id)).toEqual([96, 98, 99, 101, 103].map(i => ids[i]));
    expect(pageCount).toBe(2);
  } finally {
    vi.unstubAllEnvs();
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

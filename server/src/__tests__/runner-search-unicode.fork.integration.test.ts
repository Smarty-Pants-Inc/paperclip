import { randomUUID } from "node:crypto";
import { expect, it, vi } from "vitest";
import {
  agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { issueReadSqlCondition } from "../services/authorization.js";
import { issueService } from "../services/issues.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

type SearchPage = {
  tasks: { id: string }[];
  returnedCount: number;
  hasMore: boolean;
  nextCursor: string | null;
};

it("keeps literal search pages and preview boundaries without fetching unrelated multilingual tasks", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("search-unicode-");
  const db = createDb(postgres.connectionString);
  vi.stubEnv("PAPERCLIP_ISSUE_PRIVACY_MODE", "enforce");
  try {
    const companyId = randomUUID(), other = randomUUID(), agentId = randomUUID();
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values([
      { id: companyId, name: "Search", issuePrefix: "FIND" },
      { id: other, name: "Other", issuePrefix: "ELSE" },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "active", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Root", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: { issueId } });
    await db.$client`update issues set execution_run_id = ${runId} where id = ${issueId}`;

    const id = (i: number) => `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`;
    const task = (i: number, title: string, description: string | null = null) =>
      ({ id: id(i), companyId, status: "done", title, description });
    await db.insert(issues).values([
      task(1, "Kİwi"),
      // More nonmatches than the runner's minimum batch, between two visible results.
      ...Array.from({ length: 35 }, (_, i) => task(i + 2, "日本語 — elsewhere")),
      { ...task(37, "KI withheld"), visibility: "private", privacyRootIssueId: id(37) },
      { ...task(38, "KI withheld"), companyId: other },
      task(39, "Kıwı Straße ΟΣ"),
      task(40, "中文", "KIwi"),
      task(41, "café", "مرحبا %_\\"),
      task(42, "cafe\u0301", "東京"),
      { ...task(43, "joined", "words"), identifier: "FIND-43" },
      // The byte preview cuts the final emoji mid-sequence, after code point 1200.
      task(44, "edge", "🌍".repeat(1198) + "Kİ" + "🌍🌍tail"),
      task(45, "cut", "🌍".repeat(1199) + "KI"),
      task(46, "last", "ki"),
      { ...task(47, "KI withheld"), visibility: "private", privacyRootIssueId: id(47) },
    ]);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const check = async (query: string, ...expected: number[]) => {
      let cursor: string | undefined;
      for (let i = 0; i === 0 || i < expected.length; i += 2) {
        const page = await authority.execute({ tool: "search_tasks", callId: randomUUID(),
          arguments: { query, limit: 2, ...(cursor ? { cursor } : {}) } }) as SearchPage;
        const ids = expected.slice(i, i + 2).map(id);
        const more = i + 2 < expected.length;
        expect(page.tasks.map(row => row.id), query).toEqual(ids);
        expect(page, query).toMatchObject({
          returnedCount: ids.length, hasMore: more, nextCursor: more ? ids.at(-1) : null,
        });
        cursor = page.nextCursor ?? undefined;
      }
    };
    await check("KI", 1, 40, 44, 46);
    await check("Ki", 1, 40, 44, 46);
    await check("kiwi", 40); // İ lowercases to i plus a combining dot, not just i.
    await check("İ", 1, 44);
    await check("ı", 39);
    await check("ß", 39);
    await check("strasse");
    await check("ος", 39);
    await check("οσ");
    await check("CAFÉ", 41);
    await check("cafe\u0301", 42);
    await check("中文", 40);
    await check("🌍", 44, 45);
    await check("مرحبا", 41);
    for (const literal of ["%", "_", "\\"]) await check(literal, 41);
    await check("FIND-43 joined words", 43);
    await check("null edge", 44);
    await check("tail");
    await check("\uFFFD");
    await check("withheld");

    // Check the actual database candidates, not just the runner's filtered reply.
    const readCondition = await issueReadSqlCondition(db, { type: "agent", companyId, agentId, runId });
    const rows = await issueService(db).listNativeSearchBatch(companyId, {
      readCondition, includeChannelScope: false, statuses: [], afterId: null, query: "ki", limit: 32,
    });
    expect(rows.map(row => row.id)).toEqual([1, 40, 44, 46].map(id));
  } finally {
    vi.unstubAllEnvs();
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

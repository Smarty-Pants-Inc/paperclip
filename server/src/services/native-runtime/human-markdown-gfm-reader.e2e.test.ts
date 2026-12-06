import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { readCurrentWakeComments, resolveCurrentWakeCommentsBinding } from "./current-wake-comments.js";

// Exercise the actual persisted-comment reader, not an alternate Markdown renderer.
// GFM may consume syntax differently from CommonMark or synthesize unpositioned
// autolinks. Neither may expose previously protected code/resource escapes.
it("keeps CommonMark literal ranges through GFM tables, generated autolinks and nested images", async () => {
  const temporary = await startEmbeddedPostgresTestDatabase("human-markdown-gfm-reader-");
  const db = createDb(temporary.connectionString);
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const cases = [
    ["`\n| a | b |\n| - | - |\n| \\* | ` |", "`\n| a | b |\n| - | - |\n| \\* | ` |"],
    ["www.a.b/c\\*d[ | ](/a\\*b \"c\\*d\")", "www.a.b/c\\*d[ | ](/a\\*b \"c\\*d\")"],
    ["www.a.b/c\\*d``](/a\\*b \"c\\*d\") | ``", "www.a.b/c\\*d``](/a\\*b \"c\\*d\") | ``"],
    ['![outer ![image \\*label\\*](http://a.b/c\\)d "a\\\"b")](/a\\*b "c\\*d")',
      '![outer ![image *label*](http://a.b/c\\)d "a\\\"b")](/a\\*b "c\\*d")'],
    ["| a | b |\n| - | - |\n<i>\\*\n\n\\#\n\n</i>", "| a | b |\n| - | - |\n<i>\\*\n\n\\#\n\n</i>"],
    ["ordinary \\*outside\\*", "ordinary *outside*"],
  ];
  const stored = cases.map(([input]) => input).join("\n\n");
  const expected = cases.map(([,output]) => output).join("\n\n");
  try {
    await db.insert(companies).values({ id: companyId, name: "Markdown GFM reader", issuePrefix: "MGF" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "running", adapterType: "paperclip_runner" });
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Preserve literal ranges", identifier: "MGF-1",
      status: "in_progress", workMode: "standard", issueNumber: 1, assigneeAgentId: agentId }).returning();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board", bodyFormat: "board_markdown", body: stored }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", contextSnapshot: {
        issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id],
      } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const wake = await buildPaperclipWakePayload({ db, companyId, issueSummary: issue,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentIds: [comment.id] }, retainFullCommentBodies: true });
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, paperclipWake: {
      ...wake, externalChatProvider: "slack", checkedOutByHarness: true, fallbackFetchNeeded: true,
    } } }).where(eq(heartbeatRuns.id, runId));
    const binding = await resolveCurrentWakeCommentsBinding(db, { companyId, issueId, runId, agentId });
    expect(binding).not.toBeNull();
    const page = await readCurrentWakeComments(db, binding!, {});
    const saved = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, comment.id));
    const artifactDir = process.env.PAPERCLIP_TEST_ARTIFACT_DIR;
    if (artifactDir) {
      await mkdir(artifactDir, { recursive: true });
      await writeFile(join(artifactDir, "gfm-agent-input.json"), JSON.stringify({ cases, stored, expected, page, saved }, null, 2));
    }
    expect(page.comments).toMatchObject([{ bodyChunk: expected, bodyComplete: true }]);
    expect(saved).toEqual([{ body: stored }]);
  } finally {
    await db.$client.end({ timeout: 0 });
    await temporary.cleanup();
  }
}, 120_000);

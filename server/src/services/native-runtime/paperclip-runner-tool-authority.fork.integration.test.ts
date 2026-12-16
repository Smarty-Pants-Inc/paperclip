// Fork guard: upstream's "advertises only real bindings and reads
// the bound task" ends with the chat-attachment read scope refusal, but it now stops earlier,
// at its assertion for the unbound current-wake reader, which the fork gives its own named
// refusal. That last assertion is kept here, unchanged, on the same real database rows.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { READ_CHAT_ATTACHMENT_TOOL_NAME } from "./chat-attachment-read.js";

describe("PaperclipRunnerToolAuthority without a run scope", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const issueId = randomUUID();
  const runId = randomUUID();

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("paperclip-runner-tools-fork-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Runner tools", issuePrefix: "RNT", issueCounter: 1 });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Runner agent", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: {}, status: "active",
    });
    await db.insert(issues).values({
      id: issueId, companyId, issueNumber: 1, identifier: "RNT-1", title: "Exercise real runner tools",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  it("refuses a chat-attachment read", async () => {
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    await expect(
      authority.execute({
        tool: READ_CHAT_ATTACHMENT_TOOL_NAME,
        callId: "attachment-read-without-run-scope",
        arguments: { sourceCommentId: randomUUID(), attachmentId: randomUUID() },
      }),
    ).rejects.toThrow("paperclip_runner_chat_attachment_read_scope_unavailable");
  });
});

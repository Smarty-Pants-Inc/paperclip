// Fork guard: upstream's "advertises only real bindings and reads
// the bound task" ends with the chat-attachment read scope refusal, but it now stops earlier,
// at its assertion for the unbound current-wake reader, which the fork gives its own named
// refusal. That last assertion is kept here, unchanged, on the same real database rows.
// The fork's refusal for the unbound reader is checked here too, on real rows, for the two
// turns that have no binding: an ordinary task run, and an external-chat turn whose message
// came in full in the wake.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { READ_CHAT_ATTACHMENT_TOOL_NAME } from "./chat-attachment-read.js";
import {
  READ_CURRENT_WAKE_COMMENTS_TOOL_NAME,
  resolveCurrentWakeCommentsBinding,
} from "./current-wake-comments.js";

const UNBOUND_READER_REFUSAL =
  "paperclip_runner_current_wake_comments_unavailable: This turn has no bound external-chat comments. Use the current request or get_task_history for the conversation.";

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

  it("refuses the current-wake reader in an ordinary task run, saying why and what to use", async () => {
    const binding = await resolveCurrentWakeCommentsBinding(db, { companyId, agentId, issueId, runId });
    expect(binding).toBeNull();
    const authority = new PaperclipRunnerToolAuthority(db, {
      companyId, agentId, issueId, runId, currentWakeComments: binding ?? undefined,
    });
    await expect(
      authority.execute({ tool: READ_CURRENT_WAKE_COMMENTS_TOOL_NAME, callId: "ordinary-run-read", arguments: {} }),
    ).rejects.toThrow(UNBOUND_READER_REFUSAL);
  });

  it("refuses the current-wake reader in an external-chat turn whose message came in full", async () => {
    const chatIssueId = randomUUID();
    const chatRunId = randomUUID();
    await db.insert(issues).values({
      id: chatIssueId, companyId, issueNumber: 2, identifier: "RNT-2", title: "External chat",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId,
    });
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId: chatIssueId, authorType: "user", authorUserId: "local-board", body: "One complete request",
    }).returning();
    await db.insert(heartbeatRuns).values({
      id: chatRunId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: chatIssueId,
      invocationSource: "assignment", triggerDetail: "system",
      contextSnapshot: {
        issueId: chatIssueId,
        taskId: chatIssueId,
        paperclipWake: {
          reason: "External chat message received",
          externalChatProvider: "slack",
          checkedOutByHarness: true,
          fallbackFetchNeeded: false,
          commentIds: [comment!.id],
          latestCommentId: comment!.id,
          commentWindow: { requestedCount: 1, includedCount: 1, missingCount: 0 },
        },
      },
    });
    await db.update(issues).set({
      executionRunId: chatRunId, executionAgentNameKey: "runner-agent", executionLockedAt: new Date(),
    }).where(eq(issues.id, chatIssueId));

    const scope = { companyId, agentId, issueId: chatIssueId, runId: chatRunId };
    const binding = await resolveCurrentWakeCommentsBinding(db, scope);
    expect(binding).toBeNull();
    const authority = new PaperclipRunnerToolAuthority(db, { ...scope, currentWakeComments: binding ?? undefined });
    await expect(
      authority.execute({ tool: READ_CURRENT_WAKE_COMMENTS_TOOL_NAME, callId: "inline-chat-read", arguments: {} }),
    ).rejects.toThrow(UNBOUND_READER_REFUSAL);
  });
});

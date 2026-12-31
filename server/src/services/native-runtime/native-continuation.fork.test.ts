import { expect, it } from "vitest";
import { selectPaperclipPromptSections } from "@paperclipai/adapter-utils/server-utils";
import { buildNativeContinuationPrompt } from "./native-continuation.js";
import { REFUSED_AGENT_FILES_NOTICE } from "../agent-instruction-working-copies.js";

const message = (id: string, body: string) => ({
  id, body, authorType: "user", authorId: "user-1", createdByRunId: null,
  createdAt: "2026-11-24T00:00:00.000Z", updatedAt: "2026-11-24T00:00:00.000Z", deleted: false, sourceTrust: null,
});

const prompt = (messages: ReturnType<typeof message>[], extraWake: Record<string, unknown> = {}) => buildNativeContinuationPrompt({
  previousRunId: "run-1",
  issue: { title: "Task", description: null },
  previousIssue: { title: "Task", description: null },
  wakePayload: {
    ...extraWake,
    reason: "issue_commented", issue: { id: "issue-1" }, commentIds: [], comments: [],
    commentWindow: { requestedCount: 0, includedCount: 0, missingCount: 0 }, fallbackFetchNeeded: false,
    executionContinuation: {
      version: 1, companyId: "company-1", issueId: "issue-1", objective: "Continue",
      trigger: { reason: "issue_commented", interactionId: null, sourceRunId: null },
      originCommentIds: [], messages, resumeDelta: { baseRunId: "run-1", messages },
      interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null },
    },
  },
});

// The turn after this agent's own change to its agent files was refused and put back is told so once. A resumed
// session takes the full framing, whose wake section carries the notice; the compact delta would drop it.
it("delivers the one-time agent-files notice through the full framing of a resumed turn", () => {
  const messages = [message("m-1", "Please add the audit trail.")];
  expect(prompt(messages)).not.toBeNull();
  expect(prompt(messages, { agentFilesNotice: REFUSED_AGENT_FILES_NOTICE })).toBeNull();
  const { wakePrompt } = selectPaperclipPromptSections({
    paperclipWake: { reason: "issue_commented", issue: { id: "issue-1" }, agentFilesNotice: REFUSED_AGENT_FILES_NOTICE },
  }, { resumedSession: true, nativeWakeReaderAvailable: true });
  expect(wakePrompt).toContain(REFUSED_AGENT_FILES_NOTICE);
});

it("takes the full framing for other agents' answers that waited out a refusal", () => {
  const messages = [message("m-1", "Go on with the current report.")];
  expect(prompt(messages, { savedInteractionIds: [] })).not.toBeNull();
  expect(prompt(messages, { savedInteractionIds: ["card-1"] })).toBeNull();
});

import { describe, expect, it } from "vitest";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
// Import unchanged Runner source at runtime, without pulling its source tree
// into the server's rootDir. Types come from the existing public facade.
const { executeNativeSession } = await import(new URL("../../../../packages/paperclip-runner/src/native-session-runtime.ts", import.meta.url).href) as Pick<typeof import("../../vendor/paperclip-runner/index.js"), "executeNativeSession">;
const { nativeTaskConstraints } = await import(new URL("../../../../packages/paperclip-runner/src/backends/runtime-context.ts", import.meta.url).href) as { nativeTaskConstraints: (input: ReturnType<typeof parseNativeExecutionInput>) => string[] };
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { renderFirstTurnQueuedInput } from "./first-turn-queued-input.js";
import { shouldWakeAssigneeForIssueComment } from "../issue-comment-wakeup.js";
import { buildQueuedCommentQueueSnapshot } from "../issue-queued-comment-queue.js";
import { renderNativeRunnerStagedAttachmentPrompt } from "./native-runner-file-handoff.js";
import { nativeQueuedTurnUpperBound, assertNativeQueuedTurnBound, nativeQueuedTurnCompositionMeasured, observeNativeTurnBudgetSession, guardNativeTurnCommands, assertNativeTurnCommandBound, commandEnvelopeBytes, NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND } from "./native-turn-budget.js";
import type { ExecutionContinuationEnvelope, AskUserQuestionsInteraction } from "@paperclipai/shared";

import { formatDurableQuestionResponseSummary } from "../question-response-delivery.js";
import { nativeCompletionSource, buildNativeCompletionContract } from "./completion-contracts.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { assertNativeFreshFallbackCoverage, buildNativeExecutionInput } from "./native-execution-input.js";
import { decideNativeContinuation } from "./continued-session.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { buildNativeModelEnvelope, canonicalNativeRuntimeContextDigest, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

describe("LCA-05 explicit native work mode", () => {
  it.each(["standard", "planning", "ask", "skill_test"])("title and description cannot override %s mode", (workMode) => {
    for (const text of ["Inspect files", "Making a plan", "Create a report", "Research proposal", "Implement now; no plan needed"]) {
      const input = buildNativeExecutionInput({
        companyId: "10000000-0000-4000-8000-000000000001",
        runId: "50000000-0000-4000-8000-000000000005",
        agentId: "30000000-0000-4000-8000-000000000003",
        issue: { id: "20000000-0000-4000-8000-000000000002", identifier: "MODE-1", title: text, description: text, workMode },
        taskPrompt: text,
        workspace: { id: "50000000-0000-4000-8000-000000000005", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: null,
        provider: "codex",
        codexReasoningEffort: "high",
        codexWebSearch: "disabled",
        planningContext: workMode === "planning" ? { documentId: null, baseRevisionId: null, baseRevisionNumber: 0, markdown: "", sha256: "a".repeat(64), reviewContext: {} } : null,
        completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1", contract: { revision: "1", objective: "Deliver the requested work", criteria: [{ id: "output", requirement: "Deliver the requested work" }] } },
        runtimeContext: nativeRuntimeContextFixture(),
      });
      expect(input.task.workMode).toBe(workMode);
      expect(input.provider).toMatchObject({ kind: "codex", reasoningEffort: "high", webSearch: "disabled" });
      expect(input.executionMode).toBe(workMode === "planning" ? "plan" : "default");
      expect(input.task.title).toBe(text);
    }
  });

  it.each(["standard", "planning", "ask"] as const)("preserves Cursor Cloud %s intent independently of its native harness mode", workMode => {
    const planningContext = workMode === "planning" ? { documentId: "plan-document", baseRevisionId: "plan-revision-3", baseRevisionNumber: 3,
      markdown: "# Pinned canonical plan", sha256: "a".repeat(64), reviewContext: { feedback: "Keep the requested scope" } } : null;
    const input = buildNativeExecutionInput({
      companyId: "10000000-0000-4000-8000-000000000001", runId: "50000000-0000-4000-8000-000000000005", agentId: "30000000-0000-4000-8000-000000000003",
      issue: { id: "20000000-0000-4000-8000-000000000002", identifier: "MODE-1", title: "Create the requested result", description: null, workMode },
      taskPrompt: "Follow the task's actual work mode.",
      workspace: { id: "50000000-0000-4000-8000-000000000005", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: null,
      provider: "cursor_cloud", model: "explicit-cloud-model", cursorCloud: { schema: "paperclip.cursor-cloud.config.v1", repos: [{ url: "https://github.com/example/fixture" }] },
      planningContext,
      completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Deliver the requested work", criteria: [{ id: "output", requirement: "Deliver the requested work" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    expect(input).toMatchObject({ task: { workMode }, executionMode: workMode === "planning" ? "plan" : "default", planningContext });
    expect(buildNativeModelEnvelope(input)).toMatchObject({ task: { workMode }, executionMode: workMode === "planning" ? "plan" : "default", planningContext });
  });
});

describe("native execution input external-chat framing", () => {
  it.each([false, true])(
    "projects the authoritative selected answer into an attested native chat prompt (resumed: %s)",
    (resumedSession) => {
      const interactionId = "80000000-0000-4000-8000-000000000008";
      const sourceRunId = "90000000-0000-4000-8000-000000000009";
      const wakePayload = {
        reason: "issue_commented",
        externalChatProvider: "telegram",
        externalChatExecutionBound: true,
        interactionId,
        sourceRunId,
        interactionKind: "ask_user_questions",
        interactionStatus: "answered",
        externalInteractionContinuation: true,
        issue: {
          id: "20000000-0000-4000-8000-000000000002",
          workMode: "standard",
          status: "in_review",
        },
        externalChatQuestionResponse: {
          schema: "paperclip.external_chat_question_response.v1",
          interactionId,
          sourceRunId,
          responseDeliveryId: "10000000-0000-4000-8000-000000000011",
          sourceCommentId: "10000000-0000-4000-8000-000000000012",
          endpointId: "10000000-0000-4000-8000-000000000013",
          conversationId: "10000000-0000-4000-8000-000000000014",
          bindingSha256: "a".repeat(64),
        },
        commentIds: ["10000000-0000-4000-8000-000000000012"],
        latestCommentId: "10000000-0000-4000-8000-000000000012",
        comments: [
          {
            id: "10000000-0000-4000-8000-000000000012",
            body: "Ask for a color, then tell me the selected color.",
          },
        ],
        commentWindow: { requestedCount: 1, includedCount: 1, missingCount: 0 },
        fallbackFetchNeeded: false,
      };
      const args: Parameters<typeof buildNativeExecutionInput>[0] = {
        companyId: "10000000-0000-4000-8000-000000000001",
        runId: "50000000-0000-4000-8000-000000000005",
        agentId: "30000000-0000-4000-8000-000000000003",
        issue: {
          id: "20000000-0000-4000-8000-000000000002",
          identifier: "CHAT-5",
          title: "Old exact-output request",
          description: null,
          workMode: "standard",
        },
        taskPrompt:
          "Continue the user's original request with their selected answer.",
        initialCommunicationGuidance: "Initial Slack communication preferences.",
        wakePayload,
        resumedSession,
        workspace: {
          id: "50000000-0000-4000-8000-000000000005",
          cwd: "/workspace",
          repoUrl: null,
          repoRef: null,
          branchName: null,
        },
        normalizedSessionId: "60000000-0000-4000-8000-000000000006",
        provider: "codex",
        completionContract: {
          id: "70000000-0000-4000-8000-000000000007",
          sha256: `sha256:${"a".repeat(64)}`,
          schemaVersion: "paperclip.run-result.v1",
          contract: {
            revision: "1",
            objective: "Answer the user's selected choice",
            criteria: [
              { id: "answer", requirement: "Return the actual color." },
            ],
          },
        },
        runtimeContext: nativeRuntimeContextFixture(),
        interactionResponses: [
          {
            interactionId,
            kind: "ask_user_questions",
            response: {
              status: "answered",
              result: {
                version: 1,
                answers: [{ questionId: "color", optionIds: ["amber"] }],
                summaryMarkdown:
                  "Resolved questions and answers:\n- Choose a color: Amber",
              },
            },
          },
        ],
      };
      const input = buildNativeExecutionInput(args);
      expect(input.initialCommunicationGuidance).toBe("Initial Slack communication preferences.");
      // The runtime adds this only after deciding whether provider recovery succeeded.
      expect(input.task.prompt).not.toContain("Initial Slack communication preferences.");
      expect(input.task.title).toBe("External chat follow-up");
      expect(input.task.prompt).toContain("Amber");
      expect(input.task.prompt).not.toContain("## Questions that need a user response");
      expect(input.task.prompt).toContain(
        "semantic completion summary is the user-visible final answer",
      );
      expect(input.task.prompt).not.toContain(
        "including marking the task done",
      );
      expect(input.task.prompt.indexOf("Choose a color: Amber")).toBeLessThan(
        input.task.prompt.indexOf(
          "Ask for a color, then tell me the selected color.",
        ),
      );
      expect(wakePayload).not.toHaveProperty("questionResponse");

      const mixedModalSummary = formatDurableQuestionResponseSummary({
        id: interactionId,
        kind: "ask_user_questions",
        status: "answered",
        sourceRunId,
        payload: {
          version: 1,
          questions: [
            {
              id: "environment",
              prompt: "Choose an environment",
              selectionMode: "single",
              options: [
                { id: "maple", label: "Maple" },
                { id: "cedar", label: "Cedar" },
              ],
            },
            {
              id: "label",
              prompt: "Enter the verification label",
              selectionMode: "single",
              options: [
                {
                  id: "custom",
                  label: "Custom label",
                  freeText: true,
                },
              ],
            },
          ],
        },
        result: {
          version: 1,
          answers: [
            { questionId: "environment", optionIds: ["maple"] },
            {
              questionId: "label",
              optionIds: [],
              otherText: "amber compass 93",
            },
          ],
          summaryMarkdown: null,
        },
      } as unknown as AskUserQuestionsInteraction);
      const mixedModal = buildNativeExecutionInput({
        ...args,
        wakePayload: {
          ...wakePayload,
          comments: [
            {
              ...wakePayload.comments[0],
              body: "Ask a NEW environment and verification-label question.",
            },
          ],
        },
        interactionResponses: [
          {
            interactionId,
            kind: "ask_user_questions",
            response: {
              status: "answered",
              result: {
                version: 1,
                answers: [
                  { questionId: "environment", optionIds: ["maple"] },
                  {
                    questionId: "label",
                    optionIds: [],
                    otherText: "amber compass 93",
                  },
                ],
                summaryMarkdown: mixedModalSummary,
              },
            },
          },
        ],
      });
      expect(mixedModalSummary).toContain("Maple");
      expect(mixedModalSummary).toContain("amber compass 93");
      expect(mixedModal.task.prompt.indexOf("Maple")).toBeLessThan(
        mixedModal.task.prompt.indexOf("Ask a NEW environment"),
      );
      expect(mixedModal.task.prompt.indexOf("amber compass 93")).toBeLessThan(
        mixedModal.task.prompt.indexOf("Ask a NEW environment"),
      );
      expect(mixedModal.task.prompt).toContain(
        "only the answered questions listed above are resolved",
      );
      const unbound = buildNativeExecutionInput({
        ...args,
        interactionResponses: [
          {
            ...args.interactionResponses![0]!,
            interactionId: "10000000-0000-4000-8000-000000000019",
          },
        ],
      });
      expect(unbound.task.title).toBe("Old exact-output request");
      expect(unbound.task.prompt).not.toContain(
        "Native external-chat questions",
      );
      const earlierInteractionId = "10000000-0000-4000-8000-000000000020";
      const sequential = buildNativeExecutionInput({
        ...args,
        interactionResponses: [
          {
            interactionId: earlierInteractionId,
            kind: "ask_user_questions",
            response: {
              status: "answered",
              result: {
                version: 1,
                answers: [{ questionId: "shape", optionIds: ["circle"] }],
                summaryMarkdown: "Choose a shape: Circle",
              },
            },
          },
          ...args.interactionResponses!,
        ],
      });
      expect(sequential.task.title).toBe("External chat follow-up");
      expect(sequential.task.prompt).toContain("Circle");
      expect(sequential.task.prompt).toContain("Amber");
      expect(sequential.task.prompt).not.toContain("## Questions that need a user response");
      expect(
        sequential.task.prompt.indexOf("Choose a shape: Circle"),
      ).toBeLessThan(sequential.task.prompt.indexOf("Choose a color: Amber"));
      expect(
        sequential.interactionResponses.map(
          (response) => response.interactionId,
        ),
      ).toEqual([earlierInteractionId, interactionId]);
      expect(wakePayload).not.toHaveProperty("questionResponse");
    },
  );
  it.each([false, true])(
    "uses neutral framing and real question tools for authenticated overflow chat (resumed: %s)",
    (resumedSession) => {
      const staleRootTitle = "Reply with exactly STALE-OVERFLOW-MARKER";
      const input = buildNativeExecutionInput({
        companyId: "10000000-0000-4000-8000-000000000001",
        runId: "50000000-0000-4000-8000-000000000005",
        issue: {
          id: "20000000-0000-4000-8000-000000000002",
          identifier: "CHAT-5",
          title: staleRootTitle,
          description: "Started from Discord.",
          workMode: "standard",
        },
        taskPrompt: `Paperclip task context:\n- Title: ${JSON.stringify(staleRootTitle)}`,
        resumedSession,
        wakePayload: {
          reason: "External chat message received",
          externalChatProvider: "discord",
          checkedOutByHarness: true,
          issue: {
            id: "20000000-0000-4000-8000-000000000002",
            identifier: "CHAT-5",
            title: staleRootTitle,
            description: "Started from Discord.",
            descriptionTruncated: false,
            status: "in_progress",
            workMode: "standard",
          },
          commentWindow: {
            requestedCount: 2,
            includedCount: 1,
            missingCount: 1,
          },
          commentIds: ["comment-overflow-1", "comment-overflow-2"],
          latestCommentId: "comment-overflow-2",
          comments: [
            {
              id: "comment-overflow-2",
              issueId: "20000000-0000-4000-8000-000000000002",
              body: "Answer both queued messages.",
              bodyTruncated: false,
              authorType: "user",
            },
          ],
          fallbackFetchNeeded: true,
        },
        agentId: "30000000-0000-4000-8000-000000000003",
        workspace: {
          id: "50000000-0000-4000-8000-000000000005",
          cwd: "/workspace",
          repoUrl: null,
          repoRef: null,
          branchName: null,
        },
        normalizedSessionId: "60000000-0000-4000-8000-000000000006",
        provider: "codex",
        completionContract: {
          id: "70000000-0000-4000-8000-000000000007",
          sha256: `sha256:${"a".repeat(64)}`,
          schemaVersion: "paperclip.run-result.v1",
          contract: {
            revision: "1",
            objective: "Respond to all pending comments in order",
            criteria: [
              {
                id: "objective",
                requirement: "Read every current wake comment.",
              },
            ],
          },
        },
        runtimeContext: nativeRuntimeContextFixture(),
      });

      expect(input.task.title).toBe("External chat follow-up");
      expect(input.task.description).toBeNull();
      expect(input.task.prompt).toContain("read_current_wake_comments");
      expect(input.task.prompt).toContain(staleRootTitle);
    },
  );

  it.each([false, true])(
    "keeps GitHub's task-only files and service-owned recovery navigation in the closed native input (resumed: %s)",
    (resumedSession) => {
      const args: Parameters<typeof buildNativeExecutionInput>[0] = {
        companyId: "10000000-0000-4000-8000-000000000001",
        runId: "50000000-0000-4000-8000-000000000005",
        issue: {
          id: "20000000-0000-4000-8000-000000000002",
          identifier: "CHAT-5",
          title: "Send a file",
          description: null,
          workMode: "standard",
        },
        taskPrompt: "Answer the current line review.",
        wakePayload: {
          reason: "External chat message received",
          externalChatProvider: "github",
          checkedOutByHarness: true,
          issue: {
            id: "20000000-0000-4000-8000-000000000002",
            workMode: "standard",
          },
          comments: [
            {
              id: "review-comment",
              body: "Make a text file and attach it here.",
            },
          ],
          commentIds: ["review-comment"],
          latestCommentId: "review-comment",
          commentWindow: {
            requestedCount: 1,
            includedCount: 1,
            missingCount: 0,
          },
          fallbackFetchNeeded: false,
        },
        resumedSession,
        agentId: "30000000-0000-4000-8000-000000000003",
        workspace: {
          id: "50000000-0000-4000-8000-000000000005",
          cwd: "/workspace",
          repoUrl: null,
          repoRef: null,
          branchName: null,
        },
        normalizedSessionId: "60000000-0000-4000-8000-000000000006",
        provider: "codex",
        completionContract: {
          id: "70000000-0000-4000-8000-000000000007",
          sha256: `sha256:${"a".repeat(64)}`,
          schemaVersion: "paperclip.run-result.v1",
          contract: {
            revision: "1",
            objective: "Prepare a file",
            criteria: [
              { id: "objective", requirement: "Describe actual delivery." },
            ],
          },
        },
        runtimeContext: nativeRuntimeContextFixture(),
      };
      const input = buildNativeExecutionInput(args);
      expect(input.task.prompt).toContain(
        "This GitHub App connection cannot upload file bytes into comments or review threads",
      );
      expect(input.task.prompt).toContain(
        "do not say it is attached, displayed, downloadable, or available to open in this provider conversation",
      );
      expect(input.task.prompt).toContain(
        "Preparation does not confirm provider delivery",
      );
      expect(input.task.prompt).toContain(
        "Paperclip owns recovery navigation for unavailable GitHub attachments",
      );
      expect(input.task.prompt).toContain(
        "after an accepted response, only when the current source remains authorized and a safe configured Board URL is available",
      );
      expect(input.task.prompt).toContain(
        "A task URL missing from your prompt or tool results is not evidence that no task link can be provided",
      );
      expect(input.task.prompt).toContain(
        "Do not invent a URL or promise that a link will appear",
      );
      expect(input.task.prompt).toContain(
        "Briefly explain the unavailable input and ask the user to attach it directly to this Paperclip task or paste the needed text",
      );
      expect(input.task.prompt).toContain(
        "Never infer the file's contents or substitute an older file",
      );

      const runtimeContext = nativeRuntimeContextFixture();
      runtimeContext.skills = ["configured", "provider-mentioned"].map((name) => ({
        key: `company/test/${name}`,
        runtimeName: name,
        versionId: null,
        bundle: { ...runtimeContext.instructions.bundle },
      }));
      runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      const skillArgs = {
        ...args,
        issue: { ...args.issue, description: "Stale provider message: /provider-mentioned" },
        taskPrompt: `${args.taskPrompt}\nGitHub message: /provider-mentioned`,
        runtimeContext,
        githubInstructionSkillKeys: ["company/test/configured", "company/other/unknown"],
      };
      const skillInput = buildNativeExecutionInput(skillArgs);
      expect(skillInput.task.description).toBe("Configured GitHub instruction skills:\n/configured");
      expect(buildNativeModelEnvelope(skillInput)).toMatchObject({ requestedSkills: ["configured"] });
      expect(buildNativeModelEnvelope(buildNativeExecutionInput({
        ...skillArgs, githubInstructionSkillKeys: [],
      }))).toMatchObject({ requestedSkills: [] });

      const wake = args.wakePayload as Record<string, unknown>;
      for (const patch of [
        { externalChatProvider: "slack" },
        { externalChatProvider: "discord" },
        { externalChatProvider: "telegram" },
        { externalChatProvider: "microsoft-teams" },
        { externalChatProvider: null },
        { externalChatProvider: "GitHub" },
        { checkedOutByHarness: false },
      ]) {
        const unrelated = buildNativeExecutionInput({
          ...args,
          wakePayload: { ...wake, ...patch },
        });
        expect(unrelated.task.prompt).not.toContain(
          "Paperclip owns recovery navigation for unavailable GitHub attachments",
        );
        if (["slack", "discord", "telegram", "microsoft-teams"].includes(patch.externalChatProvider ?? "")) {
          const unrelatedSkills = buildNativeExecutionInput({
            ...skillArgs, wakePayload: { ...wake, ...patch },
          });
          expect(unrelatedSkills.task.description).toBeNull();
          expect(buildNativeModelEnvelope(unrelatedSkills)).toMatchObject({ requestedSkills: [] });
        }
      }
    },
  );
  it.each([
    { provider: "codex", resumedSession: false },
    { provider: "codex", resumedSession: true },
    { provider: "acpx", resumedSession: false },
    { provider: "acpx", resumedSession: true },
    { provider: "opencode", resumedSession: false },
    { provider: "opencode", resumedSession: true },
  ] as const)("keeps question documentation in the tool on $provider (resumed: $resumedSession)", ({ provider, resumedSession }) => {
    const input = buildNativeExecutionInput({
      companyId: "10000000-0000-4000-8000-000000000001",
      runId: "50000000-0000-4000-8000-000000000005",
      agentId: "30000000-0000-4000-8000-000000000003",
      issue: { id: "20000000-0000-4000-8000-000000000002", identifier: "QA-1", title: "Welcome", description: null, workMode: "standard" },
      taskPrompt: "Ask whether the welcome should sound warm or formal before writing it.",
      workspace: { id: "40000000-0000-4000-8000-000000000004", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: resumedSession ? "60000000-0000-4000-8000-000000000006" : null,
      provider, resumedSession,
      acpxAgent: "claude",
      model: provider === "acpx" ? "claude-sonnet-5" : provider === "opencode" ? "openai/gpt-5.5" : "gpt-5.6-sol",
      completionContract: {
        id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Write a welcome after the user's answer", criteria: [{ id: "objective", requirement: "Use the selected tone" }] },
      },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    expect(input.provider).toMatchObject(provider === "acpx"
      ? { kind: "acpx", permissionMode: "approve-all" }
      : provider === "opencode" ? { kind: "opencode", permissionMode: "allow" }
      : { kind: "codex", approvalPolicy: "never" });
    expect(input.task.prompt).not.toContain("## Questions that need a user response");
    expect(input.task.prompt).toContain("Use Paperclip's request_human_input for durable task questions.");
    expect(input.task.prompt).not.toContain("payload.questionSet");
  });

});


describe("native serialized-command budget", () => {
  const args: Parameters<typeof buildNativeExecutionInput>[0] = {
    companyId: "company", runId: "run", agentId: "agent", provider: "pi_rpc", normalizedSessionId: "session",
    issue: { id: "task", identifier: "BUDGET-1", title: "Continue", description: null, workMode: "standard" }, taskPrompt: "Preserve the objective.",
    workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
    completionContract: { id: "contract", sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Continue", criteria: [{ id: "output", requirement: "Continue" }] } },
  };
  function shape(count: number, chars: number, actions = 0): ExecutionContinuationEnvelope {
    const messages = Array.from({ length: count }, (_, i) => ({ id: `message-${i}`, authorType: i === count - 1 ? "user" : "agent", authorId: "author", createdByRunId: null,
      body: i === count - 1 ? "LATEST HUMAN REQUEST: preserve every write." : `message ${i}: ` + "x".repeat(Math.floor(chars / (count - 1))),
      createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z", deleted: false, sourceTrust: null }));
    return { version: 1, companyId: "company", issueId: "task", objective: "Preserve the objective.", objectiveSource: { kind: "comment", id: messages.at(-1)!.id, revision: messages.at(-1)!.updatedAt },
      trigger: { reason: "issue_reopened_via_comment", interactionId: null, sourceRunId: null }, originCommentIds: [messages[0]!.id], messages,
      completedActions: Array.from({ length: actions }, (_, i) => ({ runId: "old-run", receiptId: `receipt-${i}`, operationId: "GET /api/issues/{id}/comments", result: { status: "ok", body: "r".repeat(1974) } })),
      humanResponses: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [], coverage: { kind: "full_task_history", throughCommentId: messages.at(-1)!.id, summaryThroughCommentId: null } };
  }
  function prepare(c: ExecutionContinuationEnvelope, extra: Partial<typeof args> = {}) {
    return buildNativeExecutionInput({ ...args, wakePayload: { reason: c.trigger.reason, executionContinuation: c }, ...extra });
  }
  it.each(["continuous", "paperclip"])("keeps the selected %s delta small without cutting its full bootstrap", sessionContinuity => {
    const c = shape(31, 900000);
    c.trigger.reason = "issue_commented";
    c.originCommentIds = [c.messages.at(-1)!.id];
    c.resumeDelta = { baseRunId: "previous", messages: [c.messages.at(-1)!] };
    const wakePayload = { reason: c.trigger.reason, commentIds: c.originCommentIds, executionContinuation: c };
    const extra = { resumedSession: true, sessionContinuity, previousTurn: { runId: "previous", task: args.issue }, wakePayload };
    const input = prepare(c, extra);
    expect(commandEnvelopeBytes(buildNativeModelEnvelope(input))).toBeGreaterThan(900_000);
    expect(commandEnvelopeBytes(buildNativeModelEnvelope(input, { resumedSession: true }))).toBeLessThan(10_000);
    expect(input.continuationPrompt).not.toContain("History was cut");
    expect(decideNativeContinuation({ ...args, ...extra, hasSession: true, previousRunId: "previous" }).promptOnly).toBe(sessionContinuity === "continuous");
  });
  // Pure byte guard plus real, unmodified Runner composition: no provider or
  // alternate renderer can stand in for the late joiners this bound protects.
  it.each(["fresh", "retained", "failed-resume", "large-failed-resume", "escaped", "attachments-128", "dynamic-constraints", "conversation", "near-line"])("server upper bound covers the real Runner's complete command (%s)", async mode => {
    const failsResume = mode === "failed-resume" || mode === "large-failed-resume";
    const resumed = mode === "retained" || failsResume;
    const c = shape(mode === "failed-resume" ? 31 : 3, 100, mode === "failed-resume" ? 1 : 0);
    const receiptBody = "r".repeat(420_000);
    if (mode === "failed-resume") c.completedActions![0]!.result = { body: receiptBody };
    c.trigger.reason = "issue_commented"; c.originCommentIds = [c.messages.at(-1)!.id];
    c.resumeDelta = { baseRunId: "previous", messages: [c.messages.at(-1)!] };
    const wake = { reason: c.trigger.reason, commentIds: c.originCommentIds, executionContinuation: c };
    const input = prepare(c, { wakePayload: wake, resumedSession: resumed,
      ...(resumed ? { previousTurn: { runId: "previous", task: args.issue } } : {}),
      ...(mode === "large-failed-resume" ? { taskPrompt: "x".repeat(400_029) } : {}) });
    if (mode === "conversation" && input.provider.kind === "pi_rpc") input.provider.conversationMode = true;
    const copy = parseNativeExecutionInput(input);
    const queued = renderFirstTurnQueuedInput([{ id: "person", createdAt: new Date("2026-01-01Z"),
      body: mode === "escaped" ? '"\\\n\u0000日本語🦖\ud800'.repeat(1000) : "Whole queued person's input. END" }]);
    const attachments = renderNativeRunnerStagedAttachmentPrompt(Array.from({ length: mode === "attachments-128" ? 128 : 1 }, (_, i) => ({
      id: `attachment-${i}`, filename: 'résumé "日本語".txt', contentType: "text/plain", byteSize: 123456789,
      workspaceRelativePath: `.paperclip-inbound/${i}/original`, unavailableReason: null,
    })));
    const attachmentPrompt = mode === "near-line" ? attachments + "a".repeat(450000) : attachments;
    const constraints = [...nativeTaskConstraints(input), ...(mode === "dynamic-constraints" ? ['custom path and answer references: ' + '"\\🦖'.repeat(3000)] : [])];
    const identity = { ...input.binding, sessionId: input.session.normalizedSessionId! };
    const checkpoint = { backendKind: "mock" as const, sessionId: "driver-bound", identity, providerSessionId: "provider-bound",
      providerRecoveryPolicy: "allow_replacement_after_resume_failure" as const, cursor: "0", activeTurnId: null,
      pendingRuntimeRequests: [], lineage: [], workingDirectory: '/workspace/"日本語"' };
    const directory = mkdtempSync(join(tmpdir(), "native-upper-bound-"));
    const core = new DurablePrpControlPlane({ stateDirectory: directory,
      identity: { runnerInstanceId: "runner-bound", environmentLeaseId: "lease-bound", runId: input.binding.runId,
        normalizedSessionId: identity.sessionId, turnId: "turn-bound", itemId: input.binding.issueId },
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    guardNativeTurnCommands(core);
    let upperBound = 0, actualBytes = 0, handoff = "", sentText = "";
    let freshReplacement = false;
    const session = { identity: () => identity,
      async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
      async *events() {}, async result() { return null; }, async snapshot() { return checkpoint; }, async close() {},
      async startTurn(turn: { message: { text: string } }) {
        const command = core.queueCommand("turn.start", { text: turn.message.text, turnId: "turn-bound" }, "command-bound");
        sentText = String(command.payload.text);
        actualBytes = Buffer.byteLength(JSON.stringify(command));
        throw new Error("bound-captured-command");
      } };
    try {
      await expect(executeNativeSession({ input: copy, persistedSession: resumed ? checkpoint : undefined,
        backend: { preparedTaskConstraints: constraints,
          async descriptor() { return { kind: "mock", name: "bound", version: "1", capabilities: await session.capabilities(),
            runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
          async openSession() { return session; }, async openReplacementSession() { return session; },
          async recoverSession() { return failsResume ? { recovered: false, reason: "fixture history missing" } : { recovered: true, session }; } },
        controlPlane: { async openRun() {}, async checkpointSession() {}, async completeRun() {},
          async appendEvent(event) { const seq = "sourceSeq" in event ? event.sourceSeq : 0;
            return { cursor: seq, highestContiguousSourceSeq: seq, disposition: "committed" }; },
          async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; } },
        getFreshSessionHandoff: async () => (handoff = "Whole handoff with quotes: \" $& $' $` $$ 🦖"),
        prepareWakeAttachmentPrompt: async () => attachmentPrompt,
        getFirstTurnQueuedInput: async () => {
          // Measure the same envelope Runner selected, without changing its prompt.
          const envelope = resumed && !freshReplacement
            ? buildNativeModelEnvelope(input, { resumedSession: true }) : buildNativeModelEnvelope(input);
          upperBound = nativeQueuedTurnUpperBound(envelope,
            queued, { attachmentPrompt, handoff, constraints, workingDirectory: checkpoint.workingDirectory });
          return queued;
        },
        onContinuityBreak: async () => {
          assertNativeFreshFallbackCoverage(input, wake);
          freshReplacement = true;
        }, runnerInstanceId: "runner-bound", controlPlaneInstanceId: "controller-bound",
      })).rejects.toThrow("bound-captured-command");
      expect(actualBytes).toBeGreaterThan(0);
      expect(upperBound).toBeGreaterThanOrEqual(actualBytes);
      if (failsResume) {
        expect(freshReplacement).toBe(true);
        expect(upperBound).toBeLessThanOrEqual(500_000);
        expect(JSON.parse(sentText).task.prompt).toBe([handoff, buildNativeModelEnvelope(input).task.prompt, attachmentPrompt, queued].join("\n\n"));
      }
      if (mode === "failed-resume") expect(sentText).toContain(receiptBody);
      console.info(JSON.stringify({ upperBoundFixture: mode, upperBound, actualBytes, margin: upperBound - actualBytes }));
    } finally { await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  });
  it("measures stock skill and optional payload fields through the real session/transport serializer", () => {
    const root = fileURLToPath(new URL("../../../../", import.meta.url));
    const directory = mkdtempSync(join(tmpdir(), "native-stock-bound-"));
    try {
      const result = spawnSync(join(root, "server/node_modules/.bin/tsx"), [join(root, "server/scripts/check-native-stock-turn-bound.mjs"), root, directory],
        { encoding: "utf8", timeout: 60000, maxBuffer: 2 * 1024 * 1024 });
      expect(result.status, `${result.stdout}\n${result.stderr}`).toBe(0);
    } finally { rmSync(directory, { recursive: true, force: true }); }
  }, 90000);
  it.each(["cursor_cloud", "openai_dot", "muse"] as const)("starts a real Runner first turn with unmeasured %s input and nothing queued", async provider => {
    const binding = { bindingId: "external-binding", bindingGeneration: 1, companyId: args.companyId, agentId: args.agentId,
      acceptByUnixMs: Date.now() + 60000, expiresAtUnixMs: Date.now() + 120000 };
    const input = buildNativeExecutionInput({ ...args, provider, model: "fixture-model",
      ...(provider === "cursor_cloud" ? { cursorCloud: { schema: "paperclip.cursor-cloud.config.v1" as const, repos: [{ url: "https://github.com/example/fixture" }] } }
        : provider === "muse" ? { museBinding: binding } : { dotBinding: binding }) });
    const unmeasuredPayload = !nativeQueuedTurnCompositionMeasured(input.provider.kind, input.schema, {});
    expect(unmeasuredPayload).toBe(true);
    if (provider !== "cursor_cloud") expect(input.schema).toBe(provider === "muse" ? "paperclip.native-execution-input.v8" : "paperclip.native-execution-input.v6");
    const identity = { ...input.binding, sessionId: "session" };
    let started = false;
    const session = { identity: () => identity,
      async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
      async *events() {}, async result() { return null; }, async close() {},
      async snapshot() { return { backendKind: "mock" as const, sessionId: "driver", identity, providerSessionId: "provider", cursor: "0", activeTurnId: null, pendingRuntimeRequests: [], lineage: [], workingDirectory: "/workspace" }; },
      async startTurn(turn: { message: { text: string } }) {
        started = true;
        expect(turn.message.text).toContain("Preserve the objective.");
        throw new Error("unmeasured-real-turn-started");
      } };
    await expect(executeNativeSession({ input, backend: {
      async descriptor() { return { kind: "mock", name: "unmeasured", version: "1", capabilities: await session.capabilities(), runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
      async openSession() { return session; } },
      controlPlane: { async openRun() {}, async checkpointSession() {}, async completeRun() {},
        async appendEvent(event) { const seq = "sourceSeq" in event ? event.sourceSeq : 0; return { cursor: seq, highestContiguousSourceSeq: seq, disposition: "committed" }; },
        async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; } },
      getFirstTurnQueuedInput: async () => {
        assertNativeQueuedTurnBound(buildNativeModelEnvelope(input), null, { unmeasuredPayload });
        return null;
      }, runnerInstanceId: "runner", controlPlaneInstanceId: "controller",
    })).rejects.toThrow("unmeasured-real-turn-started");
    expect(started).toBe(true);
    console.info(JSON.stringify({ unmeasuredRunnerTurn: provider, schema: input.schema, queued: false, started }));
  });
  it("declines unmeasured queued claims without refusing a turn; no input needs no pre-seal bound", () => {
    expect(assertNativeQueuedTurnBound({}, "whole queued input", { unmeasuredPayload: true })).toBe(false);
    expect(assertNativeQueuedTurnBound({}, null, { unmeasuredPayload: true })).toBeUndefined();
    expect(assertNativeQueuedTurnBound({ requestedSkills: ["assigned"] }, "whole queued input")).toBe(false);
    const skillInputs = Array.from({ length: 65 }, (_, i) => ({ type: "skill" as const, name: `skill_${i}`, path: `/skills/${i}/SKILL.md` }));
    expect(assertNativeQueuedTurnBound({ requestedSkills: skillInputs.map(skill => skill.name) }, "queued", { skillInputs })).toBe(false);
    expect(assertNativeQueuedTurnBound({ requestedSkills: skillInputs.map(skill => skill.name) }, null, { skillInputs })).toBeUndefined();
  });
  it("observes fresh and rebound cached-session cwd without extra snapshot I/O or wrapper stacking", async () => {
    let calls = 0, cwd = "/first";
    const session = { async snapshot() { calls++; return { backendKind: "mock" as const, sessionId: "driver",
      identity: { runId: "run", companyId: "company", issueId: "task", agentId: "agent", sessionId: "session" },
      providerSessionId: "provider", cursor: "0", activeTurnId: null, pendingRuntimeRequests: [], lineage: [], workingDirectory: cwd }; } };
    const firstBackend = observeNativeTurnBudgetSession(session);
    expect(calls).toBe(0);
    await session.snapshot();
    expect(firstBackend.workingDirectory).toBe("/first");
    const wrapper = session.snapshot, nextBackend = observeNativeTurnBudgetSession(session);
    expect(session.snapshot).toBe(wrapper);
    expect(calls).toBe(1);
    cwd = "/fresh/rebound";
    await session.snapshot();
    expect(nextBackend.workingDirectory).toBe(cwd);
    expect(firstBackend.workingDirectory).toBe(cwd);
    expect(calls).toBe(2);
  });
  it.each([72_853, 100_000])("renders an attested %i-byte brief once, without dropping a stale objective", size => {
    // SMA-5632 (72,853 B) and 100 KB: a first turn with no person message. The
    // wake's own copy of a brief is cut at 12,000 chars, so the objective went
    // out as a SECOND whole copy, escaped one level deeper. The brief here is a
    // pasted session export (JSON inside JSON strings). It must go once, complete.
    const line = JSON.stringify(JSON.stringify({ type: "tool_result", content: JSON.stringify({ ok: false, args: { path: "a\\b", text: "<x>\n\"q\"" } }) })) + "\n";
    const description = ("# Brief\n" + line.repeat(Math.ceil(size / line.length))).slice(0, size - 1) + ".";
    expect(Buffer.byteLength(description)).toBe(size);
    const bootstrap = (text: string) => {
      const issue = { ...args.issue, description: text };
      const continuation: ExecutionContinuationEnvelope = { ...shape(2, 10), messages: [], originCommentIds: [], objective: text,
        objectiveSource: { kind: "description", id: issue.id, revision: createHash("sha256").update(text.trim()).digest("hex") },
        trigger: { reason: "issue_assigned", interactionId: null, sourceRunId: null },
        coverage: { kind: "full_task_history", throughCommentId: null, summaryThroughCommentId: null } };
      const wakePayload = { reason: "issue_assigned", executionContinuation: continuation, truncated: true, fallbackFetchNeeded: true,
        issue: { id: issue.id, identifier: issue.identifier, title: issue.title, description: text.slice(0, 12_000), descriptionTruncated: true, status: "todo", priority: "medium", workMode: "standard" } };
      return { wakePayload, input: buildNativeExecutionInput({ ...args, issue, normalizedSessionId: null,
        taskPrompt: "# BUDGET-1: Continue\n\nIssue description:\n```text\n" + text + "\n```", wakePayload }) };
    };
    const { input } = bootstrap(description);
    const oneCopy = Buffer.byteLength(JSON.stringify(JSON.stringify(description))) - 6;
    expect(commandEnvelopeBytes(buildNativeModelEnvelope(input))).toBeLessThan(oneCopy + 16_000);
    expect(input.task.prompt.split(description)).toHaveLength(2);
    expect(input.task.prompt).not.toContain('"objective":');
    expect(input.task.prompt).toContain('"objectiveSource":{"kind":"description","id":"task"');
    // A changed brief is not attested by an older objective: both stay, nothing is dropped.
    const stale = bootstrap(description.slice(0, 20_000));
    stale.wakePayload.executionContinuation.objective = "An earlier brief. " + "e".repeat(13_000);
    expect(buildNativeExecutionInput({ ...args, issue: { ...args.issue, description: description.slice(0, 20_000) }, normalizedSessionId: null,
      taskPrompt: stale.input.task.prompt, wakePayload: stale.wakePayload }).task.prompt).toContain('"objective":"An earlier brief. ');
  });
  it("guards the fresh bootstrap and subsequent turn.start commands without rewriting them", async () => {
    const runId = "fallback-later-turn", bootstrap = "$first $second\n\n" + JSON.stringify({ task: { prompt: "Fresh task history: $& $' $` $$" } });
    const directory = mkdtempSync(join(tmpdir(), "native-later-turn-"));
    const core = new DurablePrpControlPlane({ stateDirectory: directory,
      identity: { runnerInstanceId: "runner", environmentLeaseId: "lease", runId, normalizedSessionId: "session", turnId: "turn", itemId: "task" },
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    guardNativeTurnCommands(core);
    try {
      expect(core.queueCommand("turn.start", { text: bootstrap }, "first").payload.text).toBe(bootstrap);
      for (const text of [JSON.stringify({ schema: "paperclip.native-continuation.v1", messages: [] }),
        JSON.stringify({ disposition: "continue" }), "/compact", JSON.stringify({ task: { prompt: "An unrelated later task prompt" } })]) {
        expect(core.queueCommand("turn.start", { text }, `later-${core.store.state.commands.length}`).payload.text).toBe(text);
      }
      expect(() => core.queueCommand("turn.start", { text: "later ".repeat(100000) }, "oversized-later"))
        .toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
      const commandCount = core.store.state.commands.length;
      expect(() => core.queueCommand("turn.start", { text: bootstrap, attachment: "a".repeat(500_000) }, "oversized-attachment"))
        .toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
      expect(core.store.state.commands).toHaveLength(commandCount);
    } finally { await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  });
  it.each([2, 10])("the final guard refuses 600000 bytes split into %i messages but admits a short link-only follow-up", count => {
    const c = shape(count, 0);
    c.originCommentIds = [];
    for (const message of c.messages) { message.authorType = "user"; message.body = "x".repeat(600_000 / count); }
    expect(() => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(prepare(c))) }))
      .toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
    const short = buildNativeExecutionInput({ ...args,
      issue: { ...args.issue, id: "follow-up", title: "Read linked request", description: "Read the long request at https://example.test/saved-text" },
      taskPrompt: "Read the long request at https://example.test/saved-text" });
    expect(() => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(short)) })).not.toThrow();
  });
  it("asking the owner wakes another oversized turn; deleting the oversized message lets the turn fit", () => {
    const c = shape(2, 0);
    c.originCommentIds = [];
    c.messages[0]!.authorType = "user";
    c.messages[0]!.body = "x".repeat(600_000);
    c.messages[1]!.body = "@owner please split this request";
    expect(shouldWakeAssigneeForIssueComment({ selfComment: false, resumeRequested: false,
      issueAtCommentStart: {}, reopened: false, currentStatus: "blocked" })).toBe(true);
    const assertFits = () => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(prepare(c))) });
    expect(assertFits).toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
    // execution-continuation projects a tombstoned comment as deleted + empty body.
    c.messages[0]!.body = "";
    c.messages[0]!.deleted = true;
    expect(assertFits).not.toThrow();
  });
  it("C31 v11: queued does not let another person edit a message", () => {
    const snapshot = (actorId: string) => buildQueuedCommentQueueSnapshot({ issueId: "task", queueId: "queue", state: "queued",
      activeRunId: null, protocol: "legacy", steeringDisposition: "unsupported", actorType: "user", actorId,
      comments: [{ id: "message", authorUserId: "author", authorAgentId: null, body: "long request",
        createdAt: new Date(0), updatedAt: new Date(0) }] });
    expect(snapshot("author").entries[0]!.canEdit).toBe(true);
    expect(snapshot("another-user").entries[0]!.canEdit).toBe(false);
    console.info(JSON.stringify({ recoveryRow: "author-only-queued-edit", authorCanEdit: true, otherCanEdit: false }));
  });
  it("C31 fresh fallback refuses a snapshot already missing old-generation omitted bodies", () => {
    const c = shape(3, 100);
    Object.assign(c.coverage, { nativeSessionId: "session", providerSessionId: "provider-generation-1", omitted: [{ id: "missing-old", updatedAt: "2026-01-01T00:00:00Z" }] });
    const input = prepare(c);
    expect(() => assertNativeFreshFallbackCoverage(input, { executionContinuation: c })).toThrow(expect.objectContaining({
      code: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND,
      promptCause: { kind: "protected_inputs", bytes: commandEnvelopeBytes(buildNativeModelEnvelope(input)),
        measure: "envelope_with_reserve", remedies: ["new_followup_task"] },
    }));
  });
  it("renders an unread comment whole even when it exceeds the final command bound", () => {
    const c = shape(3, 100);
    c.messages[1]!.body = "UNREAD: " + "u".repeat(600_000) + " END OF UNREAD WORDS";
    const input = prepare(c);
    expect(input.task.prompt).toContain(c.messages[1]!.body);
    expect(() => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(input)) }))
      .toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
  });
  it.each(["humanResponses", "interactionResponses"] as const)("renders long %s answers whole even when the command will be refused", channel => {
    const c = shape(3, 100);
    const build = (body: string) => {
      const result = { version: 1, answers: [{ questionId: "scope", optionIds: [], otherText: body }] };
      c.humanResponses = channel === "humanResponses" ? [{ id: "answer", kind: "ask_user_questions", status: "answered",
        resolvedByUserId: "board", resolvedAt: "2026-01-01T00:00:00Z", result }] : [];
      return prepare(c, { interactionResponses: channel === "interactionResponses"
        ? [{ interactionId: "answer", kind: "ask_user_questions", response: { status: "answered", result } }] : [] });
    };
    const body = "PERSON'S ANSWER " + "a".repeat(600_000) + " END OF ANSWER";
    const input = build(body);
    const text = JSON.stringify(buildNativeModelEnvelope(input));
    expect(channel === "humanResponses" ? input.task.prompt : text).toContain(body);
    expect(() => assertNativeTurnCommandBound("turn.start", { text })).toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
  });
  it("does not label an uncut delta with its full snapshot's earlier cut", () => {
    const c = shape(3, 100);
    Object.assign(c.coverage, { truncated: true, omittedMessages: 4, omittedCompletedActions: 3 });
    c.resumeDelta = { baseRunId: "previous", messages: [c.messages.at(-1)!] };
    const prompt = renderPaperclipWakePrompt({ executionContinuation: c }, { resumedSession: true });
    expect(prompt).not.toContain("History was cut");
    expect(prompt).toContain("earlier history remains in this session");
  });
  it("counts both escaping passes and UTF-8 in multibyte, escape-heavy history", () => {
    const c = shape(50, 300000);
    for (const m of c.messages.slice(1, -1)) m.body = '"\\\n日本語🦖'.repeat(2200);
    const envelope = buildNativeModelEnvelope(prepare(c));
    const actual = Buffer.byteLength(JSON.stringify({ payload: { text: JSON.stringify(envelope) } }));
    expect(actual).toBe(commandEnvelopeBytes(envelope) + Buffer.byteLength('{"payload":{"text":""}}'));
  });
});

describe("follow-up context size", () => {
  it("keeps old messages out of resume deltas while retaining scoped human answers", () => {
    const message = (id: string, body: string) => ({
      id, body, authorType: "user", authorId: "board", createdAt: "2026-09-17T00:00:00Z",
      updatedAt: "2026-09-17T00:00:00Z", deleted: false, sourceTrust: null,
    });
    const oldBody = "PREVIOUS_TASK_TEXT ".repeat(1000);
    const newBody = "Actually, save the plan first.";
    const answerText = "No budget. Wait for my approval.";
    const continuation: ExecutionContinuationEnvelope = {
      version: 1, companyId: "company", issueId: "issue", objective: "Welcome",
      trigger: { reason: "issue_commented", interactionId: "answer-id", sourceRunId: null },
      originCommentIds: ["new"], messages: [message("old", oldBody), message("new", newBody)],
      resumeDelta: { baseRunId: "previous-run", messages: [message("new", newBody)] },
      humanResponses: [{ id: "answer-id", kind: "ask_user_questions", status: "answered",
        resolvedByUserId: "board", resolvedAt: "2026-09-17T00:01:00Z",
        result: { answers: [{ questionId: "scope", optionIds: [], otherText: answerText }] } }],
      interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
      coverage: { kind: "full_task_history", throughCommentId: "new", summaryThroughCommentId: null },
    };
    const wake = { executionContinuation: continuation };
    const fresh = renderPaperclipWakePrompt(wake);
    const resumed = renderPaperclipWakePrompt(wake, { resumedSession: true });
    const contract = buildNativeCompletionContract({ title: "Welcome", description: oldBody }, {
      immediateRequest: newBody, humanResponseId: "answer-id",
    });
    expect(fresh).toContain(oldBody);
    expect(resumed).not.toContain("PREVIOUS_TASK_TEXT");
    expect(resumed.split(newBody)).toHaveLength(2);
    expect(resumed.split(answerText)).toHaveLength(2);
    expect(resumed).toContain("earlier history remains in this session");
    expect(JSON.stringify(contract)).not.toContain(oldBody);
    expect(JSON.stringify(contract)).not.toContain(answerText);
    expect(resumed.length + JSON.stringify(contract).length).toBeLessThan(fresh.length);
  });
});


describe("native completion references", () => {
  const source = nativeCompletionSource("description", "task", "Repeat. Repeat.");
  const args: Parameters<typeof buildNativeExecutionInput>[0] = {
    companyId: "company", runId: "run", agentId: "agent",
    issue: { id: "task", identifier: "PAP-1", title: "Brief", description: "Repeat. Repeat.", workMode: "standard" },
    taskPrompt: "Issue description:\nRepeat. Repeat.",
    workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    normalizedSessionId: null,
    runtimeContext: nativeRuntimeContextFixture(),
    completionContract: {
      id: "contract", sha256: "a".repeat(64), schemaVersion: "paperclip.completion-contract.v1",
      contract: { revision: "1", objective: "Brief", criteria: [{ id: "objective", requirement: "Repeat. Repeat." }] },
      sources: [{ id: "objective", source }],
    },
  };
  it("binds only source identities and revisions attested by the task renderer", () => {
    const input = buildNativeExecutionInput({ ...args, turnContext: {
      version: 1,
      assignment: { owner: "task_markdown", description: { id: source.id, revision: source.revision } },
      events: { owner: "wake_prompt", comments: [] },
    } });
    expect(input.completionSources).toMatchObject({ contractRevision: "1", criteria: [{ id: "objective", source }] });
    expect(input.completionContract.contract).toEqual(args.completionContract.contract);
    expect(input.task.description).toBe("Repeat. Repeat.");
  });
  it.each([
    undefined,
    { version: 1, assignment: { owner: "task_markdown", description: { id: "another-task", revision: source.revision } } },
    { version: 1, assignment: { owner: "task_markdown", description: { id: source.id, revision: "stale" } } },
  ])("keeps the full requirement when provenance is absent or stale", (turnContext) => {
    const input = buildNativeExecutionInput({ ...args, turnContext });
    expect(input.completionSources).toBeUndefined();
    expect(input.completionContract.contract).toEqual(args.completionContract.contract);
  });
});


describe("Cursor mode native execution projection", () => {
  function fixture(acpxSessionMode?: "agent" | "plan" | "ask") {
    return {
      companyId: "company-1", runId: "run-1", agentId: "agent-1",
      issue: { id: "issue-1", identifier: "MODE-1", title: "Review a plan", description: null, workMode: "standard" },
      taskPrompt: "Review the project.",
      workspace: { id: "workspace-1", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider: "acpx" as const, acpxAgent: "cursor" as const,
      model: "exact-cursor-model", acpxSessionMode, acpxPermissionMode: "deny-all" as const,
      completionContract: { id: "contract-1", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1", contract: { revision: "1", objective: "Review", criteria: [{ id: "output", requirement: "Review" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    };
  }
  it.each([undefined, "agent", "plan", "ask"] as const)("preserves mode %s independently of permissions and task planning", mode => {
    const result = buildNativeExecutionInput(fixture(mode));
    expect(result.provider).toMatchObject({ kind: "acpx", agent: "cursor", mode: mode ?? "agent", permissionMode: "deny-all" });
    expect(result.executionMode).toBe("default");
    expect(result.task.workMode).toBe("standard");
  });
  it("rejects a Cursor mode attached to another harness", () => {
    expect(() => buildNativeExecutionInput({ ...fixture("plan"), acpxAgent: "copilot" })).toThrow("only for Cursor");
  });
});

describe("Pi thinking native execution projection", () => {
  function fixture(piThinkingLevel?: "off" | "low" | "high" | "max") {
    return {
      companyId: "company-1", runId: "run-1", agentId: "agent-1",
      issue: { id: "issue-1", identifier: "MODE-1", title: "Review a plan", description: null, workMode: "standard" },
      taskPrompt: "Review the project.",
      workspace: { id: "workspace-1", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider: "acpx" as const, acpxAgent: "pi" as const,
      model: "openrouter/deepseek/deepseek-v4-flash-0731", piThinkingLevel, acpxPermissionMode: "deny-all" as const,
      completionContract: { id: "contract-1", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1", contract: { revision: "1", objective: "Review", criteria: [{ id: "output", requirement: "Review" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    };
  }
  it.each([undefined, "off", "low", "high", "max"] as const)("preserves mode %s independently of permissions and task planning", mode => {
    const result = buildNativeExecutionInput(fixture(mode));
    expect(result.provider).toMatchObject({ kind: "acpx", agent: "pi", piThinkingLevel: mode ?? "low", permissionMode: "deny-all" });
    expect(result.executionMode).toBe("default");
    expect(result.task.workMode).toBe("standard");
  });
  it.each([undefined, "continuous", "paperclip"] as const)("stores the resolved Pi RPC continuity for %s independently of Agent Chat", sessionContinuity => {
    for (const conversationMode of [false, true]) {
      const f = fixture();
      const result = buildNativeExecutionInput({ ...f, provider: "pi_rpc", acpxAgent: undefined,
        piThinkingLevel: undefined, piRpcThinkingLevel: "low", sessionContinuity, conversationMode,
        issue: { ...f.issue, conversationAgentId: conversationMode ? f.agentId : null } });
      const parsed = parseNativeExecutionInput(result);
      expect(parsed.provider).toMatchObject({ kind: "pi_rpc", piRpcThinkingLevel: "low" });
      for (const provider of [result.provider, parsed.provider]) {
        expect(provider).toHaveProperty("sessionContinuity", sessionContinuity ?? "paperclip");
      }
      if (conversationMode) expect(result.provider).toHaveProperty("conversationMode", true);
      else expect(result.provider).not.toHaveProperty("conversationMode");
      const legacy = { ...result, provider: { ...result.provider, sessionContinuity: undefined } };
      expect(parseNativeExecutionInput(legacy).provider).not.toHaveProperty("sessionContinuity");
      expect(() => parseNativeExecutionInput({ ...result, provider: { ...result.provider, sessionContinuity: "invalid" } }))
        .toThrow("input.provider.sessionContinuity must be continuous or paperclip");
    }
  });
  it("rejects a Pi thinking level attached to another harness", () => {
    expect(() => buildNativeExecutionInput({ ...fixture("low"), acpxAgent: "copilot" })).toThrow("only for Pi");
  });
});


describe("Claude effort and master home-mode compatibility", () => {
  it.each([
    ["isolated", undefined, "v5"], ["preconfigured", undefined, "v7"],
    ["isolated", "high", "v9"], ["preconfigured", "high", "v9"],
  ] as const)("retains %s home mode with effort %s in %s", (homeMode, claudeEffort, version) => {
    const value = buildNativeExecutionInput({
      companyId: "company", runId: "run", agentId: "agent",
      issue: { id: "issue", identifier: "CLA-1", title: "Useful output", description: null, workMode: "standard" },
      taskPrompt: "Create the requested file.",
      workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider: "acpx", acpxAgent: "claude", model: "claude-opus-5-5",
      acpxPermissionMode: "approve-all", homeMode, claudeEffort,
      completionContract: { id: "contract", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Create a file", criteria: [{ id: "output", requirement: "Create the file" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    expect(value.schema).toBe(`paperclip.native-execution-input.${version}`);
    if (version !== "v5") expect(value).toHaveProperty("homeMode", homeMode);
    if (claudeEffort) expect(value.provider).toHaveProperty("claudeEffort", claudeEffort);
    expect(JSON.stringify(buildNativeModelEnvelope(value))).not.toContain("claudeEffort");
  });
  it.each([
    ["isolated", undefined, undefined, "v5"], ["isolated", "high", true, "v10"], ["isolated", undefined, false, "v10"],
  ] as const)("retains %s home mode with effort %s and search policy %s in %s", (homeMode, grokEffort, grokDisableWebSearch, version) => {
    const value = buildNativeExecutionInput({
      companyId: "company", runId: "run", agentId: "agent",
      issue: { id: "issue", identifier: "CLA-1", title: "Useful output", description: null, workMode: "standard" },
      taskPrompt: "Create the requested file.",
      workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider: "acpx", acpxAgent: "grok", model: "grok-4.7",
      acpxPermissionMode: "approve-all", homeMode, grokEffort, grokDisableWebSearch,
      completionContract: { id: "contract", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Create a file", criteria: [{ id: "output", requirement: "Create the file" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    expect(value.schema).toBe(`paperclip.native-execution-input.${version}`);
    if (version !== "v5") expect(value).toHaveProperty("homeMode", homeMode);
    if (grokEffort) expect(value.provider).toHaveProperty("grokEffort", grokEffort);
    if (grokDisableWebSearch !== undefined) expect(value.provider).toHaveProperty("grokDisableWebSearch", grokDisableWebSearch);
    expect(JSON.stringify(buildNativeModelEnvelope(value))).not.toContain("grokEffort");
  });
});

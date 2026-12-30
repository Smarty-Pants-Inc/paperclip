import { expect, it } from "vitest";
import type { AskUserQuestionsInteraction } from "@paperclipai/shared";
import { resolveQualifiedAcpxProfile } from "../../vendor/paperclip-runner/index.js";
import { buildQuestionResponseDeliveryEnvelope } from "../question-response-delivery.js";
import { nativeSha256 } from "./canonical.js";
import { nativeCompletionContractSha256, NATIVE_COMPLETION_CONTRACT_SCHEMA, NATIVE_COMPLETION_POLICY_VERSION } from "./completion-contracts.js";
import { nativePlanWaitFromFacts, type PlanWaitFacts } from "./native-plan-wait.js";

const binding = { companyId: "studio", issueId: "proof", agentId: "printer", runId: "run" };
const plan = `plan-${"b".repeat(64)}`;
const delivery = { sourceEventId: "runner:32", sourceSeq: 32, ordinal: 0 };
const completed = { status: "completed", error: null };

function event(seq: number, eventType: string, payload: object, fields: Record<string, unknown> = {}) {
  const prpEvent = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", runId: binding.runId,
    sourceInstanceId: "driver", sourceEventId: `driver:run:${seq}`, sourceSeq: seq, normalizedSessionId: "session", turnId: "turn",
    emittedAt: new Date(seq).toISOString(), eventType, payload, ...fields };
  return { ...binding, seq, eventType, payload: { prpEvent }, sourceInstanceId: prpEvent.sourceInstanceId,
    sourceSeq: prpEvent.sourceSeq, sourceEventId: prpEvent.sourceEventId, protocolSchemaVersion: 1, sourcePayloadSha256: nativeSha256(prpEvent) };
}

function acceptedPlan(...ends: ReturnType<typeof event>[]): PlanWaitFacts {
  const contract = { id: "contract", schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: NATIVE_COMPLETION_POLICY_VERSION,
    risk: "low", completionAuthority: "agent_claim_policy", contractJson: { revision: "draft", criteria: [{ id: "colour" }] } };
  const digest = nativeCompletionContractSha256(contract);
  const model = "gpt-5.6-luna[context=272k,reasoning=medium,fast=false]";
  const provider = { kind: "acpx", agent: "cursor", mode: "plan", model, profile: resolveQualifiedAcpxProfile("cursor", model) };
  const input = { schema: "paperclip.question_set.v1", questions: [{ id: plan, prompt: "Use the revised cover?", required: true,
    answerMode: "single_select", options: ["accept", "reject", "cancel"].map(id => ({ id, label: id })) }] };
  const interaction = { ...binding, id: "question", sourceRunId: binding.runId, createdByAgentId: binding.agentId, kind: "ask_user_questions",
    status: "answered", continuationPolicy: "none", resolvedByUserId: "reader", resolvedByAgentId: null, resolvedAt: new Date(1),
    idempotencyKey: "paperclip-runner-question:run:request", payload: { runtimeRequestId: "request", questionSet: input },
    result: { version: 1, answers: [{ questionId: plan, optionIds: ["accept"] }] } };
  const envelope = buildQuestionResponseDeliveryEnvelope(interaction as unknown as AskUserQuestionsInteraction);
  const tool = { schema: "paperclip.tool.execution.v1", executionId: "cover", transport: "builtin", operation: "execute" };
  return {
    binding, contract: { ...contract, canonicalSha256: digest },
    run: { ...binding, id: binding.runId, nativeIssueId: binding.issueId, status: "running", runtimeMode: "native", runnerInstanceId: "driver",
      completionContractId: contract.id, completionContractSha256: digest, runnerProfileJson: { nativeExecutionInput: { binding, provider,
        session: { normalizedSessionId: "session" }, completionContract: { id: contract.id, sha256: digest, contract: contract.contractJson } } } },
    events: [
      event(2, "runtime_request.created", { request: { schema: "paperclip.runtime_request.v2", status: "pending", type: "input",
        requestKind: "runtime", requestId: "request", turnId: "turn", itemId: "cover", input,
        origin: { provider: "cursor", method: "cursor/create_plan", adapter: "acpx-runtime-sidecar" } } }),
      event(3, "tool.execution.started", { ...tool, status: "running" }),
      event(4, "runtime_request.resolved", { requestId: "request", turnId: "turn", action: "submit", response: envelope.response }),
      event(5, "tool.execution.completed", { ...tool, status: "completed" }), ...ends,
    ],
    interactions: [{ interaction, delivery: { ...binding, id: "delivery", interactionId: interaction.id, sourceRunId: binding.runId,
      targetRunId: binding.runId, targetTurnId: "turn", status: "delivered", deliveryMode: "steered", acknowledgedAt: new Date(2),
      payloadSha256: nativeSha256(envelope) } }] as unknown as PlanWaitFacts["interactions"],
  };
}

const first = event(6, "turn.completed", completed, { runnerDelivery: delivery });
const replay = (fields: Record<string, unknown> = {}) => event(7, "turn.completed", completed, { runnerDelivery: delivery, ...fields });

it.each([0, 1])("keeps the accepted plan waiting for the next reader (output position %i)", ordinal => {
  const original = nativePlanWaitFromFacts(acceptedPlan(first));
  expect(original?.result.reportedWorkDisposition).toBe("yielded");
  const next = nativePlanWaitFromFacts(acceptedPlan(first, replay({ runnerDelivery: { ...delivery, ordinal } })));
  expect(next?.source.terminalEventId).toBe("driver:run:7");
  expect(next?.source.planRevision).toBe(plan);
  expect(next?.result).toEqual(original!.result);
});

it.each([
  ["changed outcome", event(7, "turn.completed", { status: "failed" }, { runnerDelivery: delivery })],
  ["native error", event(7, "turn.completed", { ...completed, error: "failed" }, { runnerDelivery: delivery })],
  ["different turn", replay({ turnId: "other" })],
  ["failed end", event(7, "turn.failed", { status: "failed" }, { runnerDelivery: delivery })],
  ["different event", replay({ runnerDelivery: { ...delivery, sourceEventId: "runner:other" } })],
  ["different sequence", replay({ runnerDelivery: { ...delivery, sourceSeq: 33 } })],
  ["missing delivery", event(7, "turn.completed", completed)],
  ["changed payload", event(7, "turn.completed", { ...completed, awaitingProviderTurn: true }, { runnerDelivery: delivery })],
  ["reused driver number", replay({ sourceSeq: 6 })],
  ["reused driver id", replay({ sourceEventId: first.sourceEventId })],
  ["unverified row", { ...replay(), sourcePayloadSha256: null }],
] as const)("does not treat a second end as a replay: %s", (_reason, other) => {
  const facts = acceptedPlan(first);
  facts.events.push(other);
  expect(nativePlanWaitFromFacts(facts)).toBeNull();
});

it.each([undefined, { ...delivery, sourceEventId: "" }, { ...delivery, sourceSeq: 0 }])(
  "does not merge unnamed or invalid deliveries (%j)", runnerDelivery => {
    const original = event(6, "turn.completed", completed, { runnerDelivery });
    expect(nativePlanWaitFromFacts(acceptedPlan(original, replay({ runnerDelivery })))).toBeNull();
  },
);

it("keeps an earlier turn separate but rejects a conflicting end after the plan", () => {
  const facts = acceptedPlan(first);
  facts.events.unshift(event(1, "turn.completed", completed, { turnId: "earlier" }));
  expect(nativePlanWaitFromFacts(facts)?.source.turnId).toBe("turn");
  const other = event(6, "turn.completed", completed, { runnerDelivery: delivery, turnId: "other" });
  expect(nativePlanWaitFromFacts(acceptedPlan(other, replay()))).toBeNull();
});

it("does not join ends across intervening work", () => {
  const later = event(8, "turn.completed", completed, { runnerDelivery: delivery });
  expect(nativePlanWaitFromFacts(acceptedPlan(first, event(7, "turn.started", {}), later))).toBeNull();
});

it.each(["failed", "cancelled", "interrupted"])("does not turn a previous %s into success", status => {
  const other = event(6, `turn.${status}`, { status }, { runnerDelivery: delivery });
  expect(nativePlanWaitFromFacts(acceptedPlan(other, replay()))).toBeNull();
});

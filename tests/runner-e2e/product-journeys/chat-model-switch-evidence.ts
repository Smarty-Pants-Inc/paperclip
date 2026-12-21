import { chatContinuityIssueId } from "./chat-continuity-evidence.js";
import { isValidNativePrpEnvelope } from "../native-event-envelope.js";
import { nativeFinalReplyEvents, type BoundTaskFinalReply } from "../native-task-reply.js";

type Row = Record<string, any>;
export interface Route {
  connectionId: string; grantId: string; protocol: "messages" | "responses"; model: string; level: string;
}
export interface Scope {
  companyId: string; agentId: string; userId: string; environmentId: string; issueId: string;
  task: boolean; home: Route; visit: Route; dog: string; word: string; first: string; question: string;
}

const present = (value: unknown): value is string => typeof value === "string" && value.length > 0;
const count = (value: number) => Number.isSafeInteger(value) && value >= 0;

// Keep only the fields needed to audit a turn, not the prompt, environment or account identity.
export function turnReceipt(run: Row, events: Row[], sentAt: number, reply: BoundTaskFinalReply) {
  const context = run.contextSnapshot, profile = run.runnerProfileJson;
  const provider = profile?.nativeExecutionInput?.provider;
  const account = context?.aiConnection, selection = context?.aiSelection, usage = run.usageJson;
  const tools = events.filter(event => event.eventType === "tool.execution.completed").map(event => {
    const prp = event.payload?.prpEvent, payload = prp?.payload;
    return { seq: event.seq, name: payload?.name, operation: payload?.operation, status: payload?.status,
      bound: event.runId === run.id && event.agentId === run.agentId && event.companyId === run.companyId
        && prp?.runId === run.id && prp.eventType === event.eventType && prp.sourceKind === "runner"
        && isValidNativePrpEnvelope(prp, event.protocolSchemaVersion),
      output: payload?.name === "read" && typeof payload.output === "string" && /^Stone[a-f0-9]{16}$/.test(payload.output.trim())
        ? payload.output.trim() : null };
  });
  const final = nativeFinalReplyEvents(events, run)[0];
  const completed = events.find(event => event.seq === final?.seq);
  const itemId = completed?.payload?.prpEvent?.itemId;
  const firstDelta = itemId && events.find(event => event.eventType === "item.delta"
    && event.payload?.prpEvent?.itemId === itemId && event.runId === run.id);
  const firstReplyAt = (firstDelta || completed)?.createdAt;
  return {
    runId: run.id, agentId: run.agentId, companyId: run.companyId, issueId: chatContinuityIssueId(run),
    environmentId: context?.paperclipEnvironment?.id, wakeCommentId: context?.wakeCommentId,
    nativeSessionId: run.nativeSessionId, sessionIdBefore: run.sessionIdBefore, sessionIdAfter: run.sessionIdAfter,
    pack: profile?.nativeProviderPackAdmission?.providerPackDigest,
    committed: run.status === "succeeded" && run.runtimeMode === "native" && run.nativePhase === "committed"
      && !profile?.nativeProviderStateUnsaved && !events.some(e => e.eventType === "native.post_result_failure"),
    source: selection?.source, routeKind: selection?.routeKind, protocol: selection?.protocol, grantScope: selection?.grantScope,
    selectedModel: selection?.model, selectedLevel: selection?.level, selectedGrant: selection?.grantId,
    selectedConnection: selection?.connectionId, act: selection?.personPick?.act, chooser: selection?.personPick?.userId,
    grantId: account?.grantId, connectionId: account?.connectionId, provider: account?.provider,
    responsible: account?.responsibleUserId, driver: provider?.kind, model: provider?.model, level: provider?.piRpcThinkingLevel,
    receipt: { id: usage?.accountingReceiptId, ready: usage?.accountingReceiptReady, source: usage?.accountingReceiptSourceId,
      receivedAt: usage?.accountingReceiptReceivedAt, model: usage?.model, provider: usage?.provider,
      billingType: usage?.billingType, input: usage?.inputTokens, output: usage?.outputTokens,
      cacheRead: usage?.cachedInputTokens, cacheWrite: usage?.cacheWriteTokens, costUsd: usage?.costUsd },
    sentAt, firstReplyAt, secondsToReply: (Date.parse(firstReplyAt) - sentAt) / 1000,
    timingSource: firstDelta ? "reply delta" : "reply completed", tools,
    toolStarted: events.some(event => event.eventType === "tool.execution.started"),
    reply: { anchor: reply.anchor, body: reply.body, source: reply.source, runId: reply.runId },
  };
}
export type Turn = ReturnType<typeof turnReceipt>;

export function firstRead(t: Turn, word: string) {
  return t.committed && t.reply.body.trim() === "read" && t.tools.length === 1
    && t.tools.every(tool => tool.bound && tool.name === "read" && tool.status === "completed" && tool.output === word);
}

export function gradeSwitch(scope: Scope, turns: Turn[], comments: Row[], issue: Row, dividers: string[], fresh: boolean) {
  const [first, second, third] = turns;
  const board = comments.filter(row => row.authorUserId);
  const exact = turns.length === 3 && new Set(turns.map(t => t.runId)).size === 3
    && issue.id === scope.issueId && issue.companyId === scope.companyId && issue.assigneeAgentId === scope.agentId
    && issue.createdByUserId === scope.userId && (scope.task ? issue.responsibleUserId === scope.userId
      && issue.description === scope.first : issue.conversationUserId === scope.userId
      && issue.conversationAgentId === scope.agentId && issue.conversationSessionGeneration === 0)
    && board.length === (scope.task ? 2 : 3)
    && new Set(board.map(row => row.id)).size === board.length
    && board.every((row, i) => row.authorUserId === scope.userId && row.companyId === scope.companyId && row.issueId === scope.issueId
      && row.body.trim() === (!scope.task && i === 0 ? scope.first : scope.question)
      && row.id === turns[i + Number(scope.task)]!.wakeCommentId)
    && turns.every(t => t.committed && t.issueId === scope.issueId && t.companyId === scope.companyId
      && t.agentId === scope.agentId && t.environmentId === scope.environmentId && t.reply.runId === t.runId);
  const recall = !!first && firstRead(first, scope.word) && [second, third].every(t => t && !t.toolStarted && !t.tools.length
    && t.reply.body.includes(scope.dog) && t.reply.body.includes(scope.word));
  const same = first && present(first.nativeSessionId) && present(first.sessionIdAfter) && turns.length === 3
    && turns.every(t => t.nativeSessionId === first.nativeSessionId && t.sessionIdAfter === first.sessionIdAfter);
  const admission = turns.length === 3 && turns.every((t, index) => {
    const route = index === 1 ? scope.visit : scope.home;
    return t.driver === "pi_rpc" && t.source === (index === 1 ? "person_pick" : "agent_default")
      && t.routeKind === "gateway" && t.protocol === route.protocol && t.grantScope === "company"
      && t.responsible === scope.userId && t.provider === (index === 1 ? "openai" : "anthropic")
      && t.connectionId === route.connectionId && t.selectedConnection === route.connectionId
      && t.grantId === route.grantId && t.selectedGrant === route.grantId
      && t.model === route.model && t.level === route.level && t.selectedModel === route.model && t.selectedLevel === route.level
      && (index === 0 || t.chooser === scope.userId && t.act === (index === 1 ? "pick" : "reset"));
  });
  const usage = turns.length === 3 && new Set(turns.map(t => t.receipt.id)).size === 3
    && turns.every(t => t.receipt.ready === true && present(t.receipt.id) && t.receipt.model === t.model
      && t.receipt.provider === t.provider
      && count(t.receipt.input) && t.receipt.input > 0 && count(t.receipt.output) && t.receipt.output > 0
      && count(t.receipt.cacheRead) && count(t.receipt.cacheWrite)
      && Number.isFinite(t.secondsToReply) && t.secondsToReply >= 0);
  return [
    { id: "switch-owned-turns", passed: exact && fresh },
    { id: "switch-tool-recall", passed: recall },
    { id: "switch-session", passed: Boolean(same) },
    { id: "switch-dividers", passed: dividers.length === 2 && dividers[0] === second?.runId && dividers[1] === third?.runId },
    { id: "switch-admission", passed: admission },
    { id: "switch-usage", passed: usage },
  ];
}

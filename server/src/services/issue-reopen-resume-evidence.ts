import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Carries the comment route's reopen-for-resume evidence into issueService.update
 * so the durable evidence row commits in the same transaction as the status write.
 */
export type IssueReopenResumeEvidence = {
  issueId: string;
  reopenedFrom: string;
  actorType: "agent" | "user" | "system" | "plugin";
  actorId: string;
  agentId?: string | null;
  runId?: string | null;
  agentApiKeyId?: string | null;
};

const storage = new AsyncLocalStorage<IssueReopenResumeEvidence>();

export function withIssueReopenResumeEvidence<T>(
  evidence: IssueReopenResumeEvidence,
  run: () => Promise<T>,
): Promise<T> {
  return storage.run(evidence, run);
}

export function readIssueReopenResumeEvidence(issueId: string) {
  const evidence = storage.getStore();
  return evidence?.issueId === issueId ? evidence : undefined;
}

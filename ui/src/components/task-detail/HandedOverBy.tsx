import type { Agent, Issue } from "@paperclipai/shared";
import { Link } from "@/lib/router";
import { formatDateTime } from "@/lib/utils";

/** "Ann's agent for Ann on Dec 22, 2026, 4:57 AM": which agent gave the task to another person's main agent, for whom, and when. */
export function HandedOverBy({ issue, agents, userLabel }: {
  issue: Pick<Issue, "handedOverAt" | "handedOverByAgentId" | "handedOverByUserId">;
  agents: Iterable<Pick<Agent, "id" | "name">> | undefined;
  userLabel: (userId: string) => string | null;
}) {
  if (!issue.handedOverAt || !issue.handedOverByAgentId) return null;
  const agent = [...agents ?? []].find(candidate => candidate.id === issue.handedOverByAgentId);
  const person = issue.handedOverByUserId ? userLabel(issue.handedOverByUserId) : null;
  return <>
    <Link to={`/agents/${issue.handedOverByAgentId}`} className="hover:underline">{agent?.name ?? "An agent"}</Link>
    {person ? ` for ${person === "You" ? "you" : person}` : ""}
    {` on ${formatDateTime(issue.handedOverAt)}`}
  </>;
}

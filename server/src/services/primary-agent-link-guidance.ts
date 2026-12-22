import { and, asc, desc, eq } from "drizzle-orm";
import { primaryAgentLinkMessages, primaryAgentLinks, type Db } from "@paperclipai/db";
import { PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { evaluatePrimaryAgentLink } from "./primary-agent-links.js";

const SEND = "POST /api/agents/me/primary-agent-links";

/** The name an admin or the person gave the other company, as data in a sentence. */
const named = (label: string | null) => label ? `their other company ${JSON.stringify(label.slice(0, 120))}` : "their other company";

/**
 * What a person's primary agent needs in order to use their links. In the link's thread: how an answer reaches the other
 * agent. In the person's chat: that the link is there. It rides on the per-task prompt and is rebuilt from the rows at
 * every wake, because native agents do not receive the paperclip skill. Null for every other agent and task, and for a
 * link that may not be used now. It holds no message text.
 */
export async function loadPrimaryAgentLinkGuidance(db: Db, input: {
  companyId: string;
  agentId: string;
  issue: { id: string; originKind: string | null; assigneeAgentId: string | null; conversationAgentId: string | null; conversationUserId: string | null };
}): Promise<string | null> {
  const { companyId, agentId, issue } = input;
  const thread = issue.originKind === PRIMARY_AGENT_LINK_ORIGIN_KIND && issue.assigneeAgentId === agentId;
  const chatPerson = issue.conversationAgentId === agentId ? issue.conversationUserId : null;
  if (!thread && !chatPerson) return null;
  const halves = await db.select({ id: primaryAgentLinks.id, userId: primaryAgentLinks.userId, label: primaryAgentLinks.peerCompanyLabel })
    .from(primaryAgentLinks)
    .where(and(
      eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.primaryAgentId, agentId),
      thread ? eq(primaryAgentLinks.threadIssueId, issue.id) : eq(primaryAgentLinks.userId, chatPerson!),
    )).orderBy(asc(primaryAgentLinks.madeAt), asc(primaryAgentLinks.id)).limit(10);
  const usable: typeof halves = [];
  for (const half of halves) {
    const evaluation = await evaluatePrimaryAgentLink(db, companyId, half.id, { record: false });
    if (evaluation && evaluation.blocks.length === 0) usable.push(half);
  }
  if (usable.length === 0) return null;
  if (!thread) {
    return [
      "Your person also has a primary agent elsewhere, and you can write to it:",
      ...usable.map((half) => `- in ${named(half.label)}: \`${SEND}/${half.id}/messages\``),
      "Send `{\"body\": \"...\", \"idempotencyKey\": \"<new for each message>\"}`, and only when your person wants something from there. "
        + "Tell your person that you have asked, and link the task the call names as `threadIssueId`: the answer comes there, in a private task that only the two of you read.",
    ].join("\n");
  }
  const half = usable[0]!;
  const [newest] = await db.select({ messageId: primaryAgentLinkMessages.messageId }).from(primaryAgentLinkMessages)
    .where(and(eq(primaryAgentLinkMessages.companyId, companyId), eq(primaryAgentLinkMessages.linkId, half.id), eq(primaryAgentLinkMessages.direction, "inbound")))
    .orderBy(desc(primaryAgentLinkMessages.createdAt), desc(primaryAgentLinkMessages.id)).limit(1);
  return [
    `This private task holds the messages between you and your person's primary agent in ${named(half.label)}. Your person and you read it here; the other agent does not: a comment or a final answer in this task stays in this company.`,
    `- To answer or ask it something: \`${SEND}/${half.id}/messages\` with \`{"body": "...", "idempotencyKey": "<new for each message>"${newest ? `, "inReplyToMessageId": "${newest.messageId}"` : ""}}\`.${newest ? " That id is its newest message." : ""}`,
    "- When its message asks for something, send the answer that way before you finish. Send nothing for thanks or a mere confirmation.",
    "- When it brings what your person asked for, say it here in one clear comment: they read this task. Do not copy it to your chat or another task; others in this company may read those.",
  ].join("\n");
}

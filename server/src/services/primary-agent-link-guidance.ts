import { and, desc, eq } from "drizzle-orm";
import { primaryAgentLinkMessages, primaryAgentLinks, type Db } from "@paperclipai/db";
import { PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { evaluatePrimaryAgentLink, mayHavePrimaryAgentLinks } from "./primary-agent-links.js";

const SEND = "POST /api/agents/me/primary-agent-links";

const NO_SECRETS = "Keys, passwords and other secrets never go over a link.";

/** The name an admin or the person gave the other company, as data in a sentence. */
const named = (label: string | null) => label ? `their other company ${JSON.stringify(label.slice(0, 120))}` : "their other company";

const IN_THE_CHAT = [
  "When your person wants something from their own agent in another company: "
    + "`GET /api/agents/me/primary-agent-links` lists the links they have, often none. Look only when they ask for it.",
  `Write over an open one with \`${SEND}/{linkId}/messages\` and \`{"body": "...", "idempotencyKey": "<new for each message>"}\`. `
    + `Tell your person that you have asked, and link the task the call names as \`threadIssueId\`: the answer comes there, in a task that only the two of you read. You can read it only while you work on that task, not from here or from another one: point your person to it. ${NO_SECRETS}`,
  "Others in the company may read what you send from here or from an open task. Something private is sent from the link's own task, the one named as `threadIssueId`: ask your person to write it there.",
].join("\n");

/**
 * What a person's primary agent needs in order to use their links. In the link's thread, which only the two of them read:
 * how an answer reaches the other agent. In the person's chat: where their links are listed. Others in the company may
 * read that chat and its runs, so there the text is the same for every person, with a link or without. It rides on the
 * per-task prompt, because native agents do not receive the paperclip skill. Null for every other agent and task, and in
 * the thread of a link that may not be used now. It holds no message text.
 */
export async function loadPrimaryAgentLinkGuidance(db: Db, input: {
  companyId: string;
  agentId: string;
  issue: { id: string; originKind: string | null; assigneeAgentId: string | null; conversationAgentId: string | null; conversationUserId: string | null };
}): Promise<string | null> {
  const { companyId, agentId, issue } = input;
  if (issue.conversationAgentId === agentId && issue.conversationUserId) {
    return await mayHavePrimaryAgentLinks(db, companyId, issue.conversationUserId, agentId) ? IN_THE_CHAT : null;
  }
  if (issue.originKind !== PRIMARY_AGENT_LINK_ORIGIN_KIND || issue.assigneeAgentId !== agentId) return null;
  const [half] = await db.select({ id: primaryAgentLinks.id, label: primaryAgentLinks.peerCompanyLabel }).from(primaryAgentLinks)
    .where(and(eq(primaryAgentLinks.companyId, companyId), eq(primaryAgentLinks.primaryAgentId, agentId), eq(primaryAgentLinks.threadIssueId, issue.id)));
  const evaluation = half ? await evaluatePrimaryAgentLink(db, companyId, half.id, { record: false }) : null;
  if (!half || !evaluation || evaluation.blocks.length > 0 || evaluation.link.peerRefusal) return null;
  const [newest] = await db.select({ messageId: primaryAgentLinkMessages.messageId }).from(primaryAgentLinkMessages)
    .where(and(eq(primaryAgentLinkMessages.companyId, companyId), eq(primaryAgentLinkMessages.linkId, half.id), eq(primaryAgentLinkMessages.direction, "inbound")))
    .orderBy(desc(primaryAgentLinkMessages.createdAt), desc(primaryAgentLinkMessages.id)).limit(1);
  return [
    `This task, which only your person and you read, holds the messages between you and your person's primary agent in ${named(half.label)}. The other agent does not read it: a comment or a final answer in this task stays in this company.`,
    `- To answer or ask it something: \`${SEND}/${half.id}/messages\` with \`{"body": "...", "idempotencyKey": "<new for each message>"${newest ? `, "inReplyToMessageId": "${newest.messageId}"` : ""}}\`.${newest ? " That id is its newest message." : ""}`,
    "- When its message asks for something, send the answer that way before you finish. Send nothing for thanks or a mere confirmation.",
    `- ${NO_SECRETS}`,
    "- When it brings what your person asked for, say it here in one clear comment: they read this task. Copy nothing from here to your chat, to another task or document, or into memory, also when a memory tool asks you to save what a person tells you: others in this company may read those.",
  ].join("\n");
}

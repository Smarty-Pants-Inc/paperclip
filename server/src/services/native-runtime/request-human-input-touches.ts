import { ITEM_TOUCHES } from "@paperclipai/shared";

const DESCRIPTION = "What saying yes to this card touches. money: a payment, a purchase or anything that costs something, also inside a "
  + "confirmation. words_leaving_the_org: text or files that go to somebody outside. access: a right, a key, a password, a sign-in or a "
  + "connection. deleting: data or work that is gone afterwards. none_of_these: none of the four; it stands alone. Name every value that is "
  + "true of this card, whatever its kind.";

const SENTENCE = " Say in touches what saying yes to the card touches, by its true value each time, also for suggested tasks and repository "
  + "access: the person's own agent answers a card about money, words that leave the organization, access or deleting only with that "
  + "person's own words. A card with one of these four that names nobody is for people only, whatever resolverPolicy says. If another agent "
  + "may decide this, name that agent: with call_api, POST /api/issues/{id}/interactions, addresseeAgentId. When a person types their answer "
  + "to such a card and recording it is refused, or you do not record it, tell them where they wrote it: \"This card is still open. Please "
  + "decide on the card itself.\"";

/**
 * Ours. The tool as an agent is given it: with the field in which it says what its card touches. Only here, in the list that
 * the server gives out: the shared catalogue also describes calls that were saved before the field existed.
 *
 * It is required when the program of this run is Pi, which reads this list anew for every process, so a conversation from
 * before the field can send it. A program that may keep the list its conversation began with could never send it and would be
 * stuck; there it is optional, and a card without it is reserved for the person's own words.
 */
export function withTouches(tool: Record<string, unknown>, runProvider: string | undefined): Record<string, unknown> {
  const required = runProvider === "pi_rpc";
  const schema = tool.inputSchema as { required?: string[]; properties?: Record<string, unknown> };
  const text = String(tool.description);
  return {
    ...tool,
    // Agents copy the example calls, so those that must send the field see it in each of them.
    description: (required ? text.replaceAll('"continuationPolicy":"wake_assignee', '"touches":["none_of_these"],"continuationPolicy":"wake_assignee')
      : `${text} Add touches to each of these calls.`) + SENTENCE,
    inputSchema: {
      ...schema,
      ...(required ? { required: [...(schema.required ?? []), "touches"] } : {}),
      properties: { ...schema.properties, touches: { type: "array", minItems: 1, items: { type: "string", enum: [...ITEM_TOUCHES] }, description: DESCRIPTION } },
    },
  };
}

/** What a call says its card touches. Suggested tasks and repository access keep no mark: the first has none yet, the second is the person's already. */
export function touchesOfCall(input: Record<string, unknown>): { touches?: unknown } {
  if (input.touches === undefined || input.interactionKind === "suggest_tasks" || input.interactionKind === "project_git_authorization") return {};
  return { touches: input.touches };
}

import type { ClientScopes } from "@paperclipai/shared";

/**
 * The kind of sign-in that sent a message in a person's chat with an agent. The comment routes save it on the message
 * when it is sent (issue_comments.sender_credential), from the request's authenticated actor: no request sets it. After
 * that it is only cleared, when another kind of sign-in edits the message or adds a file to it. A message is written as
 * the person whichever of these sent it, so a check that needs the person's own word reads this mark by its own rule. A
 * message with no mark (another sender, or one from before the mark existed) is nobody's word.
 */
export const MESSAGE_CREDENTIALS = [
  /** The person, in a browser session. */
  "session",
  /** The person, in a Cloud workspace session. */
  "cloud_tenant",
  /** A support login in a Cloud workspace. */
  "cloud_support",
  /** The implicit local board's own person. */
  "local_implicit",
  /** A board key of the person's with full access. */
  "board_key",
  /** A board key limited to some channels or actions. */
  "board_key_limited",
  /** An assistant the person connected (public MCP). */
  "mcp_oauth",
] as const;

export type MessageCredential = (typeof MESSAGE_CREDENTIALS)[number];

/** Whether a board key's scopes limit it to some channels or actions. The company routes refuse such a key. */
export function boardKeyIsLimited(scopes: ClientScopes | null | undefined): boolean {
  if (!scopes) return false;
  return Array.isArray(scopes.channels)
    || (Array.isArray(scopes.actions) && !scopes.actions.some((action) => action.trim() === "*"));
}

/** The mark for a message that this request sends, or null when no person's sign-in sends it. */
export function messageCredentialOf(actor: {
  type?: string | null;
  source?: string | null;
  supportSession?: boolean;
  keyScopes?: ClientScopes | null;
}): MessageCredential | null {
  if (actor.type !== "board") return null;
  switch (actor.source) {
    case "session":
    case "cloud_tenant":
      return actor.supportSession === true ? "cloud_support" : actor.source;
    case "board_key":
      return boardKeyIsLimited(actor.keyScopes) ? "board_key_limited" : "board_key";
    case "local_implicit":
    case "mcp_oauth":
      return actor.source;
    default:
      return null;
  }
}

/**
 * A message's row without its mark, for every answer or export that carries the row. How a person signed in to write a
 * message is theirs; the mark is for the server's own checks.
 */
export function withoutSenderCredential<T extends object>(comment: T): T {
  if (!("senderCredential" in comment)) return comment;
  const visible = { ...comment };
  delete (visible as { senderCredential?: unknown }).senderCredential;
  return visible;
}

const MAY_ANSWER: ReadonlySet<string> = new Set<MessageCredential>([
  "session", "cloud_tenant", "cloud_support", "local_implicit", "board_key",
]);

/**
 * Whether the sign-in that sent the message could itself answer the person's cards and approvals. An assistant
 * connection has no tool for it, and a limited board key is refused by the answer routes.
 */
export function credentialMayAnswer(credential: string | null | undefined): boolean {
  return Boolean(credential && MAY_ANSWER.has(credential));
}

/**
 * Whether the person sent the message themself, signed in: the saved form of `isSignedInPerson`
 * (routes/primary-agent-listing.ts). An act over a primary agent link counts no other message, as it reaches another
 * company, which a key, an assistant or a support login for this one does not.
 */
export function credentialIsSignedInPerson(credential: string | null | undefined): boolean {
  return credential === "session" || credential === "cloud_tenant";
}

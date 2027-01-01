import { isRetiredComposioConnection, isGoogleWorkspaceConnectionConfig, isGoogleWorkspaceConnectorProfileId, isGoogleWorkspaceSourceTemplateKey, type AiSignInRemoval, type ManagedGoogleAccessRemoval, type ToolConnection } from "@paperclipai/shared";
import type { ToastAction, ToastInput, ToastTone } from "../../context/ToastContext";

export const GOOGLE_THIRD_PARTY_ACCESS_URL = "https://myaccount.google.com/connections";

export const GOOGLE_CONTENT_DELETION_NOTICE =
  "Paperclip then deletes what agents read from Google through it: saved tool results and the transcripts of runs that used it. This starts at once. Paperclip waits for runs that are still working, and keeps trying until every step succeeds. Comments, documents and files that agents wrote into tasks stay.";

export function googleContentDeletionNotice(disabled?: boolean) {
  return disabled
    ? "Saved tool results and run transcripts are kept. Deletion is switched off on this server, so the case is raised for a decision instead."
    : GOOGLE_CONTENT_DELETION_NOTICE;
}

export interface GoogleAccessRemovalNotice {
  body: string;
  tone: ToastTone;
  action?: ToastAction;
}

const openGoogleAccountConnections: ToastAction = {
  label: "Open Google account connections",
  onClick: () => { window.open(GOOGLE_THIRD_PARTY_ACCESS_URL, "_blank", "noopener,noreferrer"); },
};

export function googleAccessRemovalNotice(
  providerAccess: ManagedGoogleAccessRemoval | null | undefined,
  removed: "connection" | "credentials" = "connection",
): GoogleAccessRemovalNotice | null {
  if (providerAccess?.provider !== "google") return null;
  if (providerAccess.result === "ended") {
    return { tone: "success", body: "Paperclip's access to this Google account was also ended at Google." };
  }
  if (providerAccess.result === "ended_unconfirmed") {
    return {
      tone: "info",
      body: "Paperclip's access was ended at Google. If more than one Google account was connected here, check your Google account's third-party connections to be sure.",
      action: openGoogleAccountConnections,
    };
  }
  if (providerAccess.result === "other_connections_remain") {
    return {
      tone: "success",
      body: "Other Paperclip connections still use this Google account, so Google keeps Paperclip's access until you remove those too.",
    };
  }
  if (providerAccess.result === "retrying") {
    return {
      tone: "info",
      body: "Google didn't confirm that Paperclip's access has ended yet. Paperclip will keep trying automatically.",
    };
  }
  return {
    tone: "warn",
    body: `Paperclip removed the ${removed} but couldn't end its access at Google. You can remove Paperclip from your Google account's third-party connections.`,
    action: openGoogleAccountConnections,
  };
}

export function aiSignInRemovalNotice(removal: AiSignInRemoval | null | undefined): GoogleAccessRemovalNotice | null {
  if (removal?.provider !== "google") return null;
  if (removal.savedSignIn === "not_deleted") {
    return { tone: "warn", body: "Paperclip couldn't delete its saved Google sign-in. Disconnect again to retry." };
  }
  const kept = removal.savedSignIn === "kept_shared"
    ? "Another connection still uses this saved Google sign-in, so Paperclip kept it."
    : "Paperclip deleted its saved Google sign-in.";
  return {
    tone: "info",
    body: `${kept} The sign-in stays valid at Google until you remove it in your Google account's third-party connections. Removing it there also signs this Google account out of Antigravity everywhere.`,
    action: openGoogleAccountConnections,
  };
}

/** Said beside Remove and Disconnect, and afterwards: a key can go on working at the app itself. */
export function keyStillWorksNotice(appName: string): string {
  return `A key or sign-in from ${appName} can still work there until you change or end it at ${appName}.`;
}

/** A connection without a sign-in or a key: nothing can go on working at the app, and nothing has to be entered again. */
export function connectionNeedsNoKey(
  connection: Pick<ToolConnection, "authKind" | "credentialRefs" | "credentialSecretRefs"> | undefined,
): boolean {
  return connection?.authKind === "none" && !connection.credentialRefs?.length && !connection.credentialSecretRefs?.length;
}

/** How to get an app back after its last connection is removed. */
export function connectAgainNotice(needsNoKey: boolean): string {
  return needsNoKey ? "You can connect it again later." : "To connect it again later, sign in or enter a key again.";
}

/** The same for a saved connection. A retired one can only be removed, so nothing is said about connecting it again. */
export function connectAgainAfterRemoval(
  connection: (Parameters<typeof connectionNeedsNoKey>[0] & Pick<ToolConnection, "transport" | "config">) | undefined,
): string | null {
  return connection && isRetiredComposioConnection(connection) ? null : connectAgainNotice(connectionNeedsNoKey(connection));
}

/**
 * Whether removing the connection also ends Paperclip's access at Google. It does for a
 * Google sign-in, through Paperclip's own connector or with another OAuth client. A pasted
 * key and an AI account stay valid at Google.
 */
function removalEndsGoogleAccess(
  connection: Pick<ToolConnection, "authKind" | "connectionPurpose" | "config" | "transportConfig"> | undefined,
  applicationMetadata?: unknown,
): boolean {
  if (connection?.authKind !== "oauth" || connection.connectionPurpose === "ai") return false;
  const oauth = (connection.config?.oauth ?? {}) as Record<string, unknown>;
  const { strategy, connectorProfile } = oauth;
  if (strategy === "paperclip_cloud_connector" || strategy === "paperclip_id_connector") {
    return typeof connectorProfile === "string" && isGoogleWorkspaceConnectorProfileId(connectorProfile);
  }
  const provider = typeof oauth.provider === "string" ? oauth.provider.trim() : "";
  return isGoogleWorkspaceConnectionConfig(connection.config, connection.transportConfig, applicationMetadata)
    || provider.toLowerCase() === "google"
    || isGoogleWorkspaceSourceTemplateKey(provider)
    || ["tokenUrl", "authorizationUrl", "issuer", "revocationUrl", "metadataUrl"].some((field) => isGoogleSignInAddress(oauth[field]));
}

/**
 * Whether a key or a sign-in can go on working at the app once the connection is removed.
 * Everything beside Remove and Disconnect, and the message afterwards, goes by this.
 */
export function removalLeavesKey(
  connection: (Parameters<typeof connectionNeedsNoKey>[0] & Parameters<typeof removalEndsGoogleAccess>[0]) | undefined,
  applicationMetadata?: unknown,
): boolean {
  return !connectionNeedsNoKey(connection) && !removalEndsGoogleAccess(connection, applicationMetadata);
}

/** The addresses by which the server knows a Google sign-in (`resolveGoogleConnectionRevocationTarget`). */
function isGoogleSignInAddress(value: unknown): boolean {
  if (typeof value !== "string" || !URL.canParse(value)) return false;
  return ["oauth2.googleapis.com", "accounts.google.com"].includes(new URL(value).hostname.toLowerCase());
}

export function connectionRemovalToast(input: {
  title: string;
  body: string;
  /** The app to name in the sentence about its key. Left out for chat channels, connection pools and where the removal leaves no key (`removalLeavesKey`). */
  appName?: string;
  /** Follows that sentence: how to connect again. */
  reconnect?: string | null;
  providerAccess: ManagedGoogleAccessRemoval | null | undefined;
  signInRemoval?: AiSignInRemoval | null;
}): ToastInput {
  const googleNotice = googleAccessRemovalNotice(input.providerAccess);
  const notice = googleNotice ?? aiSignInRemovalNotice(input.signInRemoval);
  // Google's notice stands in for the sentence about the key. So does Antigravity's,
  // which says the same, except when it only reports that the sign-in is still saved.
  const noticeStandsIn = googleNotice !== null || (notice !== null && input.signInRemoval?.savedSignIn !== "not_deleted");
  const keyNotice = input.appName && !noticeStandsIn ? keyStillWorksNotice(input.appName) : null;
  return {
    title: input.title,
    body: [input.body, keyNotice, input.reconnect, notice?.body].filter(Boolean).join(" "),
    tone: notice?.tone ?? "success",
    ...(notice?.action ? { action: notice.action } : {}),
  };
}

export function googleAccessRetrySummary(type: "google_access_ended" | "google_access_not_ended", details: Record<string, unknown> | null): string {
  if (type === "google_access_ended") return "Google confirmed that Paperclip's access to this Google account has ended";
  if (details?.result === "other_connections_remain") return "Google kept Paperclip's access because other Paperclip connections use this Google account";
  return "Paperclip stopped trying to end its access at Google without a confirmation";
}

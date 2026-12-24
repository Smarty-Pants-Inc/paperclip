import { isDeepStrictEqual } from "node:util";
import type { AiConnectionBinding } from "@paperclipai/shared";

type ConfigRevision = {
  id: string;
  changedKeys: string[];
  createdAt: Date;
  beforeConfig: Record<string, unknown>;
  afterConfig: Record<string, unknown>;
};

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

/**
 * The person another identity of the same organization-grant account named: `<grant>:<person>:<rest>` against this
 * run's `<grant>:<this person>:<rest>`, the same grant, credential and epoch (or the same token generation) for a
 * different person. Only the shared-audience decision may treat that as this conversation's account.
 */
export function sharedGrantOtherPerson(stored: unknown, current: string): string | null {
  const parts = /^([^:]+):([^:]+):(.+)$/.exec(current);
  if (!parts || typeof stored !== "string") return null;
  const [, grantId, person, rest] = parts;
  const prefix = `${grantId}:`, suffix = `:${rest}`;
  if (!stored.startsWith(prefix) || !stored.endsWith(suffix)) return null;
  const user = stored.slice(prefix.length, stored.length - suffix.length);
  return user.length > 0 && user !== person && !user.includes(":") ? user : null;
}

/** Fork: an account as a run names it. Null: it has no credential to name. Two readers, one form (native-runtime/ordered-way-back.fork.ts). */
export function managedAiSessionIdentity({ connection, grant, agySignIn, person, secret }: { connection: { id: string; config: Record<string, unknown> };
  grant: { id: string }; agySignIn?: unknown; person: string | null; secret: { secretId: string; epoch: number } | null }): string | null {
  const routing = record(record(connection.config.ai).routing);
  const account = agySignIn || routing.auth === "none" ? "no-auth" : routing.kind === "plugin" ? `plugin-ai:${routing.pluginKey}:${connection.id}`
    : secret ? `${secret.secretId}:${secret.epoch}` : null;
  return account && `${grant.id}:${person ?? "shared"}:${account}`;
}

export function managedAiSessionIdentityCompatible(
  stored: unknown,
  sessionIdentity: string,
  credentialIdentity: string,
  // Only for an organization grant whose task-session record allows another person (managed-ai-session-personal-use.ts).
  sharedGrantMigration = false,
): boolean {
  // Legacy token identities can migrate only before any manual replacement.
  // Replacing even the same credential bytes increments the epoch.
  if (stored === sessionIdentity || (sessionIdentity.endsWith(":0") && stored === credentialIdentity)) return true;
  // The same organization account saved for another person, when the caller's record allows it.
  return sharedGrantMigration && (sharedGrantOtherPerson(stored, sessionIdentity) !== null
    || (sessionIdentity.endsWith(":0") && sharedGrantOtherPerson(stored, credentialIdentity) !== null));
}

export function aiConnectionOnlyConfigRevision(revision: ConfigRevision): boolean {
  const withoutBinding = (snapshot: Record<string, unknown>) => {
    const runtimeConfig = { ...record(snapshot.runtimeConfig) };
    delete runtimeConfig.aiConnection;
    return { ...snapshot, runtimeConfig };
  };
  return !isDeepStrictEqual(record(revision.beforeConfig.runtimeConfig).aiConnection, record(revision.afterConfig.runtimeConfig).aiConnection)
    && isDeepStrictEqual(withoutBinding(revision.beforeConfig), withoutBinding(revision.afterConfig));
}

export function aiConnectionRevisionMetadata(revision: ConfigRevision | undefined) {
  return revision ? { id: revision.id, changedKeys: revision.changedKeys, configRevisionAt: revision.createdAt.toISOString() } : null;
}

/** Exact alternative fingerprints, never a category-level exemption. The caller
 * has already authorized the selected account and prepared its credential. */
export function aiConnectionSessionCompatibilityInputs(input: {
  effectiveAdapterConfig: Record<string, unknown>;
  agentRuntimeConfig: unknown;
  agentConfigRevision: unknown;
  issueOverrides: unknown;
  originalIssueOverrides: unknown;
  binding: AiConnectionBinding;
  router: boolean;
  storedIdentity: unknown;
  sessionIdentity: string;
  credentialIdentity: string;
  revisions: readonly ConfigRevision[];
  sharedGrantMigration?: boolean;
}) {
  if (!managedAiSessionIdentityCompatible(input.storedIdentity, input.sessionIdentity, input.credentialIdentity,
    input.sharedGrantMigration)) return [];
  const configs = [input.effectiveAdapterConfig];
  if (input.storedIdentity === input.credentialIdentity && input.sessionIdentity.endsWith(":0")) {
    const managed = { ...record(input.effectiveAdapterConfig.managedAiConnection) };
    delete managed.sessionIdentity;
    managed.identity = input.credentialIdentity;
    configs.push({ ...input.effectiveAdapterConfig, managedAiConnection: managed });
  }
  if (input.sharedGrantMigration) {
    // The saved session's fingerprint names the person it was written for, in both fields.
    const managed = record(input.effectiveAdapterConfig.managedAiConnection);
    const sessionUser = sharedGrantOtherPerson(input.storedIdentity, input.sessionIdentity);
    if (sessionUser) configs.push({ ...input.effectiveAdapterConfig,
      managedAiConnection: { ...managed, responsibleUserId: sessionUser, sessionIdentity: input.storedIdentity } });
    const tokenUser = input.sessionIdentity.endsWith(":0")
      ? sharedGrantOtherPerson(input.storedIdentity, input.credentialIdentity) : null;
    if (tokenUser) {
      const legacy: Record<string, unknown> = { ...managed, responsibleUserId: tokenUser, identity: input.storedIdentity };
      delete legacy.sessionIdentity;
      configs.push({ ...input.effectiveAdapterConfig, managedAiConnection: legacy });
    }
  }
  const variants = [{ agentRuntimeConfig: input.agentRuntimeConfig, agentConfigRevision: input.agentConfigRevision }];
  if (input.router) {
    // Also support bindings saved before revision history was introduced, and
    // responsible-user defaults that resolve to this same authorized grant.
    const bindings = [input.binding, ...("grantId" in input.binding ? [
      { ...input.binding, mode: "shared" }, { ...input.binding, mode: "delegated" },
    ] : []), ...(["subscription", "api_key"] as const).map(method => ({ mode: "responsible_user", provider: input.binding.provider, method }))];
    for (const binding of bindings) {
      variants.push({ agentRuntimeConfig: { ...record(input.agentRuntimeConfig), aiConnection: binding }, agentConfigRevision: input.agentConfigRevision });
    }
    let expectedRuntimeConfig = record(input.agentRuntimeConfig);
    for (let index = 0; index < Math.min(20, input.revisions.length); index++) {
      const revision = input.revisions[index]!;
      if (index === 0 && revision.id !== record(input.agentConfigRevision).id) break;
      if (!isDeepStrictEqual(record(revision.afterConfig.runtimeConfig), expectedRuntimeConfig)) break;
      if (!aiConnectionOnlyConfigRevision(revision)) break;
      // An incomplete bounded history is not sufficient to waive a revision.
      const previous = input.revisions[index + 1];
      if (!previous && input.revisions.length >= 21) break;
      variants.push({ agentRuntimeConfig: record(revision.beforeConfig.runtimeConfig), agentConfigRevision: aiConnectionRevisionMetadata(previous) });
      expectedRuntimeConfig = record(revision.beforeConfig.runtimeConfig);
    }
  }
  const overrides = input.router && !isDeepStrictEqual(input.issueOverrides, input.originalIssueOverrides)
    ? [input.issueOverrides, input.originalIssueOverrides] : [input.issueOverrides];
  return variants.flatMap(variant => {
    const previousMode = record(record(variant.agentRuntimeConfig).aiConnection).mode;
    const modes = input.router
      ? ["responsible_user", "shared", "delegated"].includes(String(previousMode))
        ? [previousMode] : ["responsible_user", "shared", "delegated"]
      : [record(input.effectiveAdapterConfig.managedAiConnection).mode];
    return configs.flatMap(config => modes.flatMap(mode => overrides.map(issueOverrides => ({
      ...variant,
      // Binding mode is also recorded in the managed account attribution.
      // Keep grant, user, credential epoch, and every other setting unchanged.
      effectiveAdapterConfig: { ...config, managedAiConnection: { ...record(config.managedAiConnection), mode } },
      issueOverrides,
    }))));
  });
}

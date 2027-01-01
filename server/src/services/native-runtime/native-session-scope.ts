// Pure scope identity shared by the executor and offline, read-only tools.
// Do not boot the executor or initialize any providers to locate a session.
import { createHash } from "node:crypto";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

export function nativeSessionKey(execution: NativeExecutionInput): string {
  return (
    execution.session.normalizedSessionId ??
    `session-${execution.binding.runId}`
  );
}

export function nativeSessionWorkspaceScope(execution: { binding: Pick<NativeExecutionInput["binding"], "runId" | "executionWorkspaceId">; workspace: NativeExecutionInput["workspace"] }) {
  if ("access" in execution.workspace) return { kind: "none" as const };
  // Projectless local runs use the heartbeat run id as a durable placeholder
  // rather than fabricating an execution_workspaces row. Do not let that
  // per-run placeholder break continuity for the same provider session; the
  // immutable workspace descriptor is the stable identity in that case.
  const transientWorkspace =
    execution.binding.executionWorkspaceId === execution.binding.runId;
  return transientWorkspace
    ? {
        kind: "transient" as const,
        cwd: execution.workspace.cwd,
        repoUrl: execution.workspace.repoUrl,
        repoRef: execution.workspace.repoRef,
        branchName: execution.workspace.branchName,
      }
    : {
        kind: "managed" as const,
        executionWorkspaceId: execution.binding.executionWorkspaceId,
      };
}

function nativeProviderSessionScope(execution: NativeExecutionInput) {
  switch (execution.provider.kind) {
    case "muse":
    case "grok_bot":
    case "openai_dot": return { kind: execution.provider.kind, bindingId: execution.provider.binding.bindingId, generation: execution.provider.binding.bindingGeneration };
    case "claude_managed":
      return {
        kind: execution.provider.kind,
        profileId: execution.provider.managedProfile.profileId,
      };
    case "aws_agentcore":
      return {
        kind: execution.provider.kind,
        profileId: execution.provider.agentCoreProfile.profileId,
      };
    case "azure_foundry":
      return {
        kind: execution.provider.kind,
        profileId: execution.provider.azureFoundryProfile.profileId,
        protocol: execution.provider.azureFoundryProfile.protocol,
      };
    case "acpx":
      return {
        kind: execution.provider.kind,
        agent: execution.provider.agent,
        profile: execution.provider.profile,
      };
    case "codex":
    case "pi_rpc":
    case "opencode":
      // These local providers have no separate persisted profile id. Company,
      // agent, and workspace bind their credential/session context; mutable
      // model and permission settings remain in nativeSessionConfigDigest so
      // they rotate an incompatible warm session within the same scope.
      return { kind: execution.provider.kind };
  }
}

export function nativeSessionScopeKey(execution: NativeExecutionInput): string {
  return canonicalJson({
    schema: "paperclip.native-session-scope.v2",
    companyId: execution.binding.companyId,
    agentId: execution.binding.agentId,
    workspace: nativeSessionWorkspaceScope(execution),
    provider: {
      driverKind: execution.session.driverKind,
      identity: nativeProviderSessionScope(execution),
    },
    normalizedSessionId: nativeSessionKey(execution),
  });
}

/** Fork: under this digest the store keeps the saves of this conversation. */
export function nativeSessionScopeDigest(execution: NativeExecutionInput): string {
  return createHash("sha256").update(nativeSessionScopeKey(execution)).digest("hex");
}

export function runnerStateScopeDigest(execution: NativeExecutionInput, runScoped: boolean): string {
  const scope = runScoped
    ? JSON.stringify([nativeSessionScopeKey(execution), execution.binding.runId])
    : nativeSessionScopeKey(execution);
  return createHash("sha256").update(scope).digest("hex");
}

export function canonicalJson(value: unknown): string {
  if (typeof value === "string") return JSON.stringify(value);
  if (Array.isArray(value)) {
    let out = "[";
    for (let index = 0; index < value.length; index += 1) {
      if (index > 0) out += ",";
      if (index in value) out += canonicalJson(value[index]);
    }
    return `${out}]`;
  }
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    const keys = Object.keys(record);
    for (let index = 1; index < keys.length; index += 1) {
      if (keys[index - 1]!.localeCompare(keys[index]!) > 0) {
        keys.sort((left, right) => left.localeCompare(right));
        break;
      }
    }
    let out = "{";
    for (let index = 0; index < keys.length; index += 1) {
      const key = keys[index]!;
      if (index > 0) out += ",";
      out += `${JSON.stringify(key)}:${canonicalJson(record[key])}`;
    }
    return `${out}}`;
  }
  return JSON.stringify(value) ?? "null";
}

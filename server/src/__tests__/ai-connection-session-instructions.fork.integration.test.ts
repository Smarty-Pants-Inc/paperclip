import { describe, expect, it } from "vitest";
import { aiConnectionSessionCompatibilityInputs, managedAiSessionIdentityCompatible } from "../services/ai-connection-session.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  buildEffectiveRunSessionConfigMetadata,
  resolveTaskSessionConfigFreshness,
} from "../services/heartbeat/workspaces.js";

// Fork (pi_rpc): a Pi conversation is now kept when the saved session differs from a compatibility candidate in an edited instructions
// entry alone. The candidates include the managed-account ones (a row saved under the earlier token identity, and an organization grant
// saved for another person). These cells are the evidence that only the saved session's own identity can use them: an instructions edit
// keeps the same conversation exactly where the account match already did, and an identity that cannot continue the conversation never
// does, edit or not. Real candidates (aiConnectionSessionCompatibilityInputs) and the real freshness decision; nothing is stubbed.
const binding = { mode: "shared" as const, provider: "openai" as const, method: "subscription" as const, connectionId: "account", grantId: "grant" };
const sessionIdentity = "grant:alice:0", credentialIdentity = "grant:alice:token";
const managed = { ...binding, responsibleUserId: "alice", identity: credentialIdentity, sessionIdentity };
const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", env: { OPENAI_API_KEY: "fixture-token" }, managedAiConnection: managed };
const inputFor = (instructionsHash: string, config: Record<string, unknown> = piConfig) => ({
  adapterType: "paperclip_runner", effectiveAdapterConfig: config, agentRuntimeConfig: {}, agentConfigRevision: null as unknown,
  issueOverrides: null as unknown, workspaceConfig: {}, environment: {}, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
  managedInstructions: { entryFile: "AGENTS.md", contentHash: instructionsHash },
});
type Compatibility = Partial<Parameters<typeof aiConnectionSessionCompatibilityInputs>[0]>;

/** The decision session preparation takes: the saved row's own fingerprint input, this run's inputs, and every managed-account candidate. */
async function decide(saved: ReturnType<typeof inputFor>, current: ReturnType<typeof inputFor>, compatibility: Compatibility = {}) {
  const before = await buildEffectiveRunSessionConfigMetadata(saved);
  const after = await buildEffectiveRunSessionConfigMetadata(current);
  const candidates = aiConnectionSessionCompatibilityInputs({
    effectiveAdapterConfig: current.effectiveAdapterConfig, agentRuntimeConfig: current.agentRuntimeConfig, agentConfigRevision: null,
    issueOverrides: null, originalIssueOverrides: null, binding, router: false, storedIdentity: sessionIdentity, sessionIdentity, credentialIdentity,
    revisions: [], ...compatibility,
  });
  const alternatives = await Promise.all(candidates.map(candidate => buildEffectiveRunSessionConfigMetadata({ ...current, ...candidate })));
  return resolveTaskSessionConfigFreshness({
    hasTaskSession: true, configuredModel: null,
    taskSessionParams: attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session" }, null, before),
    configMetadata: after, compatibleConfigMetadata: alternatives,
    compatibleChangedCategories: ["instructions"], candidateConfigMetadata: alternatives,
  });
}

describe("an instructions edit keeps a Pi conversation only for the identity that already matched it (fork)", () => {
  const legacy = (() => { const { sessionIdentity: _dropped, ...rest } = managed; return { ...piConfig, managedAiConnection: rest }; })();

  it("the saved identity: the edit keeps the same conversation, as no edit does", async () => {
    expect(await decide(inputFor("v1"), inputFor("v1"))).toMatchObject({ reset: false });
    expect(await decide(inputFor("v1"), inputFor("v2"))).toMatchObject({ reset: false, keptChangedCategories: ["instructions"] });
  });

  it("a row saved under the earlier token identity, for the unchanged credential: the edit keeps it, no edit keeps it", async () => {
    const compatibility = { storedIdentity: credentialIdentity };
    expect(await decide(inputFor("v1", legacy), inputFor("v1"), compatibility)).toMatchObject({ reset: false });
    expect(await decide(inputFor("v1", legacy), inputFor("v2"), compatibility)).toMatchObject({ reset: false, keptChangedCategories: ["instructions"] });
  });

  it.each([
    ["another credential", "grant:alice:old-token"],
    ["another grant", "other-grant:alice:0"],
    ["another person", "grant:bob:0"],
    ["no identity", undefined],
  ])("an identity that cannot continue the conversation never does, edit or not: %s", async (_label, stored) => {
    const saved = inputFor("v1", legacy);
    expect(managedAiSessionIdentityCompatible(stored, sessionIdentity, credentialIdentity)).toBe(false);
    expect(await decide(saved, inputFor("v1"), { storedIdentity: stored })).toMatchObject({ reset: true });
    expect(await decide(saved, inputFor("v2"), { storedIdentity: stored })).toMatchObject({ reset: true });
  });

  it("an organization grant saved for another person: kept with the edit only when the grant's record allows it", async () => {
    const savedForBob = { ...piConfig, managedAiConnection: { ...managed, responsibleUserId: "bob", sessionIdentity: "grant:bob:0" } };
    const stored = "grant:bob:0";
    expect(managedAiSessionIdentityCompatible(stored, sessionIdentity, credentialIdentity, true)).toBe(true);
    expect(await decide(inputFor("v1", savedForBob), inputFor("v1"), { storedIdentity: stored, sharedGrantMigration: true })).toMatchObject({ reset: false });
    expect(await decide(inputFor("v1", savedForBob), inputFor("v2"), { storedIdentity: stored, sharedGrantMigration: true }))
      .toMatchObject({ reset: false, keptChangedCategories: ["instructions"] });
    // Without the record's permission, the other person's conversation is never continued, edit or not.
    expect(await decide(inputFor("v1", savedForBob), inputFor("v1"), { storedIdentity: stored, sharedGrantMigration: false })).toMatchObject({ reset: true });
    expect(await decide(inputFor("v1", savedForBob), inputFor("v2"), { storedIdentity: stored, sharedGrantMigration: false })).toMatchObject({ reset: true });
  });

  it("the edit never carries another change with it: a changed model or setting still resets under the matching identity", async () => {
    const compatibility = { storedIdentity: credentialIdentity };
    const otherSetting = { ...piConfig, extraArgs: ["--another-flag"] };
    expect(await decide(inputFor("v1", legacy), inputFor("v2", otherSetting), compatibility)).toMatchObject({ reset: true });
    expect(await decide(inputFor("v1"), inputFor("v2", { ...piConfig, env: { OPENAI_API_KEY: "another-token" } }))).toMatchObject({ reset: true });
  });
});

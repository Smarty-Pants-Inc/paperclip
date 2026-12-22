import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt, verifyLocalAgentJwt } from "../agent-auth-jwt.js";
import { runTokenVerificationSecrets } from "../run-token-secret.fork.js";
import { createRuntimeToolsToken, verifyRuntimeToolsToken } from "../runtime-tools-token.js";
import { createRunnerAttachmentGrant, verifyRunnerAttachmentGrant } from "../services/native-runtime/runner-attachment-download.js";

// One process plays both servers: a token is made under the environment of the
// one that has not been restarted yet, and read under that of the one that has.
const NAMES = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET", "PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL",
  "BETTER_AUTH_SECRET", "PAPERCLIP_AGENT_JWT_DISABLE_LEGACY_FALLBACK", "PAPERCLIP_INSTANCE_ID"] as const;
type Settings = Partial<Record<(typeof NAMES)[number], string>>;
const NOW = "2026-01-01T12:00:00.000Z";
const BEFORE: Settings = { BETTER_AUTH_SECRET: "earlier-secret" };
const REPLACED: Settings = { BETTER_AUTH_SECRET: "earlier-secret", PAPERCLIP_AGENT_JWT_SECRET: "replacing-secret" };
const OVERLAP: Settings = { ...REPLACED, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET: "earlier-secret",
  PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: "2026-01-01T18:00:00.000Z" };

function configure(settings: Settings) {
  for (const name of NAMES) vi.stubEnv(name, settings[name]);
}

const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
const TOKENS = [
  { name: "an agent's run token", make: () => createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, "person")!,
    read: (token: string) => verifyLocalAgentJwt(token)?.run_id },
  { name: "a run token that must prove a live run", make: () => createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, "person")!,
    read: (token: string) => verifyLocalAgentJwt(token, { strictRunAuthority: true })?.run_id },
  { name: "a run's GitHub token", make: () => createRuntimeToolsToken({ agentId, companyId, runId, responsibleUserId: "person",
    scope: "github_credentials" })!.token,
    read: (token: string) => verifyRuntimeToolsToken(token, "github_credentials")?.run_id },
  { name: "an attachment grant", make: () => createRunnerAttachmentGrant({ companyId, agentId, runId, issueId } as never, {
    attachmentId: randomUUID(), sourceCommentId: randomUUID(), kind: "wake", contentType: "text/plain", byteSize: 3, sha256: "a".repeat(64),
  } as never, "turn", "https://example.test/attachment").token,
    read: (token: string) => verifyRunnerAttachmentGrant(token)?.runId },
];

describe("replacing the secret that signs run tokens", () => {
  beforeEach(() => { vi.useFakeTimers(); vi.setSystemTime(new Date(NOW)); });
  afterEach(() => { vi.unstubAllEnvs(); vi.useRealTimers(); });

  for (const { name, make, read } of TOKENS) {
    it(`keeps ${name} of a run that began before, and signs new ones with the new secret`, () => {
      configure(BEFORE);
      const earlier = make();
      configure(OVERLAP);
      expect(read(earlier)).toBe(runId);

      const later = make();
      expect(read(later)).toBe(runId);
      configure(REPLACED);
      expect(read(later)).toBe(runId);
      // The server that still has only the earlier secret cannot read it: nothing new is signed with that one.
      configure(BEFORE);
      expect(read(later)).toBeUndefined();
    });

    it(`refuses ${name} made with the earlier secret without a set time, with one that cannot be read or is too far off, and after it`, () => {
      configure(BEFORE);
      const earlier = make();
      for (const settings of [REPLACED, { ...OVERLAP, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: undefined },
        { ...OVERLAP, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: "soon" }, { ...OVERLAP, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: NOW },
        // A slip in the year: no server keeps the earlier secret for longer than a day after its start.
        { ...OVERLAP, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: "2099-01-01T18:00:00.000Z" }]) {
        configure(settings);
        expect(read(earlier)).toBeUndefined();
      }
      // Made under the overlap by somebody who has the earlier secret: the clock alone ends it.
      configure(BEFORE);
      vi.setSystemTime(new Date("2026-01-01T17:59:50.000Z"));
      const last = make();
      configure(OVERLAP);
      expect(read(last)).toBe(runId);
      vi.setSystemTime(new Date("2026-01-01T18:00:00.000Z"));
      expect(read(last)).toBeUndefined();
    });
  }

  it("counts the day from the start of the process, not from the moment of the question", () => {
    const secrets = (until: string, now: string) => runTokenVerificationSecrets(
      { ...OVERLAP, PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL: until }, Date.parse(now), Date.parse(NOW));
    expect(secrets("2026-01-02T12:00:00.000Z", NOW)).toEqual(["replacing-secret", "earlier-secret"]);
    expect(secrets("2026-01-02T12:00:00.000Z", "2026-01-02T11:59:59.000Z")).toEqual(["replacing-secret", "earlier-secret"]);
    // A second more, and it does not begin to verify later on either.
    expect(secrets("2026-01-02T12:00:01.000Z", NOW)).toEqual(["replacing-secret"]);
    expect(secrets("2026-01-02T12:00:01.000Z", "2026-01-02T11:00:00.000Z")).toEqual(["replacing-secret"]);
  });
});

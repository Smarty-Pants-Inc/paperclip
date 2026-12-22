import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  buildSshEnvLabFixtureConfig,
  createSshCommandManagedRuntimeRunner,
  getSshEnvLabSupport,
  startSshEnvLabFixture,
  stopSshEnvLabFixture,
  type SshEnvLabFixtureState,
  type SshRemoteExecutionSpec,
} from "@paperclipai/adapter-utils/ssh";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { logger } from "../middleware/logger.js";
import { readRemoteRunnerProviderState } from "../services/native-runtime/native-session-executor.js";

// A runner's provider-state file can hold a provider's credentials. When the copy read out of the
// runner is not valid JSON, V8's parse error quotes a fragment of the bytes, so the refusal must be
// one fixed message: nothing of the file may reach the error, its causes or the server's log.
// The real read: a real sshd on this machine, the real SSH runner's file sync, the server's own logger.

const ssh = await getSshEnvLabSupport();
const MARKER = "SECRET-MARKER-123";
const FIXED = "runner_remote_provider_state_unavailable: invalid_json";

const execution = {
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: {
    companyId: "company-fixture",
    runId: "run-fixture",
    issueId: "issue-fixture",
    agentId: "agent-fixture",
    executionWorkspaceId: "workspace-fixture",
  },
  task: {
    identifier: "FIX-1",
    title: "Read a provider state",
    description: null,
    prompt: "Read a provider state.",
    workMode: "standard",
  },
  workspace: { cwd: "/tmp/provider-state-fixture", repoUrl: null, repoRef: null, branchName: null },
  session: {
    normalizedSessionId: "session-fixture",
    driverKind: "codex_app_server",
    protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
  },
  completionContract: {
    id: "contract-fixture",
    sha256: "sha",
    schemaVersion: "paperclip.completion-contract.v1",
    contract: {
      revision: "1",
      objective: "Read a provider state.",
      criteria: [{ id: "objective", requirement: "The state is read." }],
    },
  },
  interactionResponses: [],
  credentialBindings: [],
} as NativeExecutionInputV1;

/** Every error in a chain: the error itself, then each `cause` below it. */
function errorChain(error: unknown): unknown[] {
  const chain: unknown[] = [];
  for (let current = error; current !== undefined && current !== null && chain.length < 16;
    current = (current as { cause?: unknown }).cause) {
    chain.push(current);
    if (typeof current !== "object") break;
  }
  return chain;
}

describe.skipIf(!ssh.supported)("a provider state read out of a runner over SSH", () => {
  let root = "";
  let sshd: SshEnvLabFixtureState | undefined;
  let spec: SshRemoteExecutionSpec;

  beforeAll(async () => {
    root = await realpath(await mkdtemp(join(tmpdir(), "provider-state-parse-")));
    sshd = await startSshEnvLabFixture({ statePath: join(root, "sshd", "state.json") });
    spec = { ...await buildSshEnvLabFixtureConfig(sshd), remoteCwd: sshd.workspaceDir };
  }, 60_000);

  afterAll(async () => {
    if (sshd) await stopSshEnvLabFixture(sshd);
    if (root) await rm(root, { recursive: true, force: true });
  }, 60_000);

  /** Puts `bytes` in the runner's state directory, reads it out over SSH and keeps every server log line written meanwhile. */
  async function readOverSsh(bytes: string) {
    const stateDirectory = await mkdtemp(join(sshd!.workspaceDir, "state-"));
    await writeFile(join(stateDirectory, "codex-provider-state.json"), bytes, { mode: 0o600 });
    const lines: string[] = [];
    const streamSym = pino.symbols.streamSym as unknown as symbol;
    const holder = logger as unknown as Record<symbol, unknown>;
    const destination = holder[streamSym];
    holder[streamSym] = { write: (line: string) => { lines.push(line); } };
    try {
      const runner = createSshCommandManagedRuntimeRunner({ spec, fileSync: true });
      const outcome = await readRemoteRunnerProviderState({ runner, stateDirectory, execution })
        .then(value => ({ value, error: undefined }), (error: unknown) => ({ value: undefined, error }));
      return { ...outcome, lines };
    } finally {
      holder[streamSym] = destination;
      await rm(stateDirectory, { recursive: true, force: true });
    }
  }

  it("refuses a malformed file with one fixed message that quotes none of it", async () => {
    const malformed = `{"lifecycle":"ready","credential":${MARKER}}`;
    let parseError = "";
    try { JSON.parse(malformed); } catch (error) { parseError = (error as Error).message; }
    // The premise: V8's own message for these bytes quotes part of them.
    expect(parseError).toContain(MARKER.slice(0, 10));

    const { value, error, lines } = await readOverSsh(malformed);
    expect(value).toBeUndefined();
    const fragments = [MARKER.slice(0, 10), parseError, "Unexpected token", "is not valid JSON", "\"credential\""];
    const texts = [
      ...errorChain(error).flatMap(entry => entry instanceof Error
        ? [`message: ${entry.message}`, `stack: ${entry.stack ?? ""}`]
        : [`value: ${typeof entry === "object" ? JSON.stringify(entry) : String(entry)}`]),
      ...lines.map(line => `log: ${line}`),
    ];
    expect(texts.filter(text => fragments.some(fragment => text.includes(fragment)))).toEqual([]);
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toBe(FIXED);
    expect(errorChain(error)).toHaveLength(1);
  }, 60_000);

  it("returns a valid provider state unchanged", async () => {
    const state = { schema: "fixture.provider-state.v1", lifecycle: "ready", identity: { providerSessionId: "session-fixture" },
      pendingEvents: [], note: MARKER };
    const { value, error, lines } = await readOverSsh(JSON.stringify(state));
    expect(error).toBeUndefined();
    expect(value).toEqual(state);
    expect(lines).toEqual([]);
  }, 60_000);
});

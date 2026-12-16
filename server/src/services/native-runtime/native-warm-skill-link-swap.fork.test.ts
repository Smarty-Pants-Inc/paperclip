// Fork-only: a company skill edit between two messages must not retire a live warm Pi Runner.
//
// Pi lists each skill's name, description and path at startup and reads SKILL.md from that path when it uses the
// skill. A Pi launch presents each skill at a stable per-session link (context/skills/<index>-live) that points at
// the content-addressed bundle directory (context/skills/<index>-<digest12>). When the next run differs from the warm
// owner only by a new version of a selected skill whose SKILL.md frontmatter is unchanged, the server stages the new
// bundle on the box, swaps the link, rewrites the saved runtime context there, and keeps the owner. Anything else
// retires it as before.
//
// The provider execution is a double (it hands back the same session object when it is kept); the box is a real
// directory, and every remote command runs as a real local process, so the staging, the link and the saved runtime
// context are real files. The box starts as a Pi launch leaves it: the first version's bundle, its link and the
// presented runtime context.
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, readlink, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { NativeExecutionInputV3 } from "@paperclipai/paperclip-runner";
import {
  canonicalNativeRuntimeContextDigest,
  type NativeRuntimeContextSnapshot,
} from "../../vendor/paperclip-runner/index.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import * as controllerRecovery from "./native-controller-recovery.js";

const state = vi.hoisted(() => ({
  execute: vi.fn(),
  createBackend: vi.fn(() => ({ kind: "test" })),
  createTransport: vi.fn(() => ({ transport: {} })),
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createNativeSessionBackend: state.createBackend,
  createRunnerdCodexTransport: state.createTransport,
  executeNativeSession: state.execute,
}));
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:43219",
}));
vi.mock("../usage-receipts.js", async importOriginal => ({
  ...await importOriginal<typeof import("../usage-receipts.js")>(),
  createRunUsageRecorder: vi.fn(async () => ({ capture: async (receipt: unknown) => receipt,
    complete: async () => ({ complete: true }), persistFailure: async () => undefined })),
}));
vi.mock("./native-run-wake-anchor.js", () => ({ readNativeRunWakeRequestedAtMs: async () => null }));
vi.mock("./native-usage-delivery.js", () => ({ createNativeUsageDelivery: vi.fn(async () => ({ capture: async () => undefined })) }));
vi.mock("./native-github-access.js", () => ({ createNativeGitHubAccess: vi.fn() }));
vi.mock("./paperclip-runner-tool-authority.js", () => ({
  PaperclipRunnerToolAuthority: class {
    close() {}
    constructor(_db: unknown, readonly binding: Record<string, unknown>) {}
    async definitions() { return []; }
    async execute() { return null; }
  },
}));
vi.mock("./assigned-mcp-tools.js", () => ({ createAssignedMcpTools: vi.fn(), getAssignedMcpGateway: () => ({}) }));
vi.mock("./native-runner-file-handoff.js", () => ({
  stageNativeRunnerWakeAttachments: vi.fn(async () => ({ attachments: [], cleanup: async () => undefined })),
  renderNativeRunnerStagedAttachmentPrompt: vi.fn(() => ""),
}));
vi.mock("./native-provider-state-unsaved.js", () => ({
  markAcceptedRunProviderStateUnsaved: vi.fn(async () => true),
  clearRunProviderStateUnsaved: vi.fn(async () => undefined),
}));
vi.mock("./current-wake-comments.js", async importOriginal => ({
  ...await importOriginal<typeof import("./current-wake-comments.js")>(),
  resolveCurrentWakeCommentsBinding: async () => null,
  assertCurrentWakeCommentsRead: async () => undefined,
}));
vi.mock("../activity-log.js", () => ({
  logActivity: vi.fn(async () => undefined),
  publishPluginDomainEvent: vi.fn(async () => undefined),
  persistActivity: vi.fn(async (_db: unknown, input: { action: string }) => ({ activity: { id: "audit" },
    publication: { companyId: "company", payload: { action: input.action }, pluginEvent: null } })),
  publishActivity: vi.fn(),
}));
vi.mock("../issue-recovery-actions.js", () => ({
  issueRecoveryActionService: () => ({ upsertSourceScoped: vi.fn(async () => ({})) }),
}));
// The pinned versions are this server's own local bundles here; the recovery read of each pinned version is not
// what these cases test.
vi.mock("./runtime-context.js", async importOriginal => ({
  ...await importOriginal<typeof import("./runtime-context.js")>(),
  prepareRuntimeContextSource: async (_db: unknown, _binding: unknown, context: NativeRuntimeContextSnapshot) =>
    ({ described: context, forStaging: async () => context }),
}));

import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "./native-session-executor.js";

/** Every remote command runs on this host, in the box directory, with its stdin. */
function boxRunner(): CommandManagedRuntimeRunner & { commands: string[] } {
  const commands: string[] = [];
  return {
    commands,
    execute: async input => {
      commands.push(`${input.command} ${(input.args ?? []).join(" ")}`);
      const result = spawnSync(input.command, input.args ?? [], { cwd: input.cwd, input: input.stdin ?? undefined,
        env: { PATH: process.env.PATH, ...input.env }, encoding: "utf8", maxBuffer: 32 * 1024 * 1024 });
      return { exitCode: result.status ?? 1, signal: result.signal ?? null, timedOut: false, stdout: result.stdout ?? "",
        stderr: result.stderr ?? "", pid: null, startedAt: new Date().toISOString() };
    },
  } as CommandManagedRuntimeRunner & { commands: string[] };
}

const digest = (seed: string) => createHash("sha256").update(seed).digest("hex");
const skillFile = (description: string, body: string) => `---\nname: org-rules\ndescription: ${description}\n---\n${body}\n`;

describe("a warm Pi Runner across a new company skill version", () => {
  let home: string;
  let previousHome: string | undefined;
  beforeEach(async () => {
    home = await realpath(await mkdtemp(join(tmpdir(), "warm-skill-link-swap-")));
    previousHome = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = join(home, "server");
    vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
  });
  afterEach(async () => {
    await closeIdleWarmNativeSessionsForRestart();
    if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = previousHome;
    vi.restoreAllMocks();
    // Staged bundles are sealed read-only, as on a real box.
    spawnSync("chmod", ["-R", "u+w", home]);
    await rm(home, { recursive: true, force: true });
  });

  async function scenario(name: string, nextDescription: string, options: { launchedWithLinks?: boolean; failStaging?: boolean } = {}) {
    const local = join(home, "server-bundles");
    const bundle = async (label: string, content: string) => {
      const root = join(local, label);
      await mkdir(root, { recursive: true });
      await writeFile(join(root, "SKILL.md"), content, { mode: 0o444 });
      return { schema: "paperclip.runtime-asset.v1" as const, digest: digest(label), manifestDigest: digest(`${label}-manifest`),
        rootPath: root, fileCount: 1, totalBytes: Buffer.byteLength(content) };
    };
    const withSkill = (skill: NativeRuntimeContextSnapshot["skills"][number]): NativeRuntimeContextSnapshot => {
      const { aggregateDigest: _base, ...rest } = { ...nativeRuntimeContextFixture(), skills: [skill] };
      return { ...rest, aggregateDigest: canonicalNativeRuntimeContextDigest(rest) };
    };
    const before = withSkill({ key: "company/org-rules", runtimeName: "org-rules", versionId: "version-1",
      bundle: await bundle("version-1", skillFile("Org rules", "Old body.")) });
    const after = withSkill({ key: "company/org-rules", runtimeName: "org-rules", versionId: "version-2",
      bundle: await bundle("version-2", skillFile(nextDescription, "New body.")) });

    const remoteCwd = join(home, "box", "workspace");
    const filesystemRoot = join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions", digest(name), "filesystem");
    const skills = join(filesystemRoot, "context", "skills");
    const oldDirectory = `0-${before.skills[0]!.bundle.digest.slice(0, 12)}`;
    const newDirectory = `0-${after.skills[0]!.bundle.digest.slice(0, 12)}`;
    const link = join(skills, "0-live");
    const presented = (context: NativeRuntimeContextSnapshot) => ({ ...context,
      skills: context.skills.map(skill => ({ ...skill, bundle: { ...skill.bundle,
        rootPath: options.launchedWithLinks === false ? join(skills, oldDirectory) : link } })) });
    // The box as the first Pi launch leaves it.
    await mkdir(join(skills, oldDirectory), { recursive: true });
    await writeFile(join(skills, oldDirectory, "SKILL.md"), skillFile("Org rules", "Old body."), { mode: 0o444 });
    await symlink(oldDirectory, link);
    await writeFile(join(filesystemRoot, "runtime-context.json"), `${JSON.stringify(presented(before))}\n`, { mode: 0o600 });

    const first = { schema: "paperclip.native-execution-input.v3", executionMode: "default", planningContext: null,
      provider: { kind: "pi_rpc", model: "fixture/model" },
      binding: { companyId: "company", runId: `${name}-one`, issueId: "issue", agentId: "agent", executionWorkspaceId: name },
      task: { identifier: "PAP-SKILL", title: "Chat", description: null, prompt: "Reply.", workMode: "standard" },
      workspace: { cwd: "/tmp/paperclip-native-session-test", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: name, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
      completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
        contract: { revision: "1", objective: "Reply.", criteria: [{ id: "objective", requirement: "Replied." }] } },
      interactionResponses: [], credentialBindings: [],
      runtimeContext: before,
    } as NativeExecutionInputV3;
    const next = { ...first, binding: { ...first.binding, runId: `${name}-two` }, runtimeContext: after } as NativeExecutionInputV3;
    const runner = boxRunner();
    if (options.failStaging) {
      const execute = runner.execute;
      runner.execute = async input => (input.args ?? []).some(argument => argument.includes("base64 -d"))
        ? { exitCode: 1, signal: null, timedOut: false, stdout: "", stderr: "staging refused", pid: null, startedAt: new Date().toISOString() }
        : execute(input);
    }
    const target = { kind: "remote" as const, transport: "sandbox" as const, environmentId: name, remoteCwd, runner,
      sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: name } };
    const session = { close: vi.fn(async () => undefined) };
    const replacement = { close: vi.fn(async () => undefined) };
    const result = { result: { summary: "completed" }, terminal: { runTerminalState: "succeeded" },
      turnId: "turn", normalizedSessionId: name, providerSessionId: "provider", driverKind: "pi_rpc", driverVersion: "1",
      nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    const attached: unknown[] = [];
    state.execute.mockReset().mockImplementation(async options => {
      attached.push(options.existingSession);
      await options.onSession?.(options.existingSession ?? (attached.length === 1 ? session : replacement));
      return result;
    });
    const run = (current: NativeExecutionInputV3) => executePaperclipNativeSession({
      db: leaseDb(current), execution: current, runnerInstanceId: name, runnerExecutionTarget: target as never });
    await run(first);
    expect(session.close).not.toHaveBeenCalled();
    await run(next);
    const saved = JSON.parse(await readFile(join(filesystemRoot, "runtime-context.json"), "utf8")) as NativeRuntimeContextSnapshot;
    return { session, attached, link, skills, oldDirectory, newDirectory, saved, after, before, runner };
  }

  it("keeps the live Runner and swaps the skill link when only the skill's version changed", async () => {
    const s = await scenario("skill-version-kept", "Org rules");
    expect(s.session.close).not.toHaveBeenCalled();
    expect(s.attached).toEqual([undefined, s.session]);
    // Pi's path is unchanged; it now leads to the new version's bundle, and the old bundle is left in place.
    expect(await readlink(s.link)).toBe(s.newDirectory);
    expect(await readFile(join(s.link, "SKILL.md"), "utf8")).toBe(skillFile("Org rules", "New body."));
    expect(await readFile(join(s.skills, s.oldDirectory, "SKILL.md"), "utf8")).toBe(skillFile("Org rules", "Old body."));
    // The saved runtime context on the box names what the live Runner now reads.
    expect(s.saved.aggregateDigest).toBe(s.after.aggregateDigest);
    expect(s.saved.skills).toEqual([{ ...s.after.skills[0], bundle: { ...s.after.skills[0]!.bundle, rootPath: s.link } }]);
  });

  it.each([
    ["its Pi was launched reading the bundle directory, not a link", "unlinked", { launchedWithLinks: false }],
    ["the new bundle cannot be staged", "staging-failed", { failStaging: true }],
  ] as const)("retires the live Runner as before when %s", async (_case, label, options) => {
    const s = await scenario(`skill-version-${label}`, "Org rules", options);
    expect(s.session.close).toHaveBeenCalledWith({ reason: "warm native session configuration changed" });
    expect(s.attached).toEqual([undefined, undefined]);
    expect(await readlink(s.link)).toBe(s.oldDirectory);
    expect(s.saved.aggregateDigest).toBe(s.before.aggregateDigest);
  });

  it("retires the live Runner as before when the new version changes the skill's description", async () => {
    const s = await scenario("skill-description-retired", "Org rules, now longer");
    expect(s.session.close).toHaveBeenCalledWith({ reason: "warm native session configuration changed" });
    expect(s.attached).toEqual([undefined, undefined]);
    expect(await readlink(s.link)).toBe(s.oldDirectory);
    expect(s.saved.aggregateDigest).toBe(s.before.aggregateDigest);
  });
});

/** The run's own coordinator, run and issue rows; every other read is empty and writes succeed. */
function leaseDb(current: NativeExecutionInputV3): Db {
  const { binding } = current;
  const rowsFor = (table: unknown) => table === nativeRunFinalizations
    ? [{ runId: binding.runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", attempt: 0,
      leaseOwner: null, leaseExpiresAt: null, resultId: null }]
    : table === heartbeatRuns
      ? [{ id: binding.runId, agentId: binding.agentId, companyId: binding.companyId, nativeIssueId: binding.issueId,
        nativeSessionId: current.session.normalizedSessionId, runnerInstanceId: "runner",
        completionContractId: current.completionContract.id, completionContractSha256: current.completionContract.sha256,
        resultJson: {}, runnerProfileJson: {}, runtimeMode: "native", status: "running" }]
      : table === issues
        ? [{ id: binding.issueId, companyId: binding.companyId, assigneeAgentId: binding.agentId, status: "in_progress",
          executionRunId: binding.runId, checkoutRunId: null }]
        : [];
  const select = () => ({
    from: (table: unknown) => {
      const rows = rowsFor(table);
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query, innerJoin: () => query, where: () => query, orderBy: () => query, for: () => query, limit: () => query };
      return query;
    },
  });
  const update = () => ({ set: () => ({ where: () => Object.assign(Promise.resolve([]),
    { returning: () => Promise.resolve([{ runId: binding.runId, nextEventSeq: 2 }]) }) }) });
  const insert = () => ({ values: (values: Record<string, unknown>) => {
    const query = { returning: async () => [values], onConflictDoUpdate: () => query, onConflictDoNothing: () => query,
      then: Promise.resolve([values]).then.bind(Promise.resolve([values])) };
    return query;
  } });
  const tx = { insert, execute: async () => [], select, update };
  return { insert, select, update, transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
    operation(tx as unknown as Db) } as unknown as Db;
}

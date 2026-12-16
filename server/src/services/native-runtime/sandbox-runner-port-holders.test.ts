import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import { inspectSandboxSessionRunner, retireSandboxRunnerPortHolders, SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT } from "./sandbox-runner-port-holders.js";

vi.mock("../activity-log.js", () => ({ persistActivity: vi.fn(async () => undefined) }));

const localRunner = (script: string) => ({ execute: async (request: { command: string; args?: string[] }) => {
  const args = [...request.args ?? []];
  args[3] = script;
  const result = spawnSync(request.command, args, { encoding: "utf8", timeout: 10_000 });
  return { exitCode: result.status, timedOut: result.error !== undefined, stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
} });

async function fakeProcess(proc: string, pid: number, argv: string[], state = "S") {
  await mkdir(join(proc, String(pid)), { recursive: true });
  await writeFile(join(proc, String(pid), "cmdline"), `${argv.join("\0")}\0`);
  await writeFile(join(proc, String(pid), "stat"), `${pid} (${argv[0]?.split("/").pop()}) ${state} 1 ${pid} ${pid}\n`);
}

describe("sandbox session Runner inspection", () => {
  it("reports the durable state, the marker pid and each process carrying the runner id, never the nonce or command lines", async () => {
    const root = await mkdtemp(join(tmpdir(), "runner-inspect-"));
    const proc = join(root, "proc");
    const state = join(root, "runner");
    try {
      await mkdir(join(proc, "self"), { recursive: true });
      await writeFile(join(proc, "self", "cmdline"), "node\0");
      await mkdir(state, { recursive: true });
      await writeFile(join(state, "runner-process.identity"), "private-nonce\n522\n2026-11-16T00:47:54.000Z\nrunner-1\nlinux:abcd:100\n");
      await writeFile(join(state, "runner-state.json"), JSON.stringify({ runnerInstanceId: "runner-1", runId: "run-1",
        normalizedSessionId: "session-1", lifecycle: "suspended", outbox: [], pendingTerminalDelivery: null, secret: "private-token" }));
      await fakeProcess(proc, 522, ["/opt/bin/paperclip-runnerd", "--runner-id", "runner-1", "--token", "private-token"]);
      await fakeProcess(proc, 600, ["/opt/bin/paperclip-runnerd", "--runner-id", "runner-2"], "Z");
      await fakeProcess(proc, 700, ["sleep", "100"]);
      const script = SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT.replaceAll("'/proc", `'${proc}`);
      const inspect = () => inspectSandboxSessionRunner({ runner: localRunner(script) as never, stateDirectory: state });
      const inspection = await inspect();
      expect(inspection).toEqual({
        state: { lifecycle: "suspended", runId: "run-1", normalizedSessionId: "session-1", runnerInstanceId: "runner-1", settled: true },
        markerPid: 522, markerRunnerIdMatchesState: true, procfs: true, unreadableProcesses: 0,
        processes: [{ pid: 522, state: "S", carriesRunnerId: true }, { pid: 600, state: "Z", carriesRunnerId: false }],
      });
      expect(JSON.stringify(inspection)).not.toMatch(/private/);
      await rm(join(proc, "522"), { recursive: true });
      await writeFile(join(state, "runner-state.json"), JSON.stringify({ runnerInstanceId: "runner-1", runId: "run-1",
        normalizedSessionId: "session-1", lifecycle: "suspended", outbox: [{ seq: 1 }], pendingTerminalDelivery: null }));
      expect(await inspect()).toMatchObject({ state: { settled: false }, unreadableProcesses: 0,
        processes: [{ pid: 600, carriesRunnerId: false }] });
      await mkdir(join(proc, "800", "cmdline"), { recursive: true });
      expect(await inspect()).toMatchObject({ procfs: true, unreadableProcesses: 1, processes: [{ pid: 600 }] });
    } finally { await rm(root, { recursive: true, force: true }); }
  });

  it("fails closed without a process table and never reads state through a symlink", async () => {
    const root = await mkdtemp(join(tmpdir(), "runner-inspect-noproc-"));
    const state = join(root, "runner");
    try {
      await mkdir(state, { recursive: true });
      await writeFile(join(root, "elsewhere.json"), JSON.stringify({ lifecycle: "suspended", runnerInstanceId: "runner-1" }));
      await symlink(join(root, "elsewhere.json"), join(state, "runner-state.json"));
      const script = SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT.replaceAll("'/proc", `'${join(root, "missing-proc")}`);
      expect(await inspectSandboxSessionRunner({ runner: localRunner(script) as never, stateDirectory: state })).toEqual({
        state: null, markerPid: null, markerRunnerIdMatchesState: false, procfs: false, unreadableProcesses: 0, processes: [] });
    } finally { await rm(root, { recursive: true, force: true }); }
  });
});

// A resumed stopped box still runs the lost hop's Runner. Its run ENDED failed, so nothing will re-attach it,
// and its state is not idle (an undelivered outbox). Before, every later run on that box was refused
// (runner_port_holder_owner_not_settled) and the chain looped.
describe("sandbox Runner port holders of an ended run", () => {
  const holderRunId = "11111111-2222-4333-8444-555555555555", runId = "66666666-7777-4888-8999-000000000000";
  const b64 = (text: string) => Buffer.from(text).toString("base64");
  function sandbox(status: string, agentId = "agent-1", idle = false) {
    const identityPath = "/rt/sessions/abc/runner/runner-process.identity";
    const state = { runId: holderRunId, runnerInstanceId: "runner-a", outbox: idle ? [] : [true], pendingTerminalDelivery: idle ? null : true };
    const rows = `${identityPath}\t${b64("nonce1\n4242\n2026-12-16T18:31:00Z\nrunner-a\nlinux:1-2:3")}\t${b64(JSON.stringify(state))}\n`;
    let alive = true;
    const signals: string[] = [];
    const runner = { execute: vi.fn(async (request: { args?: string[] }) => {
      const args = request.args ?? [];
      if (args[2] === "paperclip-runner-port-holders")
        return { exitCode: 0, timedOut: false, stdout: `${rows}END\t1\t${createHash("sha256").update(rows).digest("hex")}\n`, stderr: "" };
      const signal = args.length === 9 ? args[8]! : null;
      if (signal) { signals.push(signal); alive = false; return { exitCode: 0, timedOut: false, stdout: "", stderr: "" }; }
      return { exitCode: alive ? 0 : 45, timedOut: false, stdout: "", stderr: "" };
    }) };
    const db = { select: () => ({ from: () => ({ where: () => ({ limit: async () => [{ status, agentId }] }) }) }) };
    const retire = () => retireSandboxRunnerPortHolders({ db: db as never, companyId: "company-1", agentId: "agent-1", runId,
      runner: runner as never, runtimeRoot: "/rt", ownSessionRoot: "/rt/sessions/own", providerLeaseId: "box-stopped",
      retireInProcess: async () => false, waitMs: 0, pollMs: 0 });
    return { retire, signals };
  }

  for (const status of ["failed", "timed_out"]) {
    it(`retires the Runner of a run that ended ${status}, even with an undelivered outbox`, async () => {
      const { retire, signals } = sandbox(status);
      await expect(retire()).resolves.toEqual([holderRunId]);
      expect(signals).toEqual(["TERM"]);
    });
  }

  it("still refuses a holder whose run may be re-attached, belongs to another agent, or finished with work undelivered", async () => {
    for (const [status, agentId, idle] of [["interrupted", "agent-1", true], ["running", "agent-1", true],
      ["failed", "agent-2", true], ["succeeded", "agent-1", false]] as const) {
      const { retire, signals } = sandbox(status, agentId, idle);
      await expect(retire()).rejects.toMatchObject({ cause: expect.objectContaining({ message: "runner_port_holder_owner_not_settled" }) });
      expect(signals).toEqual([]);
    }
  });
});

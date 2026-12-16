import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import {
  clearAnonymousSandboxGitHubLauncherCacheForTests,
  prepareHeartbeatGitHubLaunchers,
} from "../services/heartbeat-github-launchers.js";

function sandboxTarget(execute: ReturnType<typeof vi.fn>, leaseId: string): AdapterExecutionTarget {
  return {
    kind: "remote",
    transport: "sandbox",
    environmentId: "env-1",
    leaseId,
    sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "sbx-launch-1" },
    remoteCwd: "/workspace",
    runner: { execute },
  } as unknown as AdapterExecutionTarget;
}

// The guest answers like a box with no launchers yet: a PATH probe, then one upload receipt per file.
const stagingGuest = () => vi.fn(async (cmd: { stdin?: string }) => {
  const markers = cmd.stdin?.match(/<<'PAPERCLIP_TEXT_/g) ?? [];
  return {
    exitCode: 0, signal: null, timedOut: false, stderr: "",
    stdout: markers.length > 0
      ? markers.map(() => JSON.stringify({ uploaded: true })).join("\n") + "\n"
      : "/usr/local/bin:/usr/bin:/bin\n",
  };
});

const turn = (runId: string, execute: ReturnType<typeof vi.fn>, warmProcess?: { check: string }) => prepareHeartbeatGitHubLaunchers({
  native: true, githubConfigured: false, agentId: "agent-1", runId, warmProcess,
  target: sandboxTarget(execute, `lease-${runId}`), cwd: "/workspace",
  env: { PATH: "/usr/bin:/bin", TURN_MARKER: runId }, brokerUrl: "", createBrokerToken: () => "",
});

// Anonymous launcher files on a reused sandbox are served again only after the guest has verified them for the
// current live Runner (the launcher receipt). A restarted Runner on the same lease, or no live Runner at all,
// must not receive cached paths whose files may be gone or replaced.
describe("anonymous sandbox GitHub launchers on a warm lease (fork)", () => {
  beforeEach(() => clearAnonymousSandboxGitHubLauncherCacheForTests());

  it("restages for a turn on the same lease when no live Runner owns the earlier launchers", async () => {
    const first = await turn("run-1", stagingGuest());
    expect(first.env.PATH).toContain("anonymous-agent-1-");

    const restarted = stagingGuest();
    const second = await turn("run-2", restarted);
    expect(restarted).toHaveBeenCalled();
    expect(second.env.PATH).toBe(first.env.PATH);
    expect(second.env.TURN_MARKER).toBe("run-2");
  });

  it("checks the launcher files in the guest before a live Runner's next turn reuses them", async () => {
    const owner = { check: "true" };
    const first = await turn("run-1", stagingGuest(), owner);
    const next = stagingGuest();
    const second = await turn("run-2", next, owner);
    expect(next).toHaveBeenCalled();
    expect(second.env.PATH).toBe(first.env.PATH);
    expect(second.env.TURN_MARKER).toBe("run-2");
  });
});

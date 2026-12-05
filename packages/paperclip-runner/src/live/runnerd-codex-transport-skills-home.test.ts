import { spawnSync } from "node:child_process";
import { mkdtemp, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import { releaseMaterializedNativeRuntimeSkills } from "../drivers/runtime-context-materializer.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";

// A start stages the agent's skills into the session's retained Codex home and
// nothing removes them when the run ends. These starts stop at the runner
// launch, after staging, the way a start does whose provider then fails or
// whose controller process is killed.

const identity = {
  runnerInstanceId: "runner_skills_home", environmentLeaseId: "lease_skills_home", runId: "run_skills_home",
  normalizedSessionId: "session_skills_home", turnId: "turn_skills_home", itemId: "item_skills_home",
};
const roots: string[] = [];

afterEach(async () => {
  await Promise.all(roots.splice(0).map(async root => {
    await releaseMaterializedNativeRuntimeSkills(join(root, "state", "codex-home", "skills")).catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }));
});

async function sessionRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "runnerd-skills-home-"));
  roots.push(root);
  await writeFile(join(root, "runnerd"), "unexecuted fixture artifact", { mode: 0o700 });
  await writeFile(join(root, "codex"), "#!/bin/sh\nexit 99\n", { mode: 0o700 });
  return root;
}

async function start(root: string) {
  const launch = vi.fn(() => { throw new Error("fixture_stop_before_runner_launch"); });
  const session = createCapabilityRunnerdCodexTransport({
    provider: "codex", runnerBinary: join(root, "runnerd"), codexCommand: join(root, "codex"),
    stateDirectory: join(root, "state"), sourceCodexHome: "", environment: {}, prpIdentity: identity,
    controlPlaneRegistration: async () => ({
      connection: { mode: "connect" as const, connectUrl: "ws://127.0.0.1:1/fixture-never-connected" },
      release: () => undefined,
    }),
    runnerProcessLauncher: launch,
  });
  const outcome = await session.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] })
    .then(() => "started", (error: Error) => error.message);
  return { ...session, outcome, launch };
}

const codexHome = (root: string) => join(root, "state", "codex-home");
const staleSkills = async (root: string) =>
  (await readdir(codexHome(root))).filter(name => name.startsWith("skills.stale-"));
const skillsInode = async (root: string, name = "skills") => (await stat(join(codexHome(root), name))).ino;

it("starts the next run on a home whose earlier start staged skills and was then killed", async () => {
  const root = await sessionRoot();
  const killed = await start(root);
  expect(killed.outcome).toBe("fixture_stop_before_runner_launch");
  const leftover = await skillsInode(root);
  // The controller process that staged it is killed here: nothing closes the
  // session or cleans its home. What it leaves is its owner record, naming a
  // process that no longer exists.
  const ownerPath = join(codexHome(root), ".paperclip-skills-owner.json");
  await writeFile(ownerPath, JSON.stringify({ ...JSON.parse(await readFile(ownerPath, "utf8")),
    controllerInstance: "the-killed-controller-process", pid: spawnSync(process.execPath, ["-e", ""]).pid }));

  const next = await start(root);

  expect(next.outcome).toBe("fixture_stop_before_runner_launch");
  expect(next.launch).toHaveBeenCalledOnce();
  const [stale, ...others] = await staleSkills(root);
  expect(others).toEqual([]);
  expect(await skillsInode(root, stale)).toBe(leftover);
  expect(await skillsInode(root)).not.toBe(leftover);
  expect(next.evidence().diagnostics).toContain(
    `stale skills snapshot of an ended launch moved aside: ${join(codexHome(root), stale!)}`,
  );
  await next.transport.close();
  await killed.transport.close();
});

it("starts the same run again after its first start staged skills, failed and closed", async () => {
  const root = await sessionRoot();
  const failed = await start(root);
  expect(failed.outcome).toBe("fixture_stop_before_runner_launch");
  const leftover = await skillsInode(root);
  await failed.transport.close();
  expect(await skillsInode(root)).toBe(leftover);

  const retry = await start(root);

  expect(retry.outcome).toBe("fixture_stop_before_runner_launch");
  expect(retry.launch).toHaveBeenCalledOnce();
  const [stale] = await staleSkills(root);
  expect(await skillsInode(root, stale)).toBe(leftover);
  await retry.transport.close();
});

it("still refuses a start while the launch that staged the skills has not closed", async () => {
  const root = await sessionRoot();
  const live = await start(root);
  const held = await skillsInode(root);
  const owner = await readFile(join(codexHome(root), ".paperclip-skills-owner.json"), "utf8");

  const second = await start(root);

  expect(second.outcome).toBe("runtime context skills home must be a fresh destination");
  expect(second.launch).not.toHaveBeenCalled();
  expect(await staleSkills(root)).toEqual([]);
  expect(await skillsInode(root)).toBe(held);
  expect(await readFile(join(codexHome(root), ".paperclip-skills-owner.json"), "utf8")).toBe(owner);
  await second.transport.close();
  await live.transport.close();
});

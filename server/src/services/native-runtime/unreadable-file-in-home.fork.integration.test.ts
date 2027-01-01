// Fork: a file that the sandbox's user can't read, such as one that a tool wrote as root, failed every later save of a conversation.
// Real queue, worker, PostgreSQL, object store, executor, Runner and files; only the provider and the model are stand-ins.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";

describeEmbeddedPostgres("a conversation with a file in its folder that its user can't read", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, packages: Array<number | null>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.ordinaryUser = true;
    packages = [];
    const manager = t.pluginWorkerManager as unknown as { call: (...args: any[]) => Promise<any> }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      const answer = await call(plugin, method, params, ...rest);
      if (method === "environmentExecute" && /\.paperclip-checkpoint-.* -cf /s.test(String(params?.args?.[1]))) packages.push(answer.exitCode);
      return answer;
    };
  });
  afterEach(async () => { await t?.close(); }, 180_000);

  async function answered(words: string) {
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? words).toBe("succeeded");
    return last;
  }
  const current = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId);
  async function turn(words: string) {
    const last = await answered(words);
    await expect.poll(current, { timeout: 30_000, message: `"${words}" is saved` }).toEqual([last.id]);
    return last;
  }
  /** The Runner's own folder of the last run's session in the newest box, as the host sees it. */
  async function runnerFolder() {
    const session = createHash("sha256").update((await t.runs()).at(-1)!.nativeSessionId!).digest("hex");
    const runner = execFileSync("find", [[...t.boxes.values()].at(-1)!.outside("/box"), "-path", `*/sessions/${session}/runner`, "-prune"], { encoding: "utf8" }).trim();
    expect(runner).not.toBe("");
    return { runner, home: join(runner, "pi-sessions", session, "pi-home") };
  }
  async function shut(path: string, mode = 0) {
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, "key"); await chmod(path, mode);
  }
  /** Another image in the environment's settings: the conversation goes on in a new box. */
  const newBox = () => t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));

  boxIt.each([["only root can read it", 0], ["everybody can", 0o644]] as const)("is saved without the sign-in of a provider's own command, when %s", async (_who, mode) => {
    await turn("Check March.");
    const { home } = await runnerFolder();
    await shut(join(home, ".config/ascii/boat/config.json"), mode);
    await shut(join(home, ".config/other/settings.json"), 0o600);
    await turn("Check April too.");
    await newBox();
    await turn("Please go on.");
    expect((await t.turns()).at(-1)!.before, "it knows both turns before").toBe(2);
    const after = (await runnerFolder()).home;
    expect(after).not.toBe(home);
    expect([existsSync(join(after, ".config/ascii")), existsSync(join(after, ".config/other/settings.json"))]).toEqual([false, true]);
  }, 240_000);

  boxIt.each(["the program's own sessions", "the conversation's folder"])("stays unsaved when the file is one of %s", async where => {
    const first = await turn("Check March.");
    const { runner, home } = await runnerFolder(), before = packages.length;
    await shut(where === "the conversation's folder" ? join(runner, "pi-sessions/model/part.jsonl") : join(home, "agent/sessions/part.jsonl"));
    await answered("Check April too.");
    await expect.poll(() => packages.slice(before).length, { timeout: 30_000 }).toBeGreaterThan(0);
    expect(packages.slice(before).every(code => code !== 0), "each package is refused").toBe(true);
    expect(await current()).toEqual([first.id]);
  }, 240_000);
});

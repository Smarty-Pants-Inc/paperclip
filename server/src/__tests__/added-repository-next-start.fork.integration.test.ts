// An agent asks for another repository (`prepare_repository`). The server lays it out when the task's next turn starts, and saves the whole
// folder in that start. Whatever happens to that start, the task goes on in the same conversation, and a conversation only opens in the
// folder it was saved in. The server is its own process here, with its real Runner, a real database and a store. A sandbox is a folder of
// this machine in which the server's own commands really run. The model is scripted, and it says at each open which turns it finds.
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, vi } from "vitest";
import { executionWorkspaceRepositories, workspaceOperations } from "@paperclipai/db";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { restartedServer, type RestartedServer } from "./helpers/restarted-server.fork.js";

/** Hang guards, far above a normal case. */
const CASE_MS = 480_000, STEP_MS = 150_000;
const PLACE = ".paperclip-repositories/";
type Task = Awaited<ReturnType<RestartedServer["task"]>>;

describe("the start after a repository was added", () => {
  let server: RestartedServer, tools: string;
  const inTools = (name: string) => join(tools, name);
  beforeAll(async () => {
    tools = await mkdtemp(join(tmpdir(), "added-repository-"));
    const realGit = execFileSync("which", ["git"], { encoding: "utf8" }).trim();
    for (const name of ["plans", "tides"]) {
      const origin = inTools(`origins/made-up-owner/${name}`);
      const git = (...args: string[]) => execFileSync(realGit, ["-C", origin, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", ...args], { stdio: "ignore" });
      await mkdir(join(origin, "parts"), { recursive: true });
      git("init", "--initial-branch=main");
      git("config", "uploadpack.allowFilter", "true");
      for (const file of [name, "parts/one", "parts/two"]) {
        await writeFile(join(origin, file), `${file}\n`.repeat(50));
        git("add", ".");
        git("commit", "-m", file);
      }
    }
    // The sandbox's Git. It fetches from the folders above in place of github.com, if a case doesn't "refuse" that or "cut" it off. A save asks an added
    // repository for its status before it copies it, and again after that: there runs what a case left in "during", with the
    // repository as its folder. "times" says in how many saves.
    await mkdir(inTools("bin"));
    await writeFile(inTools("bin/git"), `#!/bin/sh
tools='${tools}'
case " $* " in
*" clone "*|*" checkout "*|*" fetch "*)
  if [ -f "$tools/cut" ]; then
    for target in "$@"; do :; done
    '${realGit}' init --quiet "$target"; echo half > "$target/.git/objects/pack/tmp_pack_half"; kill -KILL $PPID; exit 1
  fi
  if [ -f "$tools/refuse" ]; then echo "fatal: unable to access the repository: Could not resolve host: github.com" >&2; exit 128; fi
  exec '${realGit}' -c "url.file://$tools/origins/.insteadOf=https://github.com/" "$@" ;;
*/${PLACE}*" status "*)
  if [ -f "$tools/during" ]; then
    echo asked >> "$tools/asked"
    asked=$(wc -l < "$tools/asked"); times=$(cat "$tools/times")
    if [ $((asked % 2)) = 0 ] && [ $((asked / 2)) -le "$times" ]; then
      for arg in "$@"; do case "$arg" in */${PLACE}*) repository="$arg" ;; esac; done
      (cd "$repository" && git='${realGit}' tools="$tools" sh "$tools/during") >> "$tools/happened" 2>&1
    fi
  fi ;;
esac
exec '${realGit}' "$@"
`, { mode: 0o755 });
    vi.stubEnv("PATH", `${inTools("bin")}:${process.env.PATH}`);
    server = await restartedServer("added-repository");
  }, 300_000);
  const calm = async () => { for (const name of ["during", "times", "asked", "happened", "refuse", "cut", "waits", "go"]) await rm(inTools(name), { force: true }); };
  afterEach(calm);
  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
    await rm(tools, { recursive: true, force: true });
  }, 120_000);

  /** In each of the next saves that hold an added repository this happens to it, after it was copied. */
  async function duringSaves(times: number, script: string) {
    await calm();
    await writeFile(inTools("times"), String(times));
    await writeFile(inTools("during"), `echo happened\n${script}\n`);
  }
  const happened = async () => (await readFile(inTools("happened"), "utf8").catch(() => "")).split("\n").filter(line => line === "happened").length;
  const add = (task: Task, name = "plans") => server.api("POST", `/issues/${task.issueId}/workspace/repositories`,
    { repository: { kind: "url", url: `https://github.com/made-up-owner/${name}` }, requestKey: name });
  const repositories = (task: Task) => server.db.select().from(executionWorkspaceRepositories)
    .where(eq(executionWorkspaceRepositories.requestedByIssueId, task.issueId)).orderBy(asc(executionWorkspaceRepositories.createdAt));
  const opens = async (task: Task) => (await task.received()).filter(entry => entry.kind === "open");
  /** A task whose first turn ended well. */
  async function firstTurn(sandbox: Parameters<RestartedServer["task"]>[1] = { reuseLease: true }) {
    const task = await server.task("pi_rpc", sandbox);
    expect((await task.ended(1)).status).toBe("succeeded");
    return task;
  }
  /** The run that answered this message, once the task is at rest. Starts that fell, or that only waited for the folder, can lie before it. */
  async function answered(task: Task, word: string) {
    const rest = async () => (await task.runs()).every(row => !["queued", "running", "scheduled_retry"].includes(row.run.status) && !row.owner);
    await waitForCondition(`say-${word} is answered`, async () => await rest()
      && (await task.received()).some(entry => entry.kind === "input" && entry.text!.includes(`say-${word}`)), STEP_MS)
      .catch(async error => { throw new Error(`${error.message}: ${JSON.stringify((await task.runs()).map(row => [row.run.status, row.run.errorCode, row.run.error]))}`); });
    return (await task.runs()).filter(row => row.run.status !== "cancelled").at(-1)!.run;
  }
  /** One conversation in one folder, which the last open found with all these turns, and the added repositories in it. */
  async function oneConversation(task: Task, turns: string[], added = ["plans"]) {
    const seen = await opens(task), folder = seen[0]!.cwd;
    expect(seen.map(entry => [entry.method, entry.threadId, basename(entry.cwd)])).toEqual(
      seen.map((_entry, index) => [index ? "thread/resume" : "thread/start", seen[0]!.threadId, basename(folder)]));
    expect(seen.at(-1)!.before).toEqual(turns);
    const rows = await repositories(task);
    expect(rows.map(row => [row.repoUrl.split("/").at(-1), row.state])).toEqual(added.map(name => [name, "ready"]));
    for (const row of rows) if (existsSync(folder)) expect(existsSync(join(folder, row.relativePath, row.repoUrl.split("/").at(-1)!))).toBe(true);
    return folder;
  }
  const STAGED = "echo more >> more; \"$git\" add more";
  const WAIT = "touch \"$tools/waits\"; while [ ! -f \"$tools/go\" ]; do sleep 0.1; done";

  realProcessIt("is saved at the first try when only times and file numbers change meanwhile", async () => {
    const task = await firstTurn();
    await add(task);
    // Another program of the sandbox asks for the status, and then the sandbox's real disk takes over from the one it woke up with.
    await duringSaves(1, `touch -d 2001-01-01 parts/one; GIT_OPTIONAL_LOCKS=1 "$git" status
for file in .git/objects/pack/*; do cp "$file" "$file.copy" && mv -f "$file.copy" "$file"; done`);
    await task.say("two");
    expect((await task.ended(2)).status).toBe("succeeded");
    expect(await happened()).toBe(1);
    await oneConversation(task, ["first"]);
    const [save] = await server.db.select({ metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
      eq(workspaceOperations.executionWorkspaceId, (await repositories(task))[0]!.executionWorkspaceId),
      sql`${workspaceOperations.metadata}->>'boundary' like 'repositories:%'`));
    expect([save!.metadata?.saveTiming, save!.metadata?.lastFailure]).toEqual([expect.objectContaining({ outcome: "succeeded" }), undefined]);
  }, CASE_MS);

  realProcessIt("saves the folder once more when somebody changed the added repository during the save, and doesn't fall", async () => {
    const task = await firstTurn();
    await add(task);
    await duringSaves(1, STAGED);
    await task.say("two");
    expect((await task.ended(2)).status).toBe("succeeded");
    expect(await happened()).toBe(1);
    const folder = await oneConversation(task, ["first"]);
    expect(execFileSync("git", ["-C", join(folder, (await repositories(task))[0]!.relativePath), "status", "--porcelain"], { encoding: "utf8" })).toBe("A  more\n");
  }, CASE_MS);

  realProcessIt("lays out a repository that was added while the turn's files were being saved", async () => {
    const task = await firstTurn();
    await add(task, "tides");
    await task.say("two");
    expect((await answered(task, "two")).status).toBe("succeeded");
    // A folder in which nothing changed isn't read again.
    await writeFile(join((await opens(task))[0]!.cwd, "notes"), "new");
    await duringSaves(1, WAIT);
    await task.say("three");
    await waitForCondition("the turn's save is under way", async () => existsSync(inTools("waits")), STEP_MS);
    expect((await task.received()).filter(entry => entry.kind === "finish")).toHaveLength(3);
    await add(task);
    await writeFile(inTools("go"), "");
    expect((await answered(task, "three")).status).toBe("succeeded");
    await calm();
    await task.say("four");
    expect((await answered(task, "four")).status).toBe("succeeded");
    await oneConversation(task, ["first", "two", "three"], ["tides", "plans"]);
  }, CASE_MS);
});

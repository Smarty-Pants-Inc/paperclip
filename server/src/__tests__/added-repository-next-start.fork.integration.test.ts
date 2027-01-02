// An agent asks for another repository (`prepare_repository`). The server lays it out when the task's next turn starts, and saves the whole
// folder in that start. Whatever happens to that start, the task goes on in the same conversation, and a conversation only opens in the
// folder it was saved in. The server is its own process here, with its real Runner, a real database and a store. A sandbox is a folder of
// this machine in which the server's own commands really run. The model is scripted, and it says at each open which turns it finds.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, vi } from "vitest";
import { agents, environmentLeases, executionWorkspaceRepositories, workspaceOperations } from "@paperclipai/db";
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
  /** Start number `count` that fell has ended, for this reason. */
  const fell = async (task: Task, count: number, error: RegExp, code = "setup_failed") => {
    const fallen = async () => (await task.runs()).filter(row => row.run.status === "failed" && !row.owner).map(row => row.run);
    await waitForCondition(`start ${count} falls`, async () => (await fallen()).length >= count, STEP_MS);
    expect((await fallen()).map(run => [run.errorCode, run.error])).toEqual(Array(count).fill([code, expect.stringMatching(error)]));
  };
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
  const CHANGED = /^remote_workspace_archive_changed: check=git_copy key=signature$/;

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

  realProcessIt.each([[true], [false]])("falls when the folder never holds still, and the next start goes on in the same conversation and folder (used-again sandbox: %s)", async reuseLease => {
    const task = await firstTurn({ reuseLease });
    await add(task);
    await duringSaves(100, STAGED);
    await task.say("two");
    await fell(task, 1, CHANGED);
    expect(await happened()).toBe(3);
    await calm();
    await task.say("three");
    expect((await answered(task, "three")).status).toBe("succeeded");
    await oneConversation(task, ["first"]);
    await task.say("four");
    expect((await answered(task, "four")).status).toBe("succeeded");
    await oneConversation(task, ["first", "three"]);
  }, CASE_MS);

  realProcessIt.each([
    ["couldn't fetch the repository", "refuse", /remote_workspace_repository_failed: stage=clone git=network/, "provider_transport_failed"],
    ["was cut off while it fetched the repository", "cut", /operation=repository signal=SIGKILL/, "setup_failed"],
  ] as const)("goes on in the same conversation and folder after a start that %s", async (_name, how, error, code) => {
    const task = await firstTurn();
    await add(task);
    await writeFile(inTools(how), "");
    await task.say("two");
    await fell(task, 1, error, code);
    await calm();
    await task.say("three");
    expect((await answered(task, "three")).status).toBe("succeeded");
    const folder = await oneConversation(task, ["first"]);
    // Nothing of the unfinished copy is left.
    expect(await readdir(join(folder, PLACE))).toEqual([basename((await repositories(task))[0]!.relativePath)]);
  }, CASE_MS);

  realProcessIt("goes on in the same conversation and folder after Retry", async () => {
    const task = await firstTurn();
    await add(task);
    await duringSaves(100, STAGED);
    await task.say("two");
    await fell(task, 1, CHANGED);
    await calm();
    await server.api("POST", `/issues/${task.issueId}/retry`, { observedRunId: (await task.runs()).at(-1)!.run.id, idempotencyKey: randomUUID() });
    expect((await answered(task, "two")).status).toBe("succeeded");
    await oneConversation(task, ["first"]);
  }, CASE_MS);

  realProcessIt.each([["while the folder is being saved"], ["when the folder is saved and the turn hasn't begun"]])("goes on in the same conversation and folder after a Stop %s", async when => {
    const task = await firstTurn(), saving = when.startsWith("while");
    await add(task);
    const stop = async () => { await server.api("POST", `/heartbeat-runs/${(await task.runs()).at(-1)!.run.id}/cancel`, {}); };
    if (saving) {
      await duringSaves(1, WAIT);
      await task.say("two");
      await waitForCondition("the save is under way", async () => existsSync(inTools("waits")), STEP_MS);
      await stop();
      await writeFile(inTools("go"), "");
    } else {
      // After the save the server notes that the repository is there. That write waits for the lock that the case holds.
      const query = (text: string) => server.db.$client.unsafe(text), holder = await server.db.$client.reserve();
      await holder.unsafe("select pg_advisory_lock(4711)");
      await query(`create function wait_for_the_case() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(4711); return new; end $$;
        create trigger wait_for_the_case before update on execution_workspace_repositories for each row when (new.state = 'ready') execute function wait_for_the_case()`);
      try {
        await task.say("two");
        await waitForCondition("the folder is saved", async () => (await query("select 1 from pg_locks where locktype = 'advisory' and objid = 4711 and not granted")).length > 0, STEP_MS);
        await stop();
      } finally {
        await holder.unsafe("select pg_advisory_unlock(4711)");
        holder.release();
        await query("drop trigger wait_for_the_case on execution_workspace_repositories; drop function wait_for_the_case()");
      }
    }
    const stopped = (await task.runs()).at(-1)!.run;
    await waitForCondition("the stopped start has let its sandbox go", async () => (await server.db.select({ status: environmentLeases.status }).from(environmentLeases)
      .where(eq(environmentLeases.heartbeatRunId, stopped.id))).every(lease => lease.status === "released"), STEP_MS);
    expect((await task.runs()).map(row => row.run.status)).toEqual(["succeeded", "cancelled"]);
    await calm();
    await task.say("three");
    expect((await answered(task, "three")).status).toBe("succeeded");
    await oneConversation(task, ["first"]);
  }, CASE_MS);

  realProcessIt("goes on in the same conversation and folder when the server ends while the folder is being saved", async () => {
    const task = await firstTurn();
    await add(task);
    await duringSaves(1, WAIT);
    await task.say("two");
    await waitForCondition("the save is under way", async () => existsSync(inTools("waits")), STEP_MS);
    await server.kill();
    await writeFile(inTools("go"), "");
    await server.start();
    expect((await answered(task, "two")).status).toBe("succeeded");
    await oneConversation(task, ["first"]);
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

  realProcessIt("gives the folder up after the second such fall, so the task never stands still", async () => {
    const task = await firstTurn();
    await add(task);
    await duringSaves(100, STAGED);
    for (const [index, word] of ["two", "three"].entries()) { await task.say(word); await fell(task, index + 1, CHANGED); }
    await calm();
    await task.say("four");
    expect((await answered(task, "four")).status).toBe("succeeded");
    const seen = await opens(task);
    expect(seen.map(entry => entry.method)).toEqual(["thread/start", "thread/start"]);
    expect(basename(seen[1]!.cwd)).not.toBe(basename(seen[0]!.cwd));
  }, CASE_MS);

  realProcessIt.each([["at its save"], ["while it fetched"]])("comes back to its sandbox when the start before fell there %s and another sandbox has had the folder since", async where => {
    const task = await firstTurn(), first = (await task.runs())[0]!.run.agentId;
    const [worker] = await server.db.select().from(agents).where(eq(agents.id, first));
    const environment = await server.api("POST", `/companies/${worker!.companyId}/environments`, { name: `Other sandboxes ${worker!.companyId}`, driver: "sandbox",
      config: { provider: "loopback", reuseLease: true, runnerLifecycleMode: "per_turn" } });
    const [other] = await server.db.insert(agents).values({ companyId: worker!.companyId, name: "Other worker", role: "engineer", status: "active",
      adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig, runtimeConfig: worker!.runtimeConfig, permissions: {},
      defaultEnvironmentId: environment.id }).returning({ id: agents.id });
    /** The task goes to this agent, and its start ends like this. Every agent has a sandbox of its own. */
    const give = async (assigneeAgentId: string, status: string) => {
      const count = (await task.runs()).length;
      await server.api("PATCH", `/issues/${task.issueId}`, { assigneeAgentId, status: "todo" });
      await waitForCondition(`the start ends (${status})`, async () => {
        const rows = await task.runs();
        return rows.length > count && rows.every(row => !["queued", "running", "scheduled_retry"].includes(row.run.status) && !row.owner);
      }, STEP_MS);
      const last = (await task.runs()).at(-1)!.run;
      expect([last.agentId, last.status], last.error ?? "").toEqual([assigneeAgentId, status]);
    };
    await give(other!.id, "succeeded");
    await add(task);
    if (where === "at its save") await duringSaves(100, STAGED); else await writeFile(inTools("cut"), "");
    await give(first, "failed");
    await calm();
    await give(other!.id, "succeeded");
    await give(first, "succeeded");
    expect(new Set((await opens(task)).map(entry => basename(entry.cwd))).size).toBe(1);
  }, CASE_MS);
});

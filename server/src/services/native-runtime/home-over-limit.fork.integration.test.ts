// Fork: the conversation is saved whatever its agent's home holds. What doesn't fit is named, and its sandbox is kept for a time.
// Real queue, worker, PostgreSQL, object store, executor, Runner and files; only the provider and the model are stand-ins.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { closeSync, existsSync, openSync, readdirSync, readFileSync, statSync, truncateSync } from "node:fs";
import { mkdir, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, environments, issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { HOME_LEFT_OUT_KEY } from "../home-left-out.fork.js";
import { nativeHomeLimit, homesBrokeOff } from "./native-home-limit.fork.js";

describeEmbeddedPostgres("a conversation whose agent's home is too large for a save", () => {
  const fixture = nativeRestartFixture(), real = { ...nativeHomeLimit };
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.uploadsReplaceFolder = true;
  });
  afterEach(async () => { Object.assign(nativeHomeLimit, real); homesBrokeOff.clear(); await t?.close(); }, 180_000);

  /** One answered message, and its save. */
  async function turn(words: string, savedWithin = 60_000) {
    const begun = Date.now();
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? words).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(row => row.status === "current").map(row => row.runId), { timeout: savedWithin, message: `"${words}" is saved` }).toEqual([last.id]);
    // The object store has it first, this server's own folder a moment later.
    await expect.poll(() => Date.parse(manifest().completedAt), { timeout: 20_000 }).toBeGreaterThanOrEqual(begun);
    return last;
  }
  const newest = () => [...t.boxes.keys()].at(-1)!;
  /** The home of the session in a box, as the host sees it. */
  async function homeOf(box: string) {
    const session = createHash("sha256").update((await t.runs()).at(-1)!.nativeSessionId!).digest("hex");
    const runner = execFileSync("find", [t.boxes.get(box)!.outside("/box"), "-path", `*/sessions/${session}/runner`, "-prune"], { encoding: "utf8" }).trim();
    expect(runner).not.toBe("");
    return join(runner, "pi-sessions", session, "pi-home");
  }
  async function put(files: Record<string, number>) {
    const home = await homeOf(newest());
    for (const [path, bytes] of Object.entries({ "agent/settings.json": 2, ...files })) {
      await mkdir(dirname(join(home, path)), { recursive: true });
      await writeFile(join(home, path), ""); await truncate(join(home, path), bytes);
    }
    return home;
  }
  /** The save on this server: its manifest, and whether it holds a path of the home. */
  const manifestPath = () => execFileSync("find", [t.controller, "-path", "*/failover-backups/current/manifest.json"], { encoding: "utf8" }).trim();
  const manifest = () => { try { return JSON.parse(readFileSync(manifestPath(), "utf8")); } catch { return {}; } };
  function save() {
    const home = execFileSync("find", [join(dirname(manifestPath()), "runner"), "-name", "pi-home"], { encoding: "utf8" }).trim();
    return { leftOut: manifest().homeNotSaved?.leftOut as { reason: string; paths: string[] } | undefined,
      holds: (path: string) => existsSync(join(home, path)), size: (path: string) => statSync(join(home, path)).size };
  }
  /** What an unfinished save would leave: its copy in a box, on this server's disk, or its archive. */
  const leftovers = () => [t.controller, ...[...t.boxes.values()].map(box => box.outside("/box"))].flatMap(root => execFileSync("find", [root, "(",
    "-name", ".pending-*", "-o", "-name", ".paperclip-checkpoint-*", ")", "-prune", "-print"], { encoding: "utf8" }).split("\n").filter(Boolean))
    .concat(readdirSync(tmpdir()).filter(name => name.startsWith("pc-harness-upload-")));
  const marks = () => t.db.select().from(environmentLeases).where(and(eq(environmentLeases.issueId, t.issueId), sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`));
  /** Another image in the environment's settings: no box made before fits, and the conversation goes on in a new one. */
  const changeEnvironment = (to = "second") => t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify({ from: `box:${to}` })}::jsonb` }).where(eq(environments.id, t.environmentId));
  const cleanUp = async () => { for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); };
  const heard = async (words: string) => (await t.turns()).find(entry => entry.text!.includes(words))!.text!;
  const notices = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))
    .orderBy(desc(issueComments.createdAt))).map(row => row.body).filter(body => body.includes("working folders"));
  /** The time the folders are kept is over. */
  const later = () => t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${HOME_LEFT_OUT_KEY},retainUntil}`}::text[], '"2026-01-01T00:00:00.000Z"'::jsonb)` })
    .where(sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`);
  const sameConversation = async () => { const opens = await t.opens(); expect(opens.slice(1)).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread }))); };

  // Seen on a real conversation of 0.6 MB: every save was refused after a package of 3.4 GB had been made.
  boxIt("is saved beside two checkouts of 262,000 files and 11.6 GB, and goes on in a new sandbox", async () => {
    await turn("Check March.");
    const old = newest(), home = await put({ "scratch/notes.md": 7 });
    for (const [name, count] of [["pc", 140_000], ["up", 122_000]] as const) execFileSync("sh", ["-c",
      `mkdir -p "$1/.git" "$1/node_modules/.bin" && cd "$1/node_modules" && seq ${count} | xargs touch && truncate -s 5800M big && ln -s ../1 .bin/one`, "fill", join(home, "scratch", name)]);
    // Never a package over the limit, not even a part of one, in the sandbox or on the way.
    let largest = 0;
    t.provider.refuse = ({ direction, from, providerLeaseId }) => {
      if (direction === "out") largest = Math.max(largest, Number(execFileSync("du", ["-s", "--apparent-size", "-B1", t.boxes.get(providerLeaseId)!.outside(from)], { encoding: "utf8" }).split("\t")[0]));
      return false;
    };
    await turn("Check April too.");
    expect(save().leftOut).toMatchObject({ reason: "too_large", paths: ["scratch/pc", "scratch/up"] });
    expect(save().holds("scratch/notes.md") && save().holds("agent/settings.json")).toBe(true);
    expect(largest).toBeGreaterThan(0);
    expect(largest).toBeLessThan(64 * 1024 * 1024);

    await changeEnvironment();
    await turn("Please go on.");
    await sameConversation();
    expect(newest()).not.toBe(old);
    expect(await heard("Please go on.")).toContain("these are not in it: `~/scratch/pc`, `~/scratch/up`");
    expect(await notices(), "nothing she could miss").toEqual([]);
    expect(existsSync(join(await homeOf(newest()), "scratch/notes.md"))).toBe(true);

    // The old sandbox has the only copy: stopped, never destroyed, until the time is over.
    await cleanUp();
    expect(t.boxes.has(old)).toBe(true);
    expect(existsSync(join(home, "scratch/pc/node_modules/big"))).toBe(true);
    const { nextHomeLeftOutExpiryAt } = await import("../home-left-out.fork.js");
    const [mark, ...others] = await marks();
    expect(others).toEqual([]);
    expect(await nextHomeLeftOutExpiryAt(t.db), "the cleanup wakes for its end").toBe(Date.parse((mark!.metadata![HOME_LEFT_OUT_KEY] as { retainUntil: string }).retainUntil));
    await later(); await cleanUp();
    expect(t.boxes.has(old)).toBe(false);
    expect(await nextHomeLeftOutExpiryAt(t.db)).toBeNull();
  }, 280_000);

  // Seen on another conversation: 281,980 files and 8.7 GB, one of them a zip of 2.7 GB. The package was fetched three times, 19 GB
  // lay on the server's disk, the next run failed and the conversation was lost.
  boxIt("fetches nothing too large for a home of 282,000 files with a zip of 2.7 GB", async () => {
    // The stand-in store takes objects up to 16 MB. The home has its true size.
    Object.assign(nativeHomeLimit, { maxBytes: 10_000_000 });
    await turn("Check March.");
    const home = await put({ "work/export.zip": 2_700_000_000, "work/plan.md": 9 });
    execFileSync("sh", ["-c", 'cd "$1" && mkdir -p a/files b/files && (cd a/files && seq 150000 | xargs touch) && (cd b/files && seq 131980 | xargs touch) && truncate -s 3G a/one b/two', "fill", home]);
    const sizes: number[] = [];
    t.provider.refuse = ({ direction, from, to, providerLeaseId }) => {
      if (direction === "out" && to.includes("/failover-backups/")) sizes.push(Number(execFileSync("sh", ["-c", 'find "$1" | wc -l', "count", t.boxes.get(providerLeaseId)!.outside(from)], { encoding: "utf8" })));
      return false;
    };
    await turn("Check April too.");
    expect(sizes, "one package, and a small one").toEqual([expect.any(Number)]);
    expect(sizes[0]).toBeLessThan(100);
    expect(save().leftOut).toMatchObject({ reason: "too_large", paths: ["a/files", "a/one", "b/files", "b/two", "work/export.zip"] });
    expect(save().holds("work/plan.md"), "what is beside the zip").toBe(true);
    expect(leftovers()).toEqual([]);
    await turn("Please go on.");
    await sameConversation();
  }, 280_000);

  boxIt("leaves nothing of a refused package behind when the home grew after it was measured, and saves it at the next try", async () => {
    await turn("Check March.");
    await put({ "notes/a.md": 5 });
    let packages = 0;
    t.provider.refuse = ({ direction, from, to, providerLeaseId }) => {
      if (direction !== "out" || !to.includes("/failover-backups/") || ++packages > 1) return false;
      // Now it is over the archive's own 4 GB.
      const late = join(t.boxes.get(providerLeaseId)!.outside(from), "late");
      closeSync(openSync(late, "w")); truncateSync(late, 4_400_000_000);
      return false;
    };
    await turn("Check April too.", 200_000);
    expect(packages, "refused once, then saved").toBe(2);
    expect(leftovers()).toEqual([]);
  }, 280_000);

  // Seen on a real conversation: 1,738 MB in 34,302 files, within every limit. Each try ended after 300 seconds without an answer, three
  // times, and the session was closed unsaved. Half-made packages stayed in the sandbox.
  boxIt("is saved without the home after a package that took too long, and tries it again an hour later", async () => {
    Object.assign(nativeHomeLimit, { slowMs: 0, slowBytes: 1_000_000 });
    await turn("Check March.");
    const old = newest(); await put({ ".local/state/one": 2_000_000, ".local/state/tool/sessions/talk.jsonl": 5, "scratch/notes.md": 7 });
    const manager = t.pluginWorkerManager as unknown as { call: (...args: any[]) => Promise<any> }, call = manager.call;
    const packages: string[] = [];
    let slow = true;
    manager.call = async (plugin, method, params, ...rest) => {
      const script = method === "environmentExecute" ? String(params?.args?.[1] ?? "") : "";
      if (!script.includes(".paperclip-checkpoint-") || !script.includes(" -cf ")) return call(plugin, method, params, ...rest);
      const kind = !script.includes("pi-home/scratch") ? "whole" : script.includes("pi-home/agent'") ? "file" : "conversation";
      packages.push(kind);
      const answer = await call(plugin, method, params, ...rest);
      // The command ran and left its package. Nobody hears of its end.
      if (kind === "whole" && slow) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
      return answer;
    };
    try {
      await turn("Check April too.");
      expect(packages, "once whole, then smaller").toEqual(["whole", "conversation"]);
      expect(save().leftOut).toMatchObject({ reason: "too_slow", paths: [".local/state/one", "scratch"] });
      expect([save().holds("agent/settings.json"), save().holds(".local/state/tool/sessions/talk.jsonl")]).toEqual([true, true]);
      expect(leftovers()).toEqual([]);
      // Another process of this server knows it from the lease.
      homesBrokeOff.clear();
      await turn("Check May.");
      expect(packages.slice(2), "not whole again within the hour").toEqual(["conversation"]);
      expect(await heard("Check May.")).toContain("Saving your home directory took too long");
      // It was a bad moment of the sandbox. An hour later all of it is tried again, and saved.
      slow = false; homesBrokeOff.clear();
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${HOME_LEFT_OUT_KEY},brokeOff,at}`}::text[], ${JSON.stringify(new Date(Date.now() - 61 * 60_000).toISOString())}::jsonb)` })
        .where(sql`${environmentLeases.metadata} ? ${HOME_LEFT_OUT_KEY}`);
      await turn("Check June.");
      expect(packages.slice(3)).toEqual(["whole"]);
      expect([save().leftOut, save().holds(".local/state/one"), await marks()], "and nothing of it is remembered").toEqual([undefined, true, []]);
      await changeEnvironment();
      await turn("Please go on.");
      await sameConversation();
      expect(existsSync(join(await homeOf(newest()), ".local/state/one"))).toBe(true);
      await cleanUp();
      expect(t.boxes.has(old), "nothing is only in it").toBe(false);
    } finally { manager.call = call; }
  }, 280_000);

  boxIt("tells its agent once for each list, and a person once what they might miss", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April.");
    expect(await heard("Check April.")).not.toContain("Your home directory");
    await turn("Check May.");
    expect(await heard("Check May.")).toContain("These are only in this sandbox and are lost when it ends: `~/reports/may.pdf`");
    await turn("Check June.");
    expect(await heard("Check June."), "the same list").not.toContain("Your home directory");
    await put({ "drafts/all.bin": 7_000_000 });
    await turn("Check July.");
    await turn("Check August.");
    expect(await heard("Check August.")).toContain("`~/drafts/all.bin`, `~/reports/may.pdf`");
    expect(await notices(), "they are still there").toEqual([]);

    await changeEnvironment();
    await turn("Please go on.");
    expect(await heard("Please go on.")).toContain("these are not in it");
    await turn("And one more.");
    expect(await heard("And one more.")).not.toContain("Your home directory");
    expect(await notices()).toEqual([expect.stringMatching(/^The agent continues in a new sandbox, and some .* did not come along: ~\/drafts\/all\.bin, ~\/reports\/may\.pdf\. They are kept until /)]);
    await sameConversation();
  }, 280_000);

  // A sandbox that was just woken can list slowly and pack in time.
  boxIt("is saved with its home as before when that can't be listed in time", async () => {
    await turn("Check March.");
    await put({ "notes/a.md": 5 });
    nativeHomeLimit.listSeconds = 0.000001;
    await turn("Check April too.");
    expect([save().leftOut, save().holds("notes/a.md"), await marks()]).toEqual([undefined, true, []]);
  }, 280_000);

  boxIt("is saved without its home when a folder in that is too large and its name can't stay out", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(); await put({ "it's $5/a": 6_000_000, "notes/a.md": 5 });
    await turn("Check April too.");
    expect([save().leftOut?.paths, save().holds("notes/a.md")]).toEqual([["."], false]);
    await changeEnvironment();
    await turn("Please go on.");
    await sameConversation();
    expect(await heard("Please go on.")).toContain("nothing of it is here");
    await cleanUp();
    expect(t.boxes.has(old)).toBe(true);
  }, 280_000);

  boxIt("keeps no sandbox for folders that a tool fills again, and one for a folder under scratch", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const first = newest(); await put({ ".npm/_logs/a": 6_000_000 });
    await turn("Check April.");
    expect(save().leftOut?.paths).toEqual([".npm/_logs"]);
    await changeEnvironment();
    await turn("Check May.");
    expect(await heard("Check May.")).toContain("these are not in it: `~/.npm/_logs`");
    await cleanUp();
    expect(t.boxes.has(first)).toBe(false);
    const second = newest(); await put({ "scratch/pc/.git/HEAD": 1, "scratch/pc/a": 6_000_000 });
    await turn("Check June.");
    await changeEnvironment("third");
    await turn("Check July.");
    await cleanUp();
    expect(t.boxes.has(second)).toBe(true);
    expect(await notices(), "nothing she could miss").toEqual([]);
  }, 280_000);

  boxIt("is saved with all of a home that fits, and its old sandbox goes", async () => {
    await turn("Check March.");
    const old = newest();
    await put({ "data/one": 12_000_000, "notes/a.md": 5 });
    await turn("Check April too.");
    expect([save().leftOut, save().size("data/one"), save().holds("notes/a.md")]).toEqual([undefined, 12_000_000, true]);
    expect(await marks()).toEqual([]);
    await changeEnvironment();
    await turn("Please go on.");
    expect(statSync(join(await homeOf(newest()), "data/one")).size).toBe(12_000_000);
    expect(await heard("Please go on.")).not.toContain("Your home directory");
    await cleanUp();
    expect(t.boxes.has(old)).toBe(false);
  }, 280_000);

  // An upload replaces the folder it goes to. A save is never brought back into the sandbox it was made from: a Runner ran there.
  boxIt("leaves its folders where they are when another server's start in that sandbox is cut off", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const [box] = t.boxes.keys(), home = await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    const { closeWarmNativeSessionsForEnvironment } = await import("./native-session-executor.js");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const other = await t.otherServer(), before = t.transfers.length;
    let cut = false;
    t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say("Please go on.", { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => cut, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    for (const end = Date.now() + 120_000; Date.now() < end && !(await t.heard("Please go on."));) {
      const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(and(eq(nativeRunFinalizations.runId, last.id), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const runs = (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"}`).join("; ");
    expect(await t.heard("Please go on."), runs).toBe(1);
    const into = t.transfers.slice(before).filter(transfer => transfer.providerLeaseId === box && transfer.direction === "in").map(transfer => transfer.to);
    process.stdout.write(`UPLOADS INTO THE SAME SANDBOX ${JSON.stringify(into)} boxes=${t.boxes.size} runs=${runs}\n`);
    expect(into.filter(path => path.endsWith("/runner")), "no save goes back into it").toEqual([]);
    expect(existsSync(join(home, "reports/may.pdf")), "the only copy, in its place").toBe(true);
  }, 280_000);

  boxIt.each([["stops it", false], ["has no stop", true]] as const)("keeps the only copy of its folders when a wake says expired and the sandbox is there, and its provider %s", async (_how, cannotStop) => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    t.provider.cannotStop = cannotStop;
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    t.provider.resume = () => "expired";
    t.provider.inspect = () => "active";
    const { closeWarmNativeSessionsForEnvironment } = await import("./native-session-executor.js");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(and(eq(environmentLeases.providerLeaseId, old), eq(environmentLeases.status, "retained")));
    await turn("Please go on.");
    expect(newest()).not.toBe(old);
    await cleanUp();
    expect(t.boxes.has(old) && existsSync(join(home, "reports/may.pdf"))).toBe(true);
    expect([...t.running], "only the new one costs money").toEqual([newest()]);
  }, 280_000);
});

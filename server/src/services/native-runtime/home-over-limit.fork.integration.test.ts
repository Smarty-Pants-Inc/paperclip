// Fork: a home that fits is saved whole. One that its archive would refuse no longer costs the conversation: folders stay out, every
// one of them is named to the session's agent, and the sandbox that has them is kept for a time.
// Real queue, worker, PostgreSQL, object store, executor, Runner and files; only the provider and the model are stand-ins.
import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, rm, truncate, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentTaskSessions, environmentLeases, environments, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { logger } from "../../middleware/logger.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { settleRetainedOrphanSandbox } from "../environment-retained-orphan-settlement.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { homeLeftOutHeld, homeLeftOutTurnNotice, keepSandboxForHomeLeftOut } from "../home-left-out.fork.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY, SANDBOX_STOP_AND_RETAIN_KEY } from "../sandbox-stop-and-retain.js";
import { nativeHomeLimit } from "./native-home-limit.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("a conversation and its agent's home", () => {
  const fixture = nativeRestartFixture(), real = { ...nativeHomeLimit };
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.uploadsReplaceFolder = true;
  });
  afterEach(async () => { Object.assign(nativeHomeLimit, real); await t?.close(); }, 180_000);

  /** One answered message, and its save. */
  async function turn(words: string, context?: Record<string, unknown>) {
    const begun = Date.now();
    await t.say(words, context);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? words).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, last.id)))
      .map(row => row.status), { timeout: 60_000, message: `"${words}" is saved` }).toEqual(["current"]);
    // The object store has it first, the lease a moment later.
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id)))
      .some(row => Date.parse((row.metadata?.nativeHarnessBackup as { completedAt?: string } | undefined)?.completedAt ?? "") >= begun), { timeout: 20_000 }).toBe(true);
    return last;
  }
  const newest = () => [...t.boxes.keys()].at(-1)!;
  /** The home of the last run's session in a box, as the host sees it. */
  async function homeOf(box: string) {
    const session = createHash("sha256").update((await t.runs()).at(-1)!.nativeSessionId!).digest("hex");
    const runner = execFileSync("find", [t.boxes.get(box)!.outside("/box"), "-path", `*/sessions/${session}/runner`, "-prune"], { encoding: "utf8" }).trim();
    expect(runner).not.toBe("");
    return join(runner, "pi-sessions", session, "pi-home");
  }
  async function fill(home: string, files: Record<string, number>) {
    for (const [path, bytes] of Object.entries(files)) {
      await mkdir(dirname(join(home, path)), { recursive: true });
      await writeFile(join(home, path), ""); await truncate(join(home, path), bytes);
    }
    return home;
  }
  const put = async (files: Record<string, number>) => fill(await homeOf(newest()), files);
  const missing = async (...paths: string[]) => { const home = await homeOf(newest()); return paths.filter(path => !existsSync(join(home, path))); };
  /** Another image in the environment's settings: no box made before fits, and the conversation goes on in a new one. */
  const newBox = (image: string) => t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify({ from: `box:${image}` })}::jsonb` }).where(eq(environments.id, t.environmentId));
  const cleanUp = async () => { for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); };
  /** What this server does with a stopped sandbox that nothing needs any more. */
  async function settleOrphans() {
    for (const lease of await t.db.select().from(environmentLeases)) await settleRetainedOrphanSandbox(t.db,
      { recordId: lease.id, runId: lease.heartbeatRunId } as Parameters<typeof settleRetainedOrphanSandbox>[1], { now: new Date(), proof: { reason: "test" } as never });
    await cleanUp();
  }
  /** The warm session of the last turn is closed. */
  const idle = async () => { await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }); };
  const heard = async (words: string) => (await t.turns()).find(entry => entry.text!.includes(words))!.text!;
  const told = async (issueId = t.issueId) => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system"))))
    .map(row => row.body).filter(body => body.includes("The agent continues in a new sandbox"));
  const sameConversation = async () => { const opens = await t.opens(); expect(opens.slice(1)).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread }))); };
  const HOME = "## Your home directory";

  boxIt("brings every file of a home that fits into a new sandbox, also what an agent changed in packages and caches", async () => {
    await turn("Check March.");
    const old = newest(), files = { "notes/a.md": 5, "app/package.json": 2, "app/local.patch": 6, "app/node_modules/p/only.md": 7, "agent/project/package.json": 2,
      "agent/project/node_modules/p/only.md": 7, ".cache/pip/only.md": 7, ".pnpm-store/only.md": 7 };
    const home = await put(files);
    for (const at of ["app", "agent/project"]) execFileSync("sh", ["-c", 'cd "$1" && git init -q && printf "node_modules\\nlocal.patch\\n" > .git/info/exclude', "init", join(home, at)]);
    await turn("Check April too.");
    await newBox("second");
    await turn("Please go on.");
    expect(await missing(...Object.keys(files))).toEqual([]);
    expect(await heard("Please go on.")).not.toContain(HOME);
    await sameConversation();
    await cleanUp();
    expect(t.boxes.has(old), "nothing is only in the old one").toBe(false);
  }, 280_000);

  // One slow moment of the sandbox. The save is made again as before, whole.
  boxIt("is packed whole again after a package that took too long", async () => {
    Object.assign(nativeHomeLimit, { slowMs: 0, slowBytes: 0, slowFiles: 0 });
    await turn("Check March.");
    const files = { "agent/settings.json": 2, "agent/sessions/prior.jsonl": 5, ".local/state/tool/sessions/talk.jsonl": 5, "writer's draft/a.md": 4, "reports/may.pdf": 2_000_000 };
    await put(files);
    const manager = t.pluginWorkerManager as unknown as { call: (...args: any[]) => Promise<any> }, call = manager.call;
    let packages = 0;
    manager.call = async (plugin, method, params, ...rest) => {
      const script = method === "environmentExecute" ? String(params?.args?.[1] ?? "") : "", answer = await call(plugin, method, params, ...rest);
      if (script.includes(".paperclip-checkpoint-") && script.includes(" -cf ") && ++packages === 1) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Command timed out: ETIMEDOUT" });
      return answer;
    };
    try { await turn("Check April too."); } finally { manager.call = call; }
    expect(packages).toBe(2);
    await newBox("second");
    await turn("Please go on.");
    expect(await missing(...Object.keys(files))).toEqual([]);
    await sameConversation();
  }, 280_000);

  // Seen on a real conversation of 0.6 MB: every save was refused after a package of 3.4 GB had been made. True sizes and limits.
  boxIt("is saved beside two checkouts of 262,000 files and 11.6 GB, with one small package", async () => {
    await turn("Check March.");
    const home = await put({ "scratch/notes.md": 7, "scratch/pc/src/a.ts": 9, "scratch/up/src/b.ts": 9 });
    for (const [name, count] of [["pc", 140_000], ["up", 122_000]] as const) execFileSync("sh", ["-c",
      `mkdir -p "$1/.bin" && cd "$1" && seq ${count} | xargs touch && truncate -s 5800M big && ln -s ../1 .bin/one`, "fill", join(home, "scratch", name, "node_modules")]);
    const packages: number[] = [];
    t.provider.refuse = ({ direction, from, to, providerLeaseId }) => {
      if (direction === "out" && to.includes("/failover-backups/")) packages.push(Number(execFileSync("du", ["-s", "--apparent-size", "-B1", t.boxes.get(providerLeaseId)!.outside(from)], { encoding: "utf8" }).split("\t")[0]));
      return false;
    };
    await turn("Check April too.");
    expect(packages).toEqual([expect.any(Number)]);
    expect(packages[0]).toBeLessThan(64 * 1024 * 1024);
    await newBox("second");
    await turn("Please go on.");
    await sameConversation();
    expect(await missing("scratch/notes.md", "scratch/pc/src/a.ts", "scratch/up/src/b.ts")).toEqual([]);
    for (const name of ["pc", "up"]) expect(await heard("Please go on.")).toContain(`- \`~/scratch/${name}/node_modules\` (can be fetched again)`);
    expect(await told(), "nothing that a person could miss").toEqual([]);
  }, 280_000);

  boxIt("names everything that stays out of a home that is too large, once for each list, and keeps its sandbox until the time is over", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(), home = await put({ "agent/settings.json": 2, "web/node_modules/one/index.js": 5_500_000, "web/src/a.ts": 9, "reports/Jane Doe.pdf": 6_000_000, "notes/a.md": 5 });
    await turn("Check April.");
    expect(await heard("Check April.")).not.toContain(HOME);
    await turn("Check May.");
    expect(await heard("Check May.")).toContain("These are only in this sandbox");
    expect(await heard("Check May.")).toContain("- `~/reports/Jane Doe.pdf` (only copy)");
    expect(await heard("Check May.")).toContain("- `~/web/node_modules` (can be fetched again)");
    await turn("Check June.");
    expect(await heard("Check June."), "the same list").not.toContain(HOME);
    expect(await told(), "all of it is still there").toEqual([]);

    await newBox("second");
    await turn("Please go on.");
    await sameConversation();
    expect(await missing("agent/settings.json", "web/src/a.ts", "notes/a.md")).toEqual([]);
    expect(await heard("Please go on.")).toMatch(/You are in a new sandbox, and these did not come along. The old sandbox should still be there, stopped, until \w+ \d+:/);
    expect(await heard("Please go on.")).toContain("- `~/reports/Jane Doe.pdf` (only copy)");
    await turn("And one more.");
    expect(await heard("And one more.")).not.toContain(HOME);
    expect(await told(), "one line, without a name").toEqual([expect.stringMatching(/so one part of it did not come along. The old sandbox should still be there until \w+ \d+\. Ask the agent/)]);

    await settleOrphans();
    expect([existsSync(join(home, "reports/Jane Doe.pdf")), existsSync(join(home, "web/node_modules/one/index.js"))]).toEqual([true, true]);
    expect([...t.running], "only the new one costs money").toEqual([newest()]);
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHomeLeftOut,until}', '"2026-01-01T00:00:00.000Z"')` }).where(sql`${environmentLeases.metadata} ? 'nativeHomeLeftOut'`);
    await settleOrphans();
    expect(t.boxes.has(old)).toBe(false);
  }, 280_000);

  boxIt("keeps the only copy of one session when another session of the same sandbox is saved whole, and tells the other nothing", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/private forecast.pdf": 6_000_000 });
    await turn("Check April too.");
    // Another task of the agent, in the same folder and so in the same sandbox.
    const [first] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Open to all", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, projectId: first!.projectId, executionWorkspaceId: first!.executionWorkspaceId,
      executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: first!.executionWorkspaceSettings });
    await idle();
    t.workOn(other);
    await turn("Another matter.");
    expect(newest(), "the same sandbox").toBe(old);
    await turn("Still the other matter.");
    await newBox("second");
    await turn("The other matter goes on.");
    expect(newest()).not.toBe(old);
    for (const words of ["Another matter.", "Still the other matter.", "The other matter goes on."]) expect(await heard(words)).not.toContain("private forecast");
    expect(await told(other)).toEqual([]);
    await cleanUp();
    expect(t.boxes.has(old) && existsSync(join(home, "reports/private forecast.pdf"))).toBe(true);
  }, 280_000);

  // A cleanup can stop the sandbox under the lease of another task, which was the last to use it.
  boxIt("tells only the session whose home it was, under whichever lease its sandbox is stopped", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const box = newest(); await put({ "reports/private forecast.pdf": 6_000_000 });
    const mine = await turn("Check April too.");
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, mine.id)), [first] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const other = { issueId: randomUUID(), runId: randomUUID(), session: randomUUID(), leaseId: randomUUID() }, { nativeHomeLeftOut: _mark, ...metadata } = lease!.metadata!;
    await t.db.insert(issues).values({ ...first!, id: other.issueId, issueNumber: null, identifier: null, title: "Open to all", checkoutRunId: null, executionRunId: null });
    await t.db.insert(heartbeatRuns).values({ id: other.runId, companyId: t.companyId, agentId: t.agentId, status: "succeeded", nativeIssueId: other.issueId, nativeSessionId: other.session });
    await t.db.insert(environmentLeases).values({ ...lease!, id: other.leaseId, issueId: other.issueId, heartbeatRunId: other.runId, metadata, createdAt: new Date() });
    await keepSandboxForHomeLeftOut(t.db, { id: other.leaseId });
    const ask = (issueId: string, session: string) => homeLeftOutTurnNotice(t.db, { companyId: t.companyId, issueId, session, providerLeaseId: "a new sandbox" });
    expect(await ask(other.issueId, other.session)).toBeNull();
    expect(await told(other.issueId)).toEqual([]);
    expect(await ask(t.issueId, mine.nativeSessionId!)).toContain("- `~/reports/private forecast.pdf` (only copy)");
    expect(await told()).toHaveLength(1);
    expect(t.boxes.has(box)).toBe(true);
  }, 280_000);

  /** The database refuses a write to a lease that `when` describes, until the answer is called. */
  async function refuseLeaseWrite(when: string) {
    await t.db.execute(sql.raw("create function refuse_lease_write() returns trigger as $$ begin raise exception 'refused by the test'; end $$ language plpgsql"));
    await t.db.execute(sql.raw(`create trigger refuse_lease_write before update on environment_leases for each row when (${when}) execute function refuse_lease_write()`));
    return () => t.db.execute(sql.raw("drop trigger refuse_lease_write on environment_leases; drop function refuse_lease_write()"));
  }

  // The names of files are for the conversation whose home it was. The task can go on in another one, which never had those files.
  boxIt.each([["the saved session may not be resumed", false], ["another provider's account answers", true]] as const)("tells a new conversation of the same task no names when %s", async (_why, otherAccount) => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    await put({ "reports/private forecast.pdf": 6_000_000 });
    const before = await turn("Check April too.");
    await idle();
    await newBox("second");
    if (otherAccount) {
      const [agent] = await t.db.select({ config: agents.adapterConfig }).from(agents).where(eq(agents.id, t.agentId));
      await t.db.update(agents).set({ adapterConfig: { ...agent!.config, model: "elsewhere/other" } }).where(eq(agents.id, t.agentId));
    // The row still names the session, but no run that vouches for it.
    } else await t.db.update(agentTaskSessions).set({ lastRunId: null }).where(eq(agentTaskSessions.agentId, t.agentId));
    const next = await turn("Please go on.");
    expect(next.nativeSessionId).not.toBe(before.nativeSessionId);
    expect(await heard("Please go on.")).not.toContain("private forecast");
    expect(await heard("Please go on.")).not.toContain(HOME);
    expect(await told(), "nor does the task say that this conversation goes on").toEqual([]);
  }, 280_000);

  boxIt("is saved whole again although the word that its sandbox is kept can't be taken back", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    await rm(join(home, "reports/may.pdf"));
    const allow = await refuseLeaseWrite("old.metadata ? 'nativeHomeLeftOut' and not new.metadata ? 'nativeHomeLeftOut'");
    const warned = vi.spyOn(logger, "warn");
    try {
      await turn("Check May.");
      await newBox("second");
      await turn("Please go on.");
      await sameConversation();
      expect((await t.turns()).at(-1)!.before).toBe(3);
      // The start closes the session in the old sandbox, with a last save.
      expect(warned.mock.calls.map(call => String(call.at(-1))).filter(words => words.includes("close failed"))).toEqual([]);
      await cleanUp();
      expect(t.boxes.has(old), "it is only kept longer").toBe(true);
    } finally { warned.mockRestore(); await allow(); }
  }, 280_000);

  boxIt("stops a sandbox for its home and says so in one write", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    await put({ "reports/may.pdf": 6_000_000 });
    const last = await turn("Check April too.");
    await idle();
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id)))[0]!;
    const before = await lease();
    const allow = await refuseLeaseWrite(`new.metadata->'${ORPHANED_SANDBOX_RECOVERY_KEY}'->>'homeLeftOut' = 'true'`);
    try { await expect(keepSandboxForHomeLeftOut(t.db, before)).rejects.toThrow(); } finally { await allow(); }
    expect(await lease(), "nothing is written").toEqual(before);
    expect(await keepSandboxForHomeLeftOut(t.db, before)).toBe(true);
    expect((await lease()).metadata).toMatchObject({ [SANDBOX_STOP_AND_RETAIN_KEY]: { leaseId: before.id }, [ORPHANED_SANDBOX_RECOVERY_KEY]: { homeLeftOut: true } });
  }, 280_000);

  boxIt("keeps a sandbox that was made for one turn when it has the only copy", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"reuseLease":false}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
    const manager = t.pluginWorkerManager as unknown as { call: (...args: any[]) => Promise<any> }, call = manager.call;
    let home = "";
    manager.call = async (plugin, method, params, ...rest) => {
      // The turn is over and its save begins: what the agent made in its home.
      if (params?.args?.[2] === "paperclip-home-limit" && !home) home = await put({ "reports/may.pdf": 6_000_000, "notes/a.md": 5 });
      return call(plugin, method, params, ...rest);
    };
    try { await turn("Check March."); } finally { manager.call = call; }
    const old = newest();
    await cleanUp();
    expect(home && existsSync(join(home, "reports/may.pdf"))).toBe(true);
    expect([...t.running], "it is stopped").toEqual([]);
    await turn("Please go on.");
    expect([...t.boxes.keys()], "the second one had nothing of its own, and is gone").toEqual([old]);
    await sameConversation();
    expect(await heard("Please go on.")).toContain("- `~/reports/may.pdf` (only copy)");
    await turn("And one more.");
    expect(await heard("And one more."), "it has read that").not.toContain(HOME);
    await settleOrphans();
    expect(t.boxes.has(old)).toBe(true);
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHomeLeftOut,until}', '"2026-01-01T00:00:00.000Z"')` }).where(sql`${environmentLeases.metadata} ? 'nativeHomeLeftOut'`);
    await settleOrphans();
    expect(t.boxes.has(old)).toBe(false);
  }, 280_000);

  // The last look of a removal can fall between the moment when the save is there and the one when its lease names it.
  boxIt("is kept from the moment on when a save begins that leaves a part of it out", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/may.pdf": 6_000_000 }), held: boolean[] = [];
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, old))).at(-1)!;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction === "out" && to.includes("/failover-backups/")) held.push(await homeLeftOutHeld(t.db, await lease()));
      return false;
    };
    await turn("Check April too.");
    expect(held.length).toBeGreaterThan(0);
    expect(held).toEqual(held.map(() => true));
    // Another save fits again, and is whole.
    await rm(join(home, "reports/may.pdf"));
    await turn("Check May.");
    expect(await homeLeftOutHeld(t.db, await lease())).toBe(false);
  }, 280_000);

  // Then nothing else names those folders. The next save is whole and takes them along.
  boxIt("lets its sandbox go again after a save that failed, once it is saved whole", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/may.pdf": 6_000_000 });
    const held = async () => homeLeftOutHeld(t.db, (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, old))).at(-1)!);
    const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).length;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/");
    await t.say("Check April too.");
    expect((await t.drain()).at(-1)!.status).toBe("succeeded");
    await expect.poll(held, { timeout: 60_000 }).toBe(true);
    expect(await saves()).toBe(1);
    await rm(join(home, "reports/may.pdf"));
    t.provider.refuse = () => false;
    await turn("Check May.");
    expect(await held()).toBe(false);
  }, 280_000);

  boxIt("promises nothing for a sandbox that is gone, and tells the person later what could not be written at once", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const old = newest(); await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    await idle();
    // Its provider lost it.
    await t.boxes.get(old)!.stop(); t.boxes.delete(old); t.running.delete(old);
    await t.db.execute(sql`alter table issue_comments add constraint no_system_line check (author_type <> 'system') not valid`);
    try { await turn("Please go on."); } finally { await t.db.execute(sql`alter table issue_comments drop constraint no_system_line`); }
    expect(await heard("Please go on.")).toContain("these did not come along. The old sandbox is gone:");
    expect(await told()).toEqual([]);
    await turn("And one more.");
    expect(await told()).toEqual([expect.stringContaining("The old sandbox is gone. Ask the agent what is missing.")]);
    await turn("And the last one.");
    expect(await told()).toHaveLength(1);
  }, 280_000);

  // An upload replaces the folder it goes to. This save is never brought back into the sandbox it was made from.
  boxIt("leaves its folders where they are when another server's start in that sandbox is cut off", async () => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    await turn("Check March.");
    const home = await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    await idle();
    const other = await t.otherServer();
    let cut = false;
    t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say("Please go on.", { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => cut, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    await expect.poll(async () => {
      const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(and(eq(nativeRunFinalizations.runId, last.id), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      return t.heard("Please go on.");
    }, { timeout: 120_000, interval: 250 }).toBe(1);
    expect(existsSync(join(home, "reports/may.pdf")), "the only copy, in its place").toBe(true);
  }, 280_000);

  boxIt.each([["stops it", false], ["has no stop", true]] as const)("keeps the only copy when a wake says expired and the sandbox is there, and its provider %s", async (_how, cannotStop) => {
    Object.assign(nativeHomeLimit, { maxBytes: 5_000_000 });
    t.provider.cannotStop = cannotStop;
    await turn("Check March.");
    const old = newest(), home = await put({ "reports/may.pdf": 6_000_000 });
    await turn("Check April too.");
    t.provider.resume = () => "expired";
    t.provider.inspect = () => "active";
    await idle();
    await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(and(eq(environmentLeases.providerLeaseId, old), eq(environmentLeases.status, "retained")));
    await turn("Please go on.");
    expect(newest()).not.toBe(old);
    await cleanUp();
    expect(t.boxes.has(old) && existsSync(join(home, "reports/may.pdf"))).toBe(true);
    expect([...t.running], "only the new one costs money").toEqual([newest()]);
    // An operator who deletes the environment discards it all the same.
    await idle();
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeasesForEnvironment({ environmentId: t.environmentId, consentedBy: t.owner });
    expect([...t.boxes.keys()]).toEqual([]);
  }, 280_000);
});

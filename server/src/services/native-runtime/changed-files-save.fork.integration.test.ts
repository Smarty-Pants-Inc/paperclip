// Fork: a conversation is saved although its files' times change while tar reads them, as they do in a sandbox that was just
// woken. Real Stop route, queue, PostgreSQL, executor, Runner and tar; only the model and the sandbox provider are stand-ins.
import { spawn } from "node:child_process";
import { mkdir, readFile, readdir, utimes, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { environments, heartbeatRunEvents, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { closeWarmNativeSessionsForEnvironment, getNativeSessionSteeringState } from "./native-session-executor.js";

const PAGES = ["page-1", "page-2"], CHANGED = "runner_remote_checkpoint_snapshot_failed: source_changed";
type Call = (plugin: string, method: string, params: { providerLeaseId?: string; lease?: { providerLeaseId?: string } }) => Promise<unknown>;

describeEmbeddedPostgres("a save whose files change while they are read", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  /** One saved turn; its sandbox sleeps and is woken, and from now on `change` happens while tar packs the conversation. */
  async function wokenSandbox(change: string, body: (t: Awaited<ReturnType<typeof refusingSandboxTask>>, scene: {
    close: () => ReturnType<typeof closeWarmNativeSessionsForEnvironment>; startWriter: () => void; packs: () => Promise<string[]>;
    saved: (runId: string) => Promise<boolean>; sleep: () => Promise<unknown> }) => Promise<void>) {
    const t = await refusingSandboxTask(fixture), path = process.env.PATH!, root = dirname(t.controller);
    // The one save is the close's own, so that its first pack is the first one after the wake.
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    let writer: ReturnType<typeof spawn> | undefined;
    const close = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const saved = async (id: string) => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, id))).some(save => save.status === "current");
    try {
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      expect(await close()).toMatchObject({ closed: 1, failed: 0 });
      const box = [...t.boxes.values()][0]!, files = box.outside("/box");
      const talk = dirname((await readdir(files, { recursive: true })).find(name => name.endsWith("pi-sessions/model/session.jsonl"))!);
      const sleep = () => { box.halt(); return Promise.all(PAGES.map(page => utimes(join(files, talk, page), 1_780_000_000, 1_780_000_000))); };
      for (const page of PAGES) await writeFile(join(files, talk, page), "00000000".padEnd(256 * 1024, "."));
      await sleep();
      // The sandbox's own tar, which calls `during` at every forty kilobytes of the save's pack and notes how it ended. A page that
      // still has whole seconds gets its fraction back while it is read, the second page at the second pack. Nobody writes to it.
      const tools = join(root, "tools"), during = join(root, "during.sh"), log = join(root, "packs");
      await Promise.all([mkdir(tools), writeFile(log, "")]);
      await writeFile(during, !change.startsWith("times") ? ":\n" : `[ -s '${log}' ] && late=none || late=${change === "times" ? "none" : "page-2"}
for fd in /proc/$PPID/fd/*; do page=$(readlink "$fd"); case "$page" in */"$late") ;; */page-[12]) time=$(stat -c %y "$page")
  case "$time" in *.000000000*) touch -d "$(echo "$time" | sed 's/[.]000000000/.123456789/')" "$page";; esac;; esac; done\n`);
      await writeFile(join(tools, "tar"), `#!/bin/sh\nPATH='${path}'\ncase "$*" in *-cf*/.paperclip-checkpoint-*) ;; *) exec tar "$@";; esac\n`
        + `tar --checkpoint=4 --checkpoint-action='exec=. ${during}' "$@"; code=$?; echo "$code" >> '${log}'; exit "$code"\n`, { mode: 0o755 });
      vi.stubEnv("PATH", `${tools}:${path}`);
      const packs = async () => (await readFile(log, "utf8")).split("\n").filter(Boolean);
      const both = (text: string) => PAGES.map(page => `printf %s ${text} 1<>${page}`).join("; ");
      await body(t, { close, saved, packs, sleep, startWriter: () => {
        writer = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(box.pid), `--wdns=${join("/box", talk)}`, "--", "sh", "-c",
          `n=10000000; until ${change === "a program writes on" ? "false" : `[ -s '${log}' ]`}; do n=$((n+1)); ${both("$n")}; done; ${both("finished")}`], { stdio: "ignore" });
      } });
      process.stdout.write(`PACKS, ${change}: ${await packs()}\n`);
    } finally {
      writer?.kill("SIGKILL");
      vi.stubEnv("PATH", path);
      // A failed case must not wait for a reply that has no end.
      for (const run of await t.runs()) if (run.status === "running") await t.heartbeat.cancelRun(run.id);
      await t.close();
    }
  }

  // The stand-in model has no last word when it is stopped, so its turn ends as cancelled. A model that has one ends its turn well.
  boxIt("a turn cancelled in a sandbox that was just woken is saved before the sandbox sleeps, and the next message goes on in the same conversation", () => wokenSandbox("times, over two packs", async (t, { packs, saved, sleep }) => {
    await t.holdReply();
    await t.say("Check April too.");
    const draining = t.drain(), run = (await t.runs()).at(-1)!, app = express(), savedAtSleep: boolean[] = [];
    // The Stop route asks for this same turn.
    await expect.poll(async () => (await getNativeSessionSteeringState(run.id)).activeTurnId, { timeout: 60_000 }).toBeTruthy();
    // As a real provider's: no order reaches a sleeping sandbox before it is woken.
    const provider = t.pluginWorkerManager as unknown as { call: Call }, call = provider.call, asleep = new Set<string>();
    provider.call = async (plugin, method, params) => {
      const id = (params.providerLeaseId ?? params.lease?.providerLeaseId)!;
      if (method === "environmentResumeLease") asleep.delete(id);
      if (asleep.has(id) && /Execute|Sync/.test(method)) throw new Error("the sandbox sleeps");
      if (method !== "environmentStopLease") return call(plugin, method, params);
      savedAtSleep.push(await saved(run.id));
      return sleep().then(() => { asleep.add(id); return call(plugin, method, params); });
    };
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never; next(); });
    app.use("/api", agentRoutes(t.db), errorHandler);
    // Whoever writes next gets another sandbox, so that only the save can bring the conversation along.
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    expect((await request(app).post(`/api/heartbeat-runs/${run.id}/cancel`)).status).toBe(200);
    await draining;
    expect.soft(savedAtSleep[0], `saved before the sandbox sleeps (packs: ${await packs()})`).toBe(true);
    await t.say("Only April, please.");
    await expect.poll(async () => [(await t.drain()).at(-1)!.status, await t.heard("Only April, please.")], { timeout: 90_000 }).toEqual(["succeeded", 1]);
    expect.soft([(await t.histories()).length, new Set((await t.opens()).map(open => open.thread)).size], "two sandboxes, one conversation").toEqual([2, 1]);
    expect((await t.turns()).every((turn, index) => turn.before === index), "each turn knew every turn before it").toBe(true);
  }), 240_000);
  boxIt.each([["times", 1, 2], ["a program writes on", 0, 3], ["a program writes until the first pack is over", 1, 2], ["nothing", 1, 1]] as const)(
    "an ordinary close while this changes: %s (saves: %i, packs: %i)", (change, closed, tries) => wokenSandbox(change, async (t, { close, startWriter, packs, saved }) => {
      await t.say("Check April too.");
      const run = (await t.drain()).at(-1)!;
      expect(run.status, run.error ?? "second turn").toBe("succeeded");
      if (change.startsWith("a program")) startWriter();
      const result = await close();
      expect.soft(result, JSON.stringify(result)).toMatchObject({ closed, failed: 1 - closed });
      expect.soft(await saved(run.id)).toBe(closed === 1);
      expect.soft(await packs()).toEqual(Array.from({ length: tries }, (_, n) => n === tries - 1 && closed ? "0" : "1"));
      if (!closed) {
        expect(result.failures[0]!.reason).toContain(CHANGED);
        await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id),
          eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")))).map(event => event.payload?.failureCode), { timeout: 15_000 }).toEqual([CHANGED]);
      } else if (change.startsWith("a program")) {
        const copies = (await readdir(t.controller, { recursive: true })).filter(name => /failover-backups\/current\/runner\/.*page-[12]$/.test(name));
        expect(await Promise.all(copies.map(async name => (await readFile(join(t.controller, name), "utf8")).slice(0, 8)))).toEqual(["finished", "finished"]);
      }
    }), 240_000);
});

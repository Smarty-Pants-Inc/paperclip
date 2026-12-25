// Fork: the sandbox gives no answer while a start writes its GitHub launchers. That start falls, the next one works. Then the sandbox carries out the old
// command after all. The living run's launchers must stay as they are: with the dead start's address `gh` and `git` have no access any more.
// Real queue, PostgreSQL, executor, Runner and sandbox folder; the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync } from "node:fs";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { nativeHarnessBackups, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("the GitHub launchers of a start whose sandbox answers late", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); }, 180_000);

  boxIt("leave those of the next start alone", async () => {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [app] = await t.db.insert(toolApplications).values({ companyId: t.companyId, name: `GitHub ${t.issueId}`, type: "mcp_http" } as never).returning();
    const [link] = await t.db.insert(toolConnections).values({ companyId: t.companyId, applicationId: app!.id, name: "GitHub", uid: `github-${t.issueId}`, transport: "mcp_remote",
      status: "active", enabled: true, config: { url: "https://8.8.8.8/mcp", sourceTemplateKey: "github" } } as never).returning();
    await t.db.insert(toolConnectionInstalls).values({ companyId: t.companyId, connectionId: link!.id, targetType: "company", targetId: t.companyId } as never);
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any, ...rest: any[]) => Promise<unknown> }, call = manager.call;
    let late: (() => Promise<unknown>) | undefined;
    manager.call = (plugin, method, params, ...rest) => {
      if (!late && method === "environmentExecute" && String(params.stdin ?? "").includes("broker.json")) {
        late = () => call(plugin, method, params, ...rest);
        return new Promise(() => undefined);
      }
      return call(plugin, method, params, ...rest);
    };
    await t.say("Check April.");
    await expect.poll(async () => { await t.heartbeat.reapOrphanedRuns(); await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 }); await t.heartbeat.sweepPendingCleanupLeases();
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000)); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup as never); await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60_000));
      await t.heartbeat.resumeQueuedRuns(); await t.drain(); const last = (await t.runs()).at(-1)!; return [last.status, (await t.runs()).length > 2]; }, { timeout: 150_000, interval: 1_000 }).toEqual(["succeeded", true]).catch(async error => { throw new Error(`${error.message}\n${(await t.runs()).map(run => `${run.status} ${run.errorCode} ${run.error}`).join("\n")}`); });
    expect(late, "the first start's command has not arrived yet").toBeDefined();
    const [box] = [...t.boxes.values()] as { outside(path: string): string }[], home = box!.outside("/box");
    const brokers = () => new Map(readdirSync(home, { recursive: true }).map(String).filter(name => name.endsWith("/broker.json"))
      .map(name => [name, readFileSync(`${home}/${name}`, "utf8")] as const));
    const living = brokers();
    expect(living.size).toBeGreaterThan(0);
    await late!();
    const current = brokers();
    for (const name of new Set([...living.keys(), ...current.keys()])) {
      expect(current.get(name) === living.get(name), `Broker file changed: ${name}`).toBe(true);
    }
  }, 400_000);
});

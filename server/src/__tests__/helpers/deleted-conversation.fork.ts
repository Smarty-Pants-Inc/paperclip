import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { and, desc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, environmentLeases, heartbeatRuns, issues, nativeHarnessBackups, nativeRunnerCheckpoints, storedObjectDeletions, toolApplications, toolConnectionContentDeletions, toolConnections, toolInvocations } from "@paperclipai/db";
import { loadNativeRunnerCheckpointPart } from "../../services/native-runtime/native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment } from "../../services/native-runtime/native-session-executor.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { getRunLogStore } from "../../services/run-log-store.js";
import { createConnectionContentDeletion, requestConnectionContentDeletion } from "../../services/tool-access/connections/content-deletion.js";
import type { refusingSandboxTask } from "./refusing-sandbox-provider.fork.js";

/** What a person does: an agent read something through a connection, and its content is to be deleted. And then where the words still lie. */
export async function deletedConversation(t: Awaited<ReturnType<typeof refusingSandboxTask>>) {
  const [app] = await t.db.insert(toolApplications).values({ companyId: t.companyId, name: `Docs ${randomUUID()}`, type: "mcp_http" }).returning();
  const [connection] = await t.db.insert(toolConnections).values({ companyId: t.companyId, applicationId: app!.id, name: "Docs", uid: randomUUID(),
    transport: "mcp_remote", status: "active" }).returning();
  // A provider says "destroyed" of a computer that it no longer has (PluginEnvironmentLeaseObservation).
  const { call } = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: { providerLeaseId: string }) => Promise<unknown> };
  const provider = { ...t.pluginWorkerManager, call: async (plugin: string, method: string, params: { providerLeaseId: string }) =>
    method === "environmentInspectLease" && !t.boxes.has(params.providerLeaseId) ? { state: "destroyed", providerLeaseId: params.providerLeaseId } : call(plugin, method, params) };
  const service = createConnectionContentDeletion(t.db, { runLogStore: getRunLogStore,
    computers: environmentRuntimeService(t.db, { pluginWorkerManager: provider as unknown as typeof t.pluginWorkerManager }) });
  const work = () => service.processPending(new AbortController().signal);
  const job = async () => (await t.db.select().from(toolConnectionContentDeletions).where(eq(toolConnectionContentDeletions.connectionId, connection!.id)))[0]!;
  return {
    /** This run read the document. */
    read: (runId: string) => t.db.insert(toolInvocations).values({ companyId: t.companyId, connectionId: connection!.id, runId, toolName: "read_doc", status: "succeeded",
      argumentsSummary: { summary: "notes" }, resultSummary: { summary: "notes" } } as never),
    /** The Delete data button, and the worker's first pass. */
    async press() {
      await requestConnectionContentDeletion(t.db, { id: connection!.id, companyId: t.companyId }, { actorType: "user", actorId: t.owner });
      await work().catch(() => undefined);
      return job();
    },
    /** The worker's next pass, its wait over. */
    async pass() {
      await t.db.update(toolConnectionContentDeletions).set({ notBefore: null }).where(eq(toolConnectionContentDeletions.connectionId, connection!.id));
      await t.db.update(storedObjectDeletions).set({ notBefore: new Date(0) });
      await work().catch(() => undefined);
      return job();
    },
    /** The task goes to another agent of the company, with the same settings. A person writes there, and that agent answers. */
    async colleague() {
      const [worker] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), id = randomUUID();
      await t.db.insert(agents).values({ ...worker!, id, name: "Colleague" });
      await t.db.update(issues).set({ assigneeAgentId: id }).where(eq(issues.id, t.issueId));
      return async (words: string) => {
        await t.say(words, {}, (_worker, wake) => t.heartbeat.wakeup(id, wake));
        await t.drain();
        const [last] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, id)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
        expect(last, last!.error ?? "the colleague's turn").toMatchObject({ status: "succeeded", agentId: id });
        return last!;
      };
    },
    queued: async () => (await t.db.select().from(storedObjectDeletions)).map(({ kind, objectKey, lastError }) => ({ kind, objectKey, lastError })),
    /** As after the idle time: the session is saved a last time and closed, and then its computer is stopped. */
    async closeSession(options: { computerRuns?: boolean } = {}) {
      await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "idle expiry" } as never);
      if (options.computerRuns) return;
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.companyId, t.companyId));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    },
    /** The files in the agents' computers that hold these words. */
    onComputers: (words: string) => execFileSync("sh", ["-c", 'grep -rlaF --include=*.jsonl --include=*.txt -- "$1" "$0"/b*/files || true', dirname(t.controller), words], { encoding: "utf8" })
      .split("\n").filter(Boolean).map(path => path.split("/files/")[1]!),
    lease: async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.companyId, t.companyId)).orderBy(desc(environmentLeases.createdAt)))[0]!,
    /** What of these runs' conversations is left on the server: whole saves, folders and what the Runner wrote down. */
    async left(words: string, runIds: string[]) {
      const files = existsSync(t.controller) ? execFileSync("sh", ["-c", 'grep -rlaF -- "$1" "$0" || true', t.controller, words], { encoding: "utf8" }).split("\n").filter(Boolean) : [];
      const saves: string[] = [], journals: string[] = [], sessions = new Set<unknown>();
      for (const runId of runIds) {
        for (const save of await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId))) saves.push(`${save.status} ${save.runId}`);
        const [run] = await t.db.select({ issueId: heartbeatRuns.nativeIssueId, session: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        sessions.add(run!.session);
        for (const { part } of await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
          .where(and(eq(nativeRunnerCheckpoints.runId, runId), sql`${nativeRunnerCheckpoints.material}->>'schema' is null or ${nativeRunnerCheckpoints.material}->>'schema' not like '%retirement%'`))) {
          const text = await loadNativeRunnerCheckpointPart(t.db, { companyId: t.companyId, issueId: run!.issueId!, runId }, part);
          if (text?.includes(words)) journals.push(part);
        }
      }
      // A folder that no longer says whose it is counts, too. Another conversation's own folder doesn't.
      const own = files.map(path => path.slice(t.controller.length + 1)).filter(path => {
        const whose = ["failover-backups/current/manifest.json", "control-plane/control-plane-state.json"].map(name => {
          const file = join(t.controller, path.split("/")[0]!, name);
          if (!existsSync(file)) return undefined;
          const saved = JSON.parse(readFileSync(file, "utf8"));
          return saved.normalizedSessionId ?? saved.identity?.normalizedSessionId;
        }).find(Boolean);
        return !whose || sessions.has(whose);
      });
      return { files: own, saves, journals };
    },
    /** The person writes again: the agent answers, and still knows the turns before. */
    async expectSameConversation(before: { nativeSessionId: string | null }, words = "And again.") {
      await t.say(words);
      const last = (await t.drain()).at(-1)!;
      expect(last, last.error ?? "the next message").toMatchObject({ status: "succeeded", nativeSessionId: before.nativeSessionId });
      return last;
    },
    /** The person writes again: the agent answers, in a new conversation. */
    async expectNewConversation(before: { nativeSessionId: string | null }, words = "Go on, please.") {
      const threads = (await t.opens()).length;
      await t.say(words);
      const last = (await t.drain()).at(-1)!;
      expect(last, last.error ?? "the next message").toMatchObject({ status: "succeeded" });
      expect(last.nativeSessionId).not.toBe(before.nativeSessionId);
      expect((await t.opens()).slice(threads).map(open => open.event)).toEqual(["start"]);
      expect(await t.heard(words), "the message reaches the model once").toBe(1);
      return last;
    },
  };
}

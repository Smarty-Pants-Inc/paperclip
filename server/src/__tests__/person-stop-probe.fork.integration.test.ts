import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "./helpers/sandbox-conversation.fork.js";

/** Plays a person's Stop over the board's own route, then the next message, and writes down each minute what stands. */
describeEmbeddedPostgres("PROBE6 a person's Stop, then the next message", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>> | undefined, frozen: number[] = [];
  afterEach(async () => {
    vi.unstubAllEnvs();
    for (const pid of frozen) try { process.kill(pid, "SIGCONT"); } catch { /* gone */ }
    frozen = [];
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : it.skip;
  const freeze = (named: RegExp) => {
    const own = readlinkSync("/proc/self/ns/net");
    const found = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) !== own && named.test(readFileSync(`/proc/${id}/cmdline`, "utf8")); } catch { return false; }
    }).map(Number);
    for (const pid of found) process.kill(pid, "SIGSTOP");
    frozen.push(...found);
    return found.length;
  };
  boxIt.each(["a quick save", "a save of 20 seconds", "a box that hangs"])("PROBE6 %s", async how => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t = await sandboxConversation(fixture, { modelArgs: ["--hold-first-durable-turn", "--held-output", "--held-output-count", "20"] });
    const { db, companyId, issueId } = t;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const controller = await t.startController();
    console.log("PROBE6 passes", (await controller.work()).length);
    const server = await controller.serve();
    const post = async (path: string, body: unknown) => {
      const response = await fetch(`${server}/api${path}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      return { status: response.status, body: await response.json() as Record<string, unknown> };
    };
    void controller.wake().catch(error => console.log("PROBE6 first turn:", String(error).slice(0, 200)));
    const early = setTimeout(() => void runs().then(list => console.log("PROBE6 no reply after a minute", JSON.stringify(list.map(r => `${r.status}:${r.errorCode ?? "-"}:${String(r.error ?? "").slice(0, 120)}`)))), 60_000);
    await waitForCondition("the reply to stream", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "item.delta")))).length === 20, 180_000);
    clearTimeout(early);
    if (how === "a save of 20 seconds") t.slowSaves(20_000);
    const [{ id: runId }] = await runs() as [typeof heartbeatRuns.$inferSelect];
    const froze = how === "a box that hangs" ? freeze(/paperclip-runnerd|pi-app-server-proxy|codex-app-server|app-server/) : 0;
    if (how === "a box that hangs") {
      console.log("PROBE6 processes", readdirSync("/proc").filter(id => /^\d+$/.test(id)).flatMap(id => { try { return readlinkSync(`/proc/${id}/ns/net`) === readlinkSync("/proc/self/ns/net") ? [] : [readFileSync(`/proc/${id}/cmdline`, "utf8").replaceAll("\0", " ").slice(0, 90)]; } catch { return []; } }).join(" | "));
      expect(froze).toBeGreaterThan(0);
    }
    const pressed = Date.now(), stop = await post(`/heartbeat-runs/${runId}/cancel`, {});
    console.log("PROBE6 stop", JSON.stringify({ how, froze, status: stop.status, run: stop.body?.status, seconds: Math.round((Date.now() - pressed) / 1000) }));
    const said = Date.now(), next = await post(`/issues/${issueId}/comments`, { body: "Check April too." });
    expect(next.status).toBe(201);
    const state = async () => {
      const list = await runs(), leases = await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId));
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      return { how, after: Math.round((Date.now() - said) / 1000), task: issue!.status,
        runs: list.map(r => `${r.id.slice(0, 4)}:${r.status}:${r.errorCode ?? "-"}:${String(r.error ?? "").slice(0, 90)}${r.scheduledRetryAt ? `:due in ${Math.round((r.scheduledRetryAt.getTime() - Date.now()) / 1000)} s` : ""}`),
        stopped: (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId))).map(f => `${f.phase}:owner ${f.leaseOwner ? "yes" : "none"}:lease ${f.leaseExpiresAt ? Math.round((f.leaseExpiresAt.getTime() - Date.now()) / 1000) : "-"} s`),
        folder: (JSON.stringify(await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(eq(executionWorkspaces.companyId, companyId))).match(/"(writerRunId|dirty|state|status|phase|generation|epoch)":("[^"]{0,24}|[a-z0-9]+)/g) ?? []).join(" "),
        lease: list.filter(r => r.id === runId).map(r => r.controllerLeaseExpiresAt ? `${Math.round((r.controllerLeaseExpiresAt.getTime() - Date.now()) / 1000)} s` : "none").join(),
        boxes: leases.map(l => `${l.heartbeatRunId?.slice(0, 4)}:${l.status}:${l.cleanupStatus ?? "-"}:${l.failureReason ?? "-"}`) };
    };
    let minute = 0;
    for (;;) {
      const failed: string[] = [];
      if ((Date.now() - said) % 60_000 < 5_000) await controller.sweep().catch(error => failed.push(String(error).slice(0, 160)));
      const list = await runs(), ended = list.at(-1)!;
      const answered = list.length > 1 && ended.id !== runId && ended.status === "succeeded";
      const now = Math.floor((Date.now() - said) / 60_000);
      if (answered || now > minute) { minute = now; console.log(`PROBE6 ${answered ? "ANSWERED" : "waiting"}`, JSON.stringify({ ...await state(), failed })); }
      if (answered) {
        const [stopped, next] = [list.find(r => r.id === runId)!, ended];
        const why = (JSON.stringify([next.contextSnapshot, next.sessionIdBefore ?? null]).match(/"(forceFreshSession|freshSessionReason|sessionReset[A-Za-z]*|nativeSession[A-Za-z]*|resume[A-Za-z]*|continuation[A-Za-z]*|wakeReason|previousRunId)":("[^"]{0,60}"|[a-z0-9]+)/g) ?? []).join(" ");
        const events = (await db.select({ type: heartbeatRunEvents.eventType, message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, next.id)))
          .filter(event => /session|resume|fresh|conversation|restore/i.test(event.type + String(event.message ?? ""))).map(event => `${event.type}:${String(event.message ?? "").slice(0, 70)}:${JSON.stringify(event.payload ?? {}).match(/"(reason|cause|outcome|mode|source|reuse|decision)":"[^"]{0,60}"/g)?.join(",") ?? ""}`).slice(0, 14);
        console.log("PROBE6 conversation", stopped.nativeSessionId === next.nativeSessionId ? "SAME" : "NEW", JSON.stringify({ how, after: Math.round((Date.now() - said) / 1000), stopped: `${stopped.status}:${stopped.errorCode ?? "-"}`,
          finished: Math.round((stopped.finishedAt!.getTime() - pressed) / 1000), started: next.startedAt ? Math.round((next.startedAt.getTime() - said) / 1000) : null,
          person: stopped.resultJson?.personStop ? Object.keys(stopped.resultJson.personStop as object) : null, sessions: [stopped.nativeSessionId?.slice(0, 8), next.nativeSessionId?.slice(0, 8)], why }));
        console.log("PROBE6 events", JSON.stringify(events));
        console.log("PROBE6 model", JSON.stringify({ opens: (await t.opens()).map(o => `${o.event}:${o.thread.slice(0, 8)}`), turns: (await t.turns()).map(o => `${o.thread.slice(0, 8)}:knew ${o.before}`) }));
        return;
      }
      if (Date.now() - said > 20 * 60_000) break;
      await new Promise(done => setTimeout(done, 2_000));
    }
    throw new Error(`PROBE6 not answered in twenty minutes: ${how}`);
  }, 1_800_000);
});

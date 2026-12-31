import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, companies, completionContracts, createDb, environmentLeases, environments, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { continueHistoryAfterSave } from "./history-step-back.fork.js";
import { missingTurnsHandoff } from "./missing-turns-handoff.fork.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

const sum = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const line = (entry: object) => Buffer.from(JSON.stringify(entry) + "\n");

describe("a verified save after a cut", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, root: string;
  const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("history-from-store-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Here", issuePrefix: "HER" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: "Box", driver: "sandbox", config: { piHistoryConfig: {} } });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "history-"));
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
    vi.stubEnv("PAPERCLIP_PI_HISTORY_FROM_STORE", "1");
    vi.stubEnv("PAPERCLIP_PI_HISTORY_WRITER_URL", "https://writer.invalid");
    vi.stubEnv("PAPERCLIP_PI_HISTORY_READER_TOKEN", "server-only");
  });
  afterEach(async () => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); await rm(root, { recursive: true, force: true }); });

  async function scene() {
    const issueId = randomUUID(), runId = randomUUID(), savedRunId = randomUUID(), lostRunId = randomUUID(), sessionId = randomUUID();
    const providerSessionId = randomUUID(), sourceInstanceId = randomUUID(), completionContractId = randomUUID();
    const identity = { companyId, agentId, issueId, sessionId, runId };
    const pin = { schema: "paperclip.last-saved-turn.v1", sandbox: "restarted", savedRunId, lostRunId, missingRunIds: [lostRunId], answers: 0 };
    const binding = { ...identity, sourceInstanceId, completionContractId, completionContractSha256: "fixture", controlPlaneSourceInstanceId: "control" };
    await db.insert(issues).values({ id: issueId, companyId, title: "Resume", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: completionContractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { objective: "Resume" }, canonicalSha256: binding.completionContractSha256,
      createdByActorType: "system", createdByActorId: "test" });
    const common = { companyId, issueId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId, scopeKind: "issue" as const,
      runtimeMode: "native", driverKind: "pi_rpc", responsibleUserId: "reader", runnerInstanceId: sourceInstanceId,
      completionContractId, completionContractSha256: binding.completionContractSha256 };
    for (const [i, id] of [savedRunId, lostRunId, runId].entries()) {
      const at = new Date(Date.UTC(2026, 0, 1, i));
      await db.insert(heartbeatRuns).values({ ...common, id, status: i === 0 ? "succeeded" : i === 1 ? "failed" : "running",
        startedAt: at, createdAt: at, finishedAt: i < 2 ? new Date(+at + 500) : null, contextSnapshot: { issueId },
        runnerProfileJson: { sessionCheckpoint: { sessionId: providerSessionId, providerSessionId, identity: { ...identity, runId: id } },
          ...(i === 2 ? { lastSavedTurn: pin } : {}) } });
    }
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: lostRunId, seq: 1, eventType: "turn.started" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(agentTaskSessions).values({ companyId, agentId, taskKey: issueId, adapterType: "paperclip_runner",
      lastRunId: savedRunId, sessionParamsJson: { sessionId } });
    const owner = { leaseOwner: randomUUID(), controllerBootId: randomUUID(), controllerGeneration: 1, attempt: 1 }, leaseId = randomUUID();
    await db.insert(nativeRunFinalizations).values({ ...owner, companyId, issueId, runId, phase: "observed", leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, issueId, heartbeatRunId: runId, provider: "boat", providerLeaseId: "box" });
    const profile = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.runnerProfileJson!;
    const header = line({ type: "session", id: providerSessionId, version: 3 });
    const answer = line({ type: "message", id: "a", parentId: null, message: { role: "assistant", content: [{ type: "text", text: "saved" }] } });
    const saved = Buffer.concat([header, answer]);
    const result = line({ type: "message", id: "b", parentId: "a", message: { role: "toolResult", content: [{ type: "text", text: "sent ✓" }] } });
    const call = line({ type: "message", id: "c", parentId: "b", message: { role: "assistant", content: [{ type: "toolCall", name: "post", id: "open" }] } });
    const whole = Buffer.concat([saved, result, call]);
    const stamp = { sessionId: providerSessionId, runId: savedRunId, part: 2, receiptVersionId: "save" };
    const tip = { ...stamp, runId: lostRunId, receiptVersionId: "cut" };
    let prefix: Buffer = Buffer.alloc(0);
    const pieces = [header, answer, result, call].map((chunk, i) => {
      const start = prefix.length, prefixSha256 = sum(prefix);
      prefix = Buffer.concat([prefix, chunk]);
      return { start, end: prefix.length, prefixSha256, throughSha256: sum(prefix), sha256: sum(chunk), dataBase64: chunk.toString("base64"),
        runId: i < 2 ? savedRunId : lostRunId, part: i % 2 + 1, receiptVersionId: ["first", "save", "work", "cut"][i]! };
    });
    const snapshot = { ...tip, companyId, issueId, agentId, normalizedSessionId: sessionId, successorRunId: runId,
      chapter: true, end: whole.length, throughSha256: sum(whole), pieces };
    const writer = vi.fn(async (_url: URL, _init: RequestInit) => new Response(JSON.stringify(snapshot)));
    vi.stubGlobal("fetch", writer);
    const backupRoot = join(root, "backup"), stateDirectory = join(root, "new", "runner"), member = join("pi-sessions", sum(sessionId));
    const live = join(stateDirectory, member), archive = join(backupRoot, "runner", member);
    for (const path of [archive, live]) {
      await mkdir(path, { recursive: true });
      await writeFile(join(path, "session.jsonl"), saved);
      await writeFile(join(path, "pi-history-settle.json"), JSON.stringify(stamp));
    }
    const actions: { action: string; profile: Record<string, unknown>; command: string }[] = [];
    const fault = { publish: "", prepare: "" };
    const runner: Pick<CommandManagedRuntimeRunner, "execute"> = { async execute(command) {
      const action = command.args![2]!;
      actions.push({ action, profile: await profile(), command: JSON.stringify(command) });
      if (action === "publish" && fault.publish === "before") throw new Error("not started");
      const child = spawnSync(process.execPath, command.args!, { input: fault.prepare === "truncate" && command.stdin ? "AA==" : command.stdin, encoding: "utf8", env: {} });
      if (action === "prepare" && fault.prepare === "lose") {
        await db.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, runId));
      }
      if (action === "publish" && fault.publish === "after") throw new Error("ack lost");
      return { exitCode: child.status, stdout: child.stdout, stderr: child.stderr, timedOut: false, signal: null, pid: null, startedAt: null };
    } };
    const input = { companyId, runId, normalizedSessionId: sessionId, backupRoot,
      restored: { agentId, issueId, savedRunId, providerSessionId, stateDirectory, runner, owner, leaseId } };
    const restore = () => continueHistoryAfterSave(db, input);
    const checkSave = async () => {
      expect(await readFile(join(live, "session.jsonl"))).toEqual(saved);
      expect((await readdir(live)).sort()).toEqual(["pi-history-settle.json", "session.jsonl"]);
      expect(await profile()).toMatchObject({ historyContinueAfter: stamp, historyRecovery: "save", lastSavedTurn: pin });
    };
    return { restore, profile, checkSave, identity, binding, pin, lostRunId, common, tip, stamp, snapshot, writer, actions, fault, live, archive, whole, saved };
  }

  it.each(["", "after"])("keeps an open call, its exact receipt and the warning across a checkpoint (lost ack: %s)", async fault => {
    const s = await scene();
    s.fault.publish = fault;
    await s.restore();
    expect(await readFile(join(s.live, "session.jsonl"))).toEqual(s.whole);
    expect(await readFile(join(s.archive, "session.jsonl"))).toEqual(s.saved);
    expect(JSON.parse(await readFile(join(s.live, "pi-history-settle.json"), "utf8"))).toEqual(s.stamp);
    expect(s.writer).toHaveBeenCalledWith(new URL(`https://writer.invalid/v1/continuation/${s.identity.runId}/${s.tip.sessionId}`),
      expect.objectContaining({ redirect: "error", headers: { Authorization: "Bearer server-only" } }));
    expect(s.actions.map(row => row.command).join()).not.toContain("server-only");
    expect(s.actions.find(row => row.action === "publish")?.profile).toMatchObject({ historyContinueAfter: s.tip, historyRecovery: "store" });
    const port = new PaperclipControlPlanePort(db, s.binding);
    await port.openRun({ identity: s.identity, backendKind: "mock", sourceInstanceId: s.binding.sourceInstanceId });
    await port.checkpointSession((await port.loadSessionCheckpoint())!);
    expect(await s.profile()).toMatchObject({ historyContinueAfter: s.tip, lastSavedTurn: s.pin, historyRecovery: "store" });
    const notice = await missingTurnsHandoff(db, s.identity);
    expect(notice).toMatch(/remember that turn.*files may be older.*without a result may have run.*Check.*sent, pushed or posted/s);
    expect(notice).not.toContain("don't remember");
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, s.identity.issueId))).toHaveLength(0);
  });

  it.each(["away", "chapters off", "no beginning", "gap", "part sum", "prefix sum", "running sum", "end", "tip sum", "receipt", "wrong save", "session", "other run", "fork", "short upload", "publish"])(
    "retains the plain save on %s", async reason => {
      const s = await scene(), tip = s.snapshot, middle = tip.pieces[2]!;
      switch (reason) {
        case "away": s.writer.mockRejectedValueOnce(new Error("unavailable")); break;
        case "chapters off": tip.chapter = false; break;
        case "no beginning": tip.pieces.shift(); break;
        case "gap": middle.start++; break;
        case "part sum": middle.sha256 = sum("wrong"); break;
        case "prefix sum": middle.prefixSha256 = sum("wrong"); break;
        case "running sum": middle.throughSha256 = sum("wrong"); break;
        case "end": tip.end++; break;
        case "tip sum": tip.throughSha256 = sum("wrong"); break;
        case "receipt": tip.receiptVersionId = "late"; break;
        case "wrong save": tip.pieces[1]!.receiptVersionId = "different"; break;
        case "session": tip.sessionId = randomUUID(); break;
        case "other run": middle.runId = randomUUID(); break;
        case "fork": {
          const other = s.saved.toString().replace("saved", "other");
          for (const path of [s.live, s.archive]) await writeFile(join(path, "session.jsonl"), other);
          await s.restore();
          expect(await readFile(join(s.live, "session.jsonl"), "utf8")).toBe(other);
          expect(await s.profile()).toMatchObject({ historyRecovery: "save", historyContinueAfter: s.stamp });
          return;
        }
        case "short upload": s.fault.prepare = "truncate"; break;
        case "publish": s.fault.publish = "before"; break;
      }
      await s.restore();
      expect(s.writer).toHaveBeenCalledOnce();
      await s.checkSave();
      if (reason === "away") expect(await missingTurnsHandoff(db, s.identity)).toContain("don't remember");
    });

  it.each(["person", "unknown", "author", "agent", "another task", "newer", "stop", "reset", "changed checkpoint", "lost owner", "changed generation", "name refused"])(
    "checks the sole successor before reading and again before publication: %s", async reason => {
      const s = await scene(), { issueId, runId } = s.identity;
      if (reason === "person" || reason === "unknown") {
        await db.update(heartbeatRuns).set({ responsibleUserId: reason === "person" ? "other" : null }).where(eq(heartbeatRuns.id, s.lostRunId));
      } else if (reason === "agent") {
        const other = randomUUID();
        await db.insert(agents).values({ companyId, id: other, name: other });
        await db.update(issues).set({ assigneeAgentId: other }).where(eq(issues.id, issueId));
      } else if (reason === "another task") {
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: randomUUID() } }).where(eq(heartbeatRuns.id, s.lostRunId));
      } else if (reason === "author") {
        const id = randomUUID();
        await db.insert(issueComments).values({ companyId, issueId, id, authorType: "user", authorUserId: "other", body: "Foreign" });
        await db.update(heartbeatRuns).set({ contextSnapshot: { wakeCommentIds: [id] } }).where(eq(heartbeatRuns.id, runId));
      } else {
        s.writer.mockImplementationOnce(async () => {
          if (reason === "newer") await db.insert(heartbeatRuns).values({ ...s.common, status: "succeeded", startedAt: new Date("2026-01-01T01:30Z") });
          if (reason === "stop") await db.update(heartbeatRuns).set({ resultJson: { personStopHeld: {} } }).where(eq(heartbeatRuns.id, runId));
          if (reason === "reset") await db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
          if (reason === "changed checkpoint") await db.update(heartbeatRuns).set({ runnerProfileJson:
            sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionCheckpoint,cursor}', '42')` }).where(eq(heartbeatRuns.id, s.lostRunId));
          if (reason === "lost owner") await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
          if (reason === "changed generation") s.fault.prepare = "lose";
          if (reason === "name refused") {
            await db.execute(sql`create function refuse_tip() returns trigger language plpgsql as $$ begin raise exception 'refused'; end $$`);
            await db.execute(sql`create trigger refuse_tip before update on heartbeat_runs for each row when (new.runner_profile_json->>'historyRecovery' = 'store') execute function refuse_tip()`);
          }
          return new Response(JSON.stringify(s.snapshot));
        });
      }
      try {
        await s.restore();
        expect(s.writer).toHaveBeenCalledTimes(["person", "unknown", "author", "agent", "another task"].includes(reason) ? 0 : 1);
        if (reason === "changed generation" || reason === "name refused") expect(s.actions.map(row => row.action)).toEqual(["prepare", "discard"]);
        else expect(s.actions).toHaveLength(0);
        expect(s.actions.some(row => row.action === "publish")).toBe(false);
        await s.checkSave();
      } finally {
        if (reason === "name refused") await db.execute(sql`drop function if exists refuse_tip() cascade`);
      }
    });

  it.each(["PAPERCLIP_PI_HISTORY_STEPS_BACK", "PAPERCLIP_PI_HISTORY_FROM_STORE"])("does not fetch or change the old decision without %s", async key => {
    const s = await scene();
    vi.stubEnv(key, undefined);
    await s.restore();
    expect(s.writer).not.toHaveBeenCalled();
    expect(s.actions).toHaveLength(0);
    const profile = await s.profile();
    expect(profile.historyRecovery).toBeUndefined();
    if (key.endsWith("STEPS_BACK")) expect(profile.historyContinueAfter).toBeUndefined();
    else expect(profile.historyContinueAfter).toMatchObject(s.stamp);
  });
});

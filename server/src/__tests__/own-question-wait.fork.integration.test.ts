// Fork-only. The agent's own open question beside a native run that was cut off before it finished.
//
// After pnpm install, build the SDK before Vitest imports this file and its helpers (beforeAll is too late).
// On Linux with OpenSSL, build the Runner too for the full suite:
//   pnpm --filter @paperclipai/plugin-sdk ensure-build-deps
//   (cd packages/paperclip-runner/runner && cargo build --locked --bin paperclip-runnerd --bin fake-codex-app-server)
//   pnpm exec vitest run server/src/__tests__/own-question-wait.fork.integration.test.ts --maxWorkers=2
//
// Real server processes on a real database, reached only through their HTTP routes, and their own workers: restart
// recovery, the release that blocks the task, workspace recovery, the recovery passes and the fresh-continuation
// fallback. Each case has its own company, and nothing is deleted between cases. Two shapes:
//
// R1. The cut run asked the question itself, on a server that stays up. The run is real: a sandbox provider plugin
//   whose boxes are directories (fixtures/kept-box-provider.fork.mjs), the built Runner in the box, and the scripted
//   provider (fixtures/kept-box-codex.fork.mjs). The run asks through its own tool and waits; its Runner then hangs, so
//   the server's close has to end it and records that; and this run's coordinator row is busy (a reader's row lock)
//   until the controller's lease has run out. Everything after that is the server's: it claims the run to re-attach,
//   the re-attachment fails, the run fails, the task is blocked from In progress, and the system saves the run's files.
// R2. An earlier run of the same agent asked and ended, and the task was In review when a later assignment run was cut
//   off by a hard restart: server A is killed with SIGKILL and server B starts on the same database. Restart recovery
//   fails that run through its no-claim branch.
//
// Seeded for R2, because no route makes it: the paperclip_runner agent, the cut run with its coordinator (naming server
// A as its controller), its provider events and remote-workspace reference, the earlier run, and the task's status and
// execution lock as those runs hold them. Seeded for R1: nothing. Never seeded: a hold, a block or a check mark. Every
// card is raised by the run's own tool or through the interactions route.
//
// One limit of R2's seed: the earlier run has no result or status decision of its own. A real one has both, and the server
// then records that decision again a second or two after the block. With that record the sweep does not continue a
// skipped or dismissed R2, and only the hourly check does. So "N2, R2 skipped" records this seed, not a real task.
//
// The moment every case reads is the question verdict: a check mark of kind person_owned, reason question_pending, on
// a settled hold. R1, R2, S3 and N3 assert what the person sees while only the agent's own question is open: the
// question, no blocker item and no Retry. Without the change they fail. The other cases record what the server did before
// the change: on the first reads after the person's act, and to the case's end where the server reaches one within
// minutes. The change must leave all of that as it was. The L cases also read that no check mark carries the flag
// `ownQuestionOnly`. The T cases start covered, let one fact change, and read the view on the next request, with no check
// in between: it is again the view from before the change, and the cover is back once the fact is taken back. The W cases
// read what the server tells the agent of a task that waits for this one: at each moment the same text as before. What waits
// for the fallback's hourly check (S2, S3's second answer, a cancelled or withdrawn question, a check that never comes)
// is followed on the real server by a drive. The last case here makes two hourly checks due for each of two runs.
// The reads are written to the probe file ($OWN_QUESTION_PROBE, or a file under the temp directory).
//
// R1's shape leaves two holds: the file save's, and the release's own, which has the receipt of the block. R2's leaves
// one. A reader's row lock decides whether the system takes the file save over before the release runs. A case is made
// again (in another company) when one of the two holds was settled as restored meanwhile, or when it has a run more than
// its shape has; the probe file names each such try.
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, cpSync, existsSync, readFileSync, readdirSync, readlinkSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { mkdtemp } from "node:fs/promises";
import net from "node:net";
import { hostname, tmpdir } from "node:os";
import path from "node:path";
import tls from "node:tls";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

type Server = Awaited<ReturnType<typeof startMaintenanceServer>>;
type Json = Record<string, any>;

const support = process.platform === "linux" ? await maintenanceDatabaseSupport()
  : { supported: false, reason: "the cut run's controller is named by its Linux process space" };
const describeDatabase = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping own-question wait tests: ${support.reason ?? "unsupported environment"}`);

// R1 needs the built Runner, the scripted provider and openssl (a Runner in a box only dials wss).
const runnerBuild = path.join(import.meta.dirname, "../../../packages/paperclip-runner/runner/target/debug");
const scriptedProvider = path.join(runnerBuild, "fake-codex-app-server");
const boxSupport = existsSync(path.join(runnerBuild, "paperclip-runnerd")) && existsSync(scriptedProvider)
  && await promisify(execFile)("openssl", ["version"]).then(() => true, () => false);
if (!boxSupport) console.warn("Skipping the cases made in a kept box: build the Runner's debug binaries (cargo build) and install openssl");
const itInBox = it.skipIf(!boxSupport);
const boxFixtures = path.join(import.meta.dirname, "fixtures");
const provider = await import(path.join(boxFixtures, "kept-box-provider.fork.mjs"));
const scripted = await import(path.join(boxFixtures, "kept-box-codex.fork.mjs"));

const PROBE = process.env.OWN_QUESTION_PROBE ?? path.join(tmpdir(), `own-question-wait-probe-${process.pid}.jsonl`);
const probe = (event: string, data: unknown) =>
  appendFileSync(PROBE, `${JSON.stringify({ at: new Date().toISOString(), event, ...data as object })}\n`);

/** The process space a server on this host records for its own PIDs: host, kernel boot and PID namespace. */
function processSpace(): string {
  const parts = [hostname(), readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim(), readlinkSync("/proc/self/ns/pid")];
  return createHash("sha256").update(parts.join("\0")).digest("hex").slice(0, 32);
}

/** When a PID started, from the kernel's own record (clock ticks after boot). */
function processStartedAt(pid: number): Date {
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  const ticks = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19]);
  const bootSeconds = Number(/^btime (\d+)$/m.exec(readFileSync("/proc/stat", "utf8"))![1]);
  return new Date(bootSeconds * 1000 + ticks * 10);
}

/** Polls one read until it holds, with one deadline. */
async function until<T>(label: string, deadlineMs: number, read: () => Promise<T>, done: (value: T) => boolean): Promise<T> {
  const deadline = Date.now() + deadlineMs;
  let last = await read();
  while (!done(last)) {
    if (Date.now() >= deadline) throw new Error(`${label}: not reached in ${deadlineMs} ms; last read ${JSON.stringify(last).slice(0, 4_000)}`);
    await delay(500);
    last = await read();
  }
  return last;
}

const QUESTION = { kind: "ask_user_questions", title: "The finish line", summary: "Which finish line? Pick a or b.",
  payload: { version: 1, title: "The finish line", questions: [{ id: "finish", prompt: "Which finish line?", selectionMode: "single",
    required: true, options: [{ id: "a", label: "A second song" }, { id: "b", label: "The lesson layout" }] }] } };
const CONFIRMATION = { kind: "request_confirmation", title: "Confirm the finish line",
  payload: { version: 1, prompt: "Is the finish line a second song?" } };

/**
 * One case. `cut` is how the assignment run ends at the restart:
 * - `restart`: shape R2's run. It made provider calls on a remote sandbox and left no checkpoint, so restart recovery
 *   cannot prove how its session ended and fails it through its no-claim branch; the release then blocks the task
 *   from In review.
 * - `none`: no run is live at the restart (the question's own run ended first).
 */
type CaseSpec = {
  name: string;
  status: "in_review" | "in_progress";
  cut: "restart" | "none";
  /** The cards on the task when the server restarts, in the order they are raised. */
  cards: Array<"earlier_run_question" | "earlier_run_confirmation" | "earlier_run_question_on_accept"
    | "board_question_naming_cut_run" | "board_question" | "earlier_run_question_to_agent">;
  /** A prerequisite that is done when the server restarts. */
  prerequisite?: boolean;
};
/** The server's held pass checks at most 10 tasks in 60 seconds, for all cases together. */
const VERDICT_MS = 420_000;
/** What changes after the mark, in both shapes (R2's by this name, R1's with "box" after it). */
const AFTER_MARK = ["T1", "T2", "T3", "T3tree", "T4", "T5reopened", "T5linked", "T6", "T7", "T8"] as const;
const CASES: Record<string, CaseSpec> = {
  R2: { name: "R2", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  S2: { name: "S2", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N1: { name: "N1", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2skip: { name: "N2skip", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2cancel: { name: "N2cancel", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2withdraw: { name: "N2withdraw", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  L1: { name: "L1", status: "in_review", cut: "restart", cards: ["earlier_run_confirmation"] },
  L2: { name: "L2", status: "in_review", cut: "restart", cards: ["earlier_run_question_on_accept"] },
  L3: { name: "L3", status: "in_review", cut: "restart", cards: ["board_question_naming_cut_run"] },
  L4: { name: "L4", status: "in_review", cut: "restart", cards: ["earlier_run_question_to_agent"] },
  L5: { name: "L5", status: "in_review", cut: "restart", cards: ["earlier_run_question", "earlier_run_confirmation"] },
  L10a: { name: "L10a", status: "in_review", cut: "restart", cards: [] },
  L10b: { name: "L10b", status: "in_review", cut: "none", cards: ["earlier_run_question"] },
  W1: { name: "W1", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  W2: { name: "W2", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  T1late: { name: "T1late", status: "in_review", cut: "restart", cards: ["earlier_run_question", "board_question"] },
  ...Object.fromEntries(AFTER_MARK.map(name => [name, { name, status: "in_review", cut: "restart", cards: ["earlier_run_question"],
    ...(name === "T5reopened" ? { prerequisite: true } : {}) } satisfies CaseSpec])),
};
type Seeded = { companyId: string; agentId: string; issueId: string; cutRunId: string | null;
  earlierRunId: string; cardIds: string[]; otherAgentId?: string; prerequisiteId?: string };

/** One case of shape R1. `cut` is how its run ends; `cards` changes what is open on the task when the server checks. */
type BoxSpec = {
  script: "ask-hold" | "confirm-hold" | "ask-end-then-ask-hold" | "hold";
  /** `reattach`: R1 itself. `replay_conflict`: the box's saved Runner state goes back to an older one, as a restored
   * snapshot does. `box_silent`: the box stops answering while the run starts. */
  cut: "reattach" | "replay_conflict" | "box_silent";
  /** Raised while the run is live. `instead` also takes the run's own question away again. */
  card?: { instead: boolean; by: "agent" | "board"; body: (made: { cutRunId: string; otherAgentId: string }) => Json };
  /** A linked prerequisite: open, or done when the run is cut. */
  dependency?: "open" | "done";
  otherAgent?: boolean;
  /** The system has taken the file save over before the release of the run writes its own hold. */
  saveFirst?: true;
  /** Runs once, when one of the two holds has the question verdict and the other has none yet. */
  betweenChecks?: (made: Seeded, api: Server["api"]) => Promise<unknown>;
};
const boardQuestion = { ...QUESTION, title: "The sleeve", continuationPolicy: "none" };
const own = { ...QUESTION, continuationPolicy: "wake_assignee" };
const BOX_CASES: Record<string, BoxSpec> = {
  R1: { script: "ask-hold", cut: "reattach" },
  S1: { script: "ask-hold", cut: "reattach" },
  S3: { script: "ask-end-then-ask-hold", cut: "reattach" },
  R1dismissed: { script: "ask-hold", cut: "reattach" },
  R1skipped: { script: "ask-hold", cut: "reattach" },
  R1cancelled: { script: "ask-hold", cut: "reattach" },
  R1withdrawn: { script: "ask-hold", cut: "reattach" },
  N3: { script: "ask-end-then-ask-hold", cut: "reattach" },
  L1box: { script: "confirm-hold", cut: "reattach" },
  L2box: { script: "ask-hold", cut: "reattach", card: { instead: true, by: "agent", body: () => ({ ...QUESTION, continuationPolicy: "wake_assignee_on_accept" }) } },
  L3box: { script: "ask-hold", cut: "reattach", card: { instead: true, by: "board", body: made => ({ ...own, sourceRunId: made.cutRunId }) } },
  L4box: { script: "ask-hold", cut: "reattach", card: { instead: true, by: "agent", body: made => ({ ...own, addresseeAgentId: made.otherAgentId }) } },
  L5box: { script: "ask-hold", cut: "reattach", card: { instead: false, by: "agent", body: () => ({ ...CONFIRMATION, continuationPolicy: "wake_assignee" }) } },
  L7: { script: "ask-hold", cut: "reattach", dependency: "open" },
  L8: { script: "hold", cut: "box_silent", card: { instead: false, by: "agent", body: () => own } },
  L9: { script: "hold", cut: "replay_conflict", card: { instead: false, by: "agent", body: () => own } },
  R1two: { script: "ask-hold", cut: "reattach", saveFirst: true },
  // The newest check decides, whichever hold it is on: a board user's question is open at one of the two checks only.
  newerNo: { script: "ask-hold", cut: "reattach", saveFirst: true, betweenChecks: async (made, api) => {
    made.cardIds.push((await api<Json>("POST", `/issues/${made.issueId}/interactions`, boardQuestion)).id as string); } },
  newerYes: { script: "ask-hold", cut: "reattach", saveFirst: true, card: { instead: false, by: "board", body: () => boardQuestion },
    betweenChecks: async (made, api) => {
      const cards = await api<Json[]>("GET", `/issues/${made.issueId}/interactions`);
      await api("POST", `/issues/${made.issueId}/interactions/${cards.find(card => card.createdByUserId)!.id}/cancel`, {}); } },
  ...Object.fromEntries(AFTER_MARK.map(name => [`${name}box`, { script: "ask-hold", cut: "reattach",
    ...(name === "T5reopened" ? { dependency: "done" } : {}), ...(name === "T8" ? { otherAgent: true } : {}) } satisfies BoxSpec])),
};

/** A wss front for one server on this host, with its own throwaway CA. The server's port is known only once it runs. */
async function startWssFront(directory: string) {
  const file = (name: string) => path.join(directory, name);
  const openssl = (...args: string[]) => promisify(execFile)("openssl", args);
  writeFileSync(file("leaf.ext"), "subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n");
  await openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", file("ca.key"), "-out", file("ca.crt"), "-days", "1", "-subj", "/CN=kept box test CA",
    "-addext", "basicConstraints=critical,CA:TRUE");
  await openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", file("leaf.key"), "-out", file("leaf.csr"), "-subj", "/CN=127.0.0.1");
  await openssl("x509", "-req", "-in", file("leaf.csr"), "-CA", file("ca.crt"), "-CAkey", file("ca.key"), "-CAcreateserial", "-days", "1",
    "-extfile", file("leaf.ext"), "-out", file("leaf.crt"));
  let target = 0;
  const sockets = new Set<net.Socket>();
  const front = tls.createServer({ key: readFileSync(file("leaf.key")), cert: readFileSync(file("leaf.crt")) }, socket => {
    const out = net.connect(target, "127.0.0.1");
    for (const [one, other] of [[socket, out], [out, socket]] as const) {
      sockets.add(one);
      one.on("error", () => other.destroy());
      one.on("close", () => { sockets.delete(one); other.destroy(); });
    }
    socket.pipe(out).pipe(socket);
  });
  await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
  return { url: `wss://127.0.0.1:${(front.address() as net.AddressInfo).port}`, ca: file("ca.crt"), serve: (port: number) => { target = port; },
    stop: () => new Promise<void>(resolve => { front.close(() => resolve()); for (const socket of sockets) socket.destroy(); }) };
}

describeDatabase("the agent's own open question beside a native run that was cut off", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let fixture: ReturnType<typeof createDb> | undefined;
  let server: Server | undefined;
  const seeded = new Map<string, Seeded>();
  let box: { directory: string; front: Awaited<ReturnType<typeof startWssFront>>; environmentId?: string } | undefined;
  /** A second client: a case holds one of its connections while its run's coordinator row is busy. */
  let reader: ReturnType<typeof createDb> | undefined;
  const boxCases = new Map<string, Promise<Seeded>>();
  let s2: Promise<unknown> | undefined;

  /** Raises one card through the interactions route, as its maker does. */
  async function raise(a: Server, s: Omit<Seeded, "cardIds">, card: CaseSpec["cards"][number], token: string, otherAgentId: string) {
    const asAgent = { authorization: `Bearer ${token}`, "x-paperclip-run-id": s.earlierRunId };
    const body = card === "earlier_run_confirmation" ? CONFIRMATION
      : card === "earlier_run_question_on_accept" ? { ...QUESTION, continuationPolicy: "wake_assignee_on_accept" }
      : card === "earlier_run_question_to_agent" ? { ...QUESTION, continuationPolicy: "wake_assignee", addresseeAgentId: otherAgentId }
      : card === "board_question_naming_cut_run" ? { ...QUESTION, continuationPolicy: "wake_assignee", sourceRunId: s.cutRunId }
      : card === "board_question" ? boardQuestion
      : { ...QUESTION, continuationPolicy: "wake_assignee" };
    const created = await a.api<Json>("POST", `/issues/${s.issueId}/interactions`, body,
      card.startsWith("board_question") ? {} : asAgent);
    return created.id as string;
  }

  /** A task that the case's task waits for, linked as a person links it. */
  async function linkPrerequisite(a: Server, companyId: string, issueId: string, status: "todo" | "done") {
    const before = await a.api<Json>("POST", `/companies/${companyId}/issues`, { title: "Record the first song", status });
    await a.api("PATCH", `/issues/${issueId}`, { blockedByIssueIds: [before.id] });
    return before.id as string;
  }

  /** One case's company, agent, task and runs, made while server A serves; the cut run names A as its controller. */
  async function seed(a: Server, db: ReturnType<typeof createDb>, spec: CaseSpec, controller: { pid: number; startedAt: Date; space: string }) {
    const company = await a.api<Json>("POST", "/companies", { name: `Own question ${spec.name}` });
    const companyId = company.id as string;
    const [agent] = await db.insert(agents).values({ companyId, name: "Task agent", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    const [other] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    const key = await a.api<Json>("POST", `/agents/${agent!.id}/keys`, { name: "own-question" });
    const issueId = randomUUID(), cutRunId = spec.cut === "restart" ? randomUUID() : null;
    const now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${company.issuePrefix}-1`, issueNumber: 1,
      title: `Finish-line card (${spec.name})`, status: "in_progress", priority: "medium", workMode: "standard",
      assigneeAgentId: agent!.id, responsibleUserId: "local-board" });
    // The earlier run of the same agent that raised the question, live while it asks.
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId, nativeIssueId: issueId,
      runtimeMode: "native", invocationSource: "assignment", status: "running", responsibleUserId: "local-board",
      startedAt: new Date(now - 12 * 60_000), createdAt: new Date(now - 13 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } }).returning();
    const ownTask = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    await db.update(issues).set({ executionRunId: earlier!.id, checkoutRunId: earlier!.id }).where(ownTask);
    const base: Omit<Seeded, "cardIds"> = { companyId, agentId: agent!.id, issueId, cutRunId, earlierRunId: earlier!.id, otherAgentId: other!.id };
    if (spec.prerequisite) base.prerequisiteId = await linkPrerequisite(a, companyId, issueId, "done");
    const cardIds: string[] = [];
    for (const card of spec.cards.filter(card => card !== "board_question_naming_cut_run"))
      cardIds.push(await raise(a, base, card, key.token as string, other!.id));
    // It succeeded, and the task went to In review.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(now - 6 * 60_000) }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, earlier!.id)));
    await db.update(issues).set({ status: spec.status, executionRunId: null, checkoutRunId: null }).where(ownTask);
    if (cutRunId) {
      // The later assignment run, live on a remote sandbox when server A dies: it made provider calls and saved no checkpoint.
      const startedAt = new Date(now - 90_000);
      await db.insert(heartbeatRuns).values({ id: cutRunId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, issueId, invocationSource: "assignment", triggerDetail: "system", startedAt, createdAt: startedAt,
        nativeSessionId: randomUUID(), runnerInstanceId: randomUUID(), responsibleUserId: "local-board",
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" }, resultJson: { firstTurnDispatchCommitted: true },
        runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: randomUUID(),
          leaseId: randomUUID(), providerLeaseId: `sandbox://test/${cutRunId}`, remoteCwd: `/workspace/${issueId}`, epoch: 3,
          state: "prepared", snapshotId: null } } } as typeof heartbeatRuns.$inferInsert);
      await db.update(issues).set({ executionRunId: cutRunId, checkoutRunId: cutRunId }).where(ownTask);
      await db.insert(nativeRunFinalizations).values({ runId: cutRunId, companyId, issueId, phase: "observed", attempt: 1,
        leaseOwner: `runner-instance:${randomUUID()}`, leaseExpiresAt: new Date(now + 30_000), controllerBootId: randomUUID(),
        controllerPid: controller.pid, controllerProcessStartedAt: controller.startedAt, controllerHostHash: controller.space,
        controllerGeneration: 1 });
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId: cutRunId, agentId: agent!.id, seq: 1, eventType: "adapter.invoke", stream: "system", level: "info",
          message: "adapter invoked", payload: {} },
        { companyId, runId: cutRunId, agentId: agent!.id, seq: 2, eventType: "tool.execution.started", stream: "system", level: "info",
          message: "tool started", payload: {} },
      ]);
      await db.update(heartbeatRuns).set({ nextEventSeq: 3 } as Partial<typeof heartbeatRuns.$inferInsert>).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, cutRunId)));
      if (spec.cards.includes("board_question_naming_cut_run")) cardIds.push(await raise(a, base, "board_question_naming_cut_run", key.token as string, other!.id));
    }
    seeded.set(spec.name, { ...base, cardIds });
  }

  beforeAll(async () => {
    await prepareMaintenanceRuntime();
    database = await startEmbeddedPostgresTestDatabase("own-question-wait-");
    fixture = createDb(database.connectionString, { maxConnections: 2 });
    const a = await startMaintenanceServer(database.connectionString);
    try {
      const controller = { pid: a.pid!, startedAt: processStartedAt(a.pid!), space: processSpace() };
      for (const spec of Object.values(CASES)) await seed(a, fixture, spec, controller);
    } finally {
      // A hard restart: server A dies with its runs live.
      process.kill(a.pid!, "SIGKILL");
      await until("server A exit", 30_000, async () => a.signalCode ?? a.exitCode, value => value !== null);
      await a.stop();
    }
    probe("restart", { cases: Object.fromEntries([...seeded].map(([name, s]) => [name, { companyId: s.companyId, issueId: s.issueId,
      cutRunId: s.cutRunId, earlierRunId: s.earlierRunId, cardIds: s.cardIds }])) });
    if (boxSupport) {
      const directory = await mkdtemp(path.join(tmpdir(), "own-question-box-"));
      const front = await startWssFront(directory);
      box = { directory, front };
      const environment = path.join(tmpdir(), `kept-box-server-env-${process.pid}.json`);
      writeFileSync(environment, JSON.stringify({ PAPERCLIP_RUNNER_PUBLIC_URL: front.url, PAPERCLIP_RUNNER_CA_BUNDLE_PATH: front.ca,
        DATABASE_POOL_MAX: "24" }), { mode: 0o600 }); // Each run whose coordinator row this test keeps busy holds one of the server's connections.
      try {
        server = await startMaintenanceServer(database.connectionString, { childPreload: new URL("./fixtures/kept-box-server-env.fork.cjs", import.meta.url) });
      } finally { rmSync(environment, { force: true }); }
      front.serve(server.port);
      reader = createDb(database.connectionString, { maxConnections: 2 + Object.keys(BOX_CASES).length });
      await scripted.installScriptedCodex(path.join(directory, "bin"), { fake: scriptedProvider, log: path.join(directory, "provider") });
      await provider.writeKeptBoxProviderPackage(path.join(directory, "plugin"));
      await server.api("POST", "/plugins/install", { packageName: path.join(directory, "plugin"), isLocalPath: true });
      // The cases made in a box are started now, eight beside each other: each waits minutes for the server's own deadlines.
      let free = 8;
      const waiting: Array<() => void> = [];
      const inTurn = async (name: string) => {
        if (free > 0) free--; else await new Promise<void>(resolve => waiting.push(resolve));
        try { return await makeInBox(name); } finally { const next = waiting.shift(); if (next) next(); else free++; }
      };
      for (const name of Object.keys(BOX_CASES)) {
        const made = inTurn(name);
        made.catch(() => undefined); // Reported by the case that waits for it.
        boxCases.set(name, made);
      }
    } else server = await startMaintenanceServer(database.connectionString);
    s2 = answerS2();
    s2.catch(() => undefined); // Reported by the case that waits for it.
  }, 600_000);

  afterAll(async () => {
    const errors: unknown[] = [];
    await Promise.allSettled([s2, ...boxCases.values()]);
    for (const step of [() => server?.stop(), () => box?.front.stop(), () => reader?.$client.end({ timeout: 5 }), () => fixture?.$client.end({ timeout: 5 }),
      () => database?.cleanup(), async () => {
        if (!box) return;
        await promisify(execFile)("chmod", ["-R", "u+rwX", box.directory]); // A run's instruction files are read-only.
        await provider.removeKeptBoxes(path.join(box.directory, "state"));
        rmSync(box.directory, { recursive: true, force: true });
      }]) {
      try { await step(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, "own-question wait cleanup failed");
  }, 420_000);

  /** The Runner processes of a run's box. */
  const runnersOf = (providerLeaseId: string): number[] => provider.keptBoxProcesses(path.join(box!.directory, "state"), providerLeaseId)
    .filter((entry: { command: string[] }) => entry.command[0]?.endsWith("paperclip-runnerd")).map((entry: { pid: number }) => entry.pid);
  const boxDirectory = (providerLeaseId: string) => path.join(box!.directory, "state", "boxes", providerLeaseId.split("://")[1]!);

  /** R1's cut: the Runner hangs once its run waits for the answer. The server's close ends it and records that
   * (`runner_retirement`); from then until the lease has run out this reader keeps the run's coordinator row busy.
   * Then it keeps the new file-save hold's row busy until a writer waits for it. With `saveFirst` it keeps the task's row
   * busy instead, until the system has taken the save over, so the release comes last. It locks rows and edits none. */
  async function cutWhileWaiting(companyId: string, runId: string, providerLeaseId: string, saveFirst: boolean) {
    for (const pid of runnersOf(providerLeaseId)) process.kill(pid, "SIGSTOP");
    const connection = await reader!.$client.reserve();
    const holding = async (label: string, lock: () => Promise<Json | undefined>, release: (row: Json) => Promise<boolean>) => {
      const deadline = Date.now() + 120_000;
      for (;;) {
        await connection`begin`;
        const row = await lock();
        while (row && Date.now() < deadline && !await release(row)) await delay(20);
        await connection`rollback`;
        if (row) return;
        if (Date.now() >= deadline) throw new Error(`${label}: not reached in 120000 ms`);
        await delay(3);
      }
    };
    try {
      await holding("the server ends the hanging Runner", async () => (await connection`select extract(epoch from lease_expires_at) * 1000 as lease_ends
        from native_run_finalizations where company_id = ${companyId} and run_id = ${runId} and runner_retirement is not null for update`)[0],
        async row => Date.now() >= Number(row.lease_ends) + 1_500);
      const fileSave = async () => (await reader!.$client`select source_issue_id as task, status, evidence ? 'systemRecovery' or evidence ? 'nativeFailureBlock' as settled
        from issue_recovery_actions where company_id = ${companyId} and fingerprint = ${`native-workspace:${runId}`}`)[0];
      if (saveFirst) await holding("the settled file-save hold", async () => {
        const hold = await fileSave();
        return hold?.status === "resolved" ? (await connection`select id from issues where company_id = ${companyId} and id = ${hold.task} for update`)[0] : undefined;
      }, async () => (await fileSave())!.settled as boolean);
      else await holding("the file-save hold", async () => (await connection`select evidence ? 'systemRecovery' or evidence ? 'nativeFailureBlock' as settled
        from issue_recovery_actions where company_id = ${companyId} and fingerprint = ${`native-workspace:${runId}`} for update`)[0],
        async row => row.settled || (await connection`select 1 from pg_stat_activity where pg_backend_pid() = any(pg_blocking_pids(pid))
          and query ilike 'update "issue_recovery_actions"%'`).length > 0);
    } finally { connection.release(); }
  }

  async function makeInBox(name: string): Promise<Seeded> {
    const spec: BoxSpec = BOX_CASES[name]!;
    const read = reader!.$client;
    for (let attempt = 1; ; attempt++) {
      const key = `${name}x${attempt}`;
      const company = await server!.api<Json>("POST", "/companies", { name: `Own question ${key}` });
      const companyId = company.id as string;
      box!.environmentId ??= (await environmentOnce(companyId)) as string;
      const agentBody = { adapterType: "paperclip_runner", defaultEnvironmentId: box!.environmentId,
        adapterConfig: { provider: "codex", env: { OPENAI_API_KEY: { type: "plain", value: "own-question-fixture-not-a-key" } } } };
      // With a skill of its own, so that the server starts this turn's Runner again after the cut, on the older state.
      const skill = spec.cut === "replay_conflict" ? await server!.api<Json>("POST", `/companies/${companyId}/skills`, { name: "Finish line", slug: "finish-line",
        markdown: "---\nname: finish-line\ndescription: How to name a finish line.\n---\n\nName the finish line in one sentence.\n" }) : null;
      const agent = await server!.api<Json>("POST", `/companies/${companyId}/agents`, { ...agentBody, name: "Task agent", ...(skill ? { desiredSkills: [skill.key] } : {}) });
      const other = spec.card || spec.otherAgent ? await server!.api<Json>("POST", `/companies/${companyId}/agents`, { ...agentBody, name: "Reviewer" }) : null;
      const token = (await server!.api<Json>("POST", `/agents/${agent.id}/keys`, { name: "own-question" })).token as string;
      await until(`${key} agent ready`, 90_000, () => server!.api<Json>("GET", `/agents/${agent.id}`), current => current.lifecycleState === "ready");
      const task = await server!.api<Json>("POST", `/companies/${companyId}/issues`, { title: `Finish-line card (${name})`, description: `script:${spec.script}:${key}`,
        status: "todo", assigneeAgentId: agent.id });
      const issueId = task.id as string;
      const latestRun = async () => (await read`select r.id, r.status, l.provider_lease_id as lease, r.runner_profile_json->'sessionCheckpoint'->'governedWait'->'sourceEvent' is not null as waits,
        exists (select 1 from heartbeat_run_events e where e.company_id = r.company_id and e.run_id = r.id and e.event_type = 'turn.submitted') as submitted,
        exists (select 1 from heartbeat_run_events e where e.company_id = r.company_id and e.run_id = r.id and e.event_type = 'native.process_start_requested') as starting
        from heartbeat_runs r left join environment_leases l on l.company_id = r.company_id and l.heartbeat_run_id = r.id
        where r.company_id = ${companyId} and r.issue_id = ${issueId} order by r.created_at desc limit 1`)[0] as Json | undefined;
      if (spec.script === "ask-end-then-ask-hold") {
        // The earlier run asked and ended; the board starts the task again, and the later run asks its own question too.
        await until(`${key} in review`, 120_000, () => server!.api<Json>("GET", `/issues/${issueId}`), current => current.status === "in_review");
        const earlier = (await latestRun())!.id;
        await server!.api("PATCH", `/issues/${issueId}`, { status: "todo" });
        await until(`${key} later run`, 120_000, latestRun, run => run !== undefined && run.id !== earlier);
      }
      const reached = (run: Json | undefined) => Boolean(run?.lease) && (spec.cut === "reattach" ? run!.waits : spec.cut === "replay_conflict" ? run!.submitted : run!.status === "running");
      const deadline = Date.now() + 120_000;
      let run = await latestRun();
      while (!reached(run)) { if (Date.now() >= deadline) throw new Error(`${key}: the run did not reach its cut: ${JSON.stringify(run)}`); await delay(5); run = await latestRun(); }
      const cutRunId = run!.id as string, providerLeaseId = run!.lease as string;
      const raiseCard = async () => {
        if (!spec.card) return;
        await server!.api("POST", `/issues/${issueId}/interactions`, spec.card.body({ cutRunId, otherAgentId: other!.id }),
          spec.card.by === "agent" ? { authorization: `Bearer ${token}`, "x-paperclip-run-id": cutRunId } : {});
        if (!spec.card.instead) return;
        const [first] = await read`select id, status from issue_thread_interactions where company_id = ${companyId} and issue_id = ${issueId} order by created_at limit 1`;
        if (first!.status === "pending") await server!.api("POST", `/issues/${issueId}/interactions/${first!.id}/skip`, {});
      };
      const made: Seeded = { companyId, agentId: agent.id, issueId, cutRunId, earlierRunId: "", cardIds: [], otherAgentId: other?.id };
      if (spec.dependency) made.prerequisiteId = await linkPrerequisite(server!, companyId, issueId, spec.dependency === "done" ? "done" : "todo");
      if (spec.cut === "reattach") await Promise.all([raiseCard(), cutWhileWaiting(companyId, cutRunId, providerLeaseId, spec.saveFirst === true)]);
      else if (spec.cut === "box_silent") {
        await raiseCard();
        while (!(await latestRun())!.starting) { if (Date.now() >= deadline) throw new Error(`${key}: the run did not start its Runner`); await delay(5); }
        const state = path.join(boxDirectory(providerLeaseId), "box.json");
        writeFileSync(`${state}.next`, JSON.stringify({ ...JSON.parse(readFileSync(state, "utf8")), state: "unreachable" }));
        renameSync(`${state}.next`, state);
      } else {
        // The box's saved Runner state, copied early, comes back after the server accepted later events.
        const sessions = path.join(boxDirectory(providerLeaseId), "root/workspace/.paperclip-runtime/paperclip-runner/sessions");
        const saved = path.join(sessions, readdirSync(sessions)[0]!, "runner"), early = path.join(box!.directory, `early-${key}`);
        cpSync(saved, early, { recursive: true });
        const acked = () => JSON.parse(readFileSync(path.join(saved, "runner-state.json"), "utf8")).ackedSourceSeq as number;
        const copied = JSON.parse(readFileSync(path.join(early, "runner-state.json"), "utf8")).nextSourceSeq as number;
        await until(`${key} later events accepted`, 60_000, async () => { try { return acked(); } catch { return 0; } }, value => value >= copied); // The first event after the copy, or a later one.
        const pids = runnersOf(providerLeaseId);
        for (const pid of pids) process.kill(pid, "SIGSTOP");
        for (const entry of readdirSync(early)) if (statSync(path.join(early, entry)).isFile()) cpSync(path.join(early, entry), path.join(saved, entry));
        // Raised only now, while the Runner stands still: an event accepted after the card would park the turn, and no Runner would start on the older state.
        await raiseCard();
        for (const pid of pids) process.kill(pid, "SIGKILL");
      }
      let between = spec.betweenChecks;
      const seen = await until(`${key} checked`, 600_000, async () => {
        const current = await view(made);
        if (between && stillBlocking(current).length === 2 && current.holds.filter(isVerdict).length === 1) {
          const act = between; between = undefined;
          await act(made, server!.api);
          probe("between_checks", { case: name, attempt, holds: current.holds, marks: current.marks });
        }
        return current;
      }, current => current.holds.length > 0 && current.holds.every(hold =>
        !(hold.status === "active" || hold.replay === "blocked") || (spec.cut === "replay_conflict" ? hold.status === "resolved" && current.status === "blocked"
          : hold.check !== null && hold.check.kind !== "exact_recovery_pending")) && current.status === "blocked");
      made.cardIds = (await read`select id from issue_thread_interactions where company_id = ${companyId} and issue_id = ${issueId} order by created_at`).map(card => card.id as string);
      // The server can also settle one of the two holds as restored. It is no longer checked then, so that is not the asked shape.
      const holdsAsked = seen.holds.length === 2 && stillBlocking(seen).length === 2 && between === undefined;
      // On a loaded host the server can interrupt a run while it starts, and continue it in a second one.
      const ownRunsOnly = seen.runs.length === (spec.script === "ask-end-then-ask-hold" ? 2 : 1);
      probe("made_in_box", { case: name, attempt, holdsAsked, ownRunsOnly, issueId, cutRunId, holds: seen.holds, marks: seen.marks });
      if (ownRunsOnly && (spec.cut !== "reattach" || holdsAsked)) return made;
      if (attempt === 4) throw new Error(`${name}: not made in 4 tries; the last had ${seen.holds.length} holds and ${seen.runs.length} runs`);
    }
  }
  let environmentMade: Promise<string> | undefined;
  /** One environment serves the instance; each run still gets its own box. */
  function environmentOnce(companyId: string) {
    return environmentMade ??= server!.api<Json>("POST", `/companies/${companyId}/environments`, { name: "Kept box", driver: "sandbox",
      config: { provider: provider.KEPT_BOX_PROVIDER, image: "kept-box:test", stateDir: path.join(box!.directory, "state"), binDir: path.join(box!.directory, "bin"),
        reuseLease: true, timeoutMs: 120_000 } }).then(made => made.id as string);
  }

  /** What the person sees, and the hold rows, through the routes a person's Inbox and task page read. */
  async function view(s: Pick<Seeded, "companyId" | "agentId" | "issueId" | "cutRunId">) {
    const feed = await server!.api<Json>("GET", `/companies/${s.companyId}/attention`);
    const summary = await server!.api<Json>("GET", `/companies/${s.companyId}/attention/summary`);
    const task = await server!.api<Json>("GET", `/issues/${s.issueId}`);
    const holds = s.cutRunId ? (await server!.api<Json>("GET", `/issues/${s.issueId}/recovery-actions?inspectSourceRunId=${s.cutRunId}`)).actions as Json[] : [];
    const runs = await server!.api<Json[]>("GET", `/issues/${s.issueId}/runs`);
    const cards = await server!.api<Json>("GET", `/issues/${s.issueId}/interactions`);
    const agent = await server!.api<Json>("GET", `/agents/${s.agentId}`);
    const company = await server!.api<Json>("GET", `/companies/${s.companyId}`);
    const activity = await server!.api<Json[]>("GET", `/issues/${s.issueId}/activity`);
    const items = (feed.items ?? []) as Json[];
    const cardList = (Array.isArray(cards) ? cards : cards.items ?? cards.interactions ?? []) as Json[];
    return {
      // The facts the six conditions rest on that a route shows (saved wakes, deliveries and the caps' counts do not).
      facts: { statusVersion: task.statusVersion, assigneeUserId: task.assigneeUserId ?? null, agentStatus: agent.status,
        companyStatus: company.status, blockedBy: task.blockedBy ?? task.blockedByIssueIds ?? null,
        cards: cardList.map(card => ({ kind: card.kind, status: card.status, continuationPolicy: card.continuationPolicy,
          byAgent: card.createdByAgentId === s.agentId, byUser: Boolean(card.createdByUserId), toAgent: Boolean(card.addresseeAgentId),
          dismissed: Boolean(card.dismissedAt) })),
        block: activity.filter(entry => entry.action === "issue.updated" && entry.details?.status === "blocked")
          .map(entry => ({ previousStatus: entry.details?.previousStatus, reason: entry.details?.reason, unblockOwner: entry.details?.unblockOwner })),
        activity: activity.map(entry => entry.action as string) },
      inbox: items.filter(item => JSON.stringify(item).includes(s.issueId)).map(item => item.sourceKind as string).sort(),
      inboxAll: items.map(item => item.sourceKind as string).sort(),
      // The Inbox's counts. The server may serve them from a copy up to 60 seconds old.
      counts: { badge: summary.deskBadgeCount as number, blockers: summary.countsBySourceKind.blocker_attention as number },
      blockerAttention: (task.blockerAttention?.state ?? null) as string | null,
      failedRunCard: items.some(item => item.sourceKind === "failed_run"),
      status: task.status as string,
      interruption: task.interruption ? { state: task.interruption.state, canRetry: task.interruption.canRetry === true,
        userAction: task.interruption.userAction ?? null } : null,
      executionBlockerCanRetry: task.executionBlocker ? task.executionBlocker.canRetry === true : null,
      canRetry: task.interruption?.canRetry === true,
      flagged: holds.filter(hold => hold.evidence?.freshContinuationCheck?.ownQuestionOnly !== undefined).map(hold => String(hold.fingerprint).split(":")[0]),
      marks: holds.filter(hold => hold.evidence?.freshContinuationCheck).map(hold => ({ fingerprint: String(hold.fingerprint).split(":")[0],
        ...hold.evidence.freshContinuationCheck as { checkedAt: number; checks: number } })),
      holds: holds.map(hold => ({ fingerprint: String(hold.fingerprint).split(":")[0], cause: hold.cause, ownerType: hold.ownerType,
        status: hold.status, outcome: hold.outcome, replay: hold.evidence?.automaticRecovery?.replay ?? null,
        check: hold.evidence?.freshContinuationCheck ? { kind: hold.evidence.freshContinuationCheck.kind,
          reason: hold.evidence.freshContinuationCheck.reason,
          nextCheckInMinutes: Math.round((hold.evidence.freshContinuationCheck.nextCheckAt - hold.evidence.freshContinuationCheck.checkedAt) / 60_000) } : null,
        continuationRunId: hold.evidence?.freshContinuation?.continuationRunId ?? null })).sort((a, b) => a.fingerprint.localeCompare(b.fingerprint)),
      runs: runs.map(run => ({ id: (run.runId ?? run.id) as string, status: run.status as string, errorCode: (run.errorCode ?? null) as string | null,
        startedAt: (run.startedAt ?? null) as string | null, createdAt: run.createdAt as string,
        retryOfRunId: (run.retryOfRunId ?? null) as string | null })),
    };
  }
  type View = Awaited<ReturnType<typeof view>>;

  const stillBlocking = (seen: View) => seen.holds.filter(hold => hold.status === "active" || hold.replay === "blocked");
  /** The question verdict: a check mark of kind person_owned, reason question_pending, on a settled hold. */
  const isVerdict = (hold: View["holds"][number]) => hold.status === "resolved" && hold.outcome === "blocked" && hold.replay === "blocked"
    && hold.check?.kind === "person_owned" && hold.check.reason === "question_pending";
  async function afterCheckMark(name: string) {
    const s = seeded.get(name)!;
    await until(`${name} question verdict`, VERDICT_MS, () => view(s), current => current.holds.some(isVerdict));
    const seen = await view(s); // `view` asks one route after another: the check can be saved between the Inbox's answer and the hold's.
    probe("after_check_mark", { case: name, ...seen });
    return { s, seen };
  }

  /** The runs made since a person's act, labelled by their place, not their ids. */
  function runsSince(before: View, after: View, cutRunId: string | null) {
    const known = new Set(before.runs.map(run => run.id));
    return after.runs.filter(run => !known.has(run.id)).map(run => ({ status: run.status, errorCode: run.errorCode,
      started: run.startedAt !== null, retryOfCutRun: run.retryOfRunId !== null && run.retryOfRunId === cutRunId }));
  }

  /** The failed agent's own Inbox entry. It stands beside every case of shape R1 and Needs You does not draw it. */
  const boxInbox = (seen: View) => seen.inbox.filter(kind => kind !== "agent_error_alert");
  /** The person sees the question and no Problem or Retry beside it. */
  const readCover = (seen: View) => {
    expect.soft(boxInbox(seen)).toContain("issue_thread_interaction");
    expect.soft(boxInbox(seen)).not.toContain("blocker_attention");
    expect.soft(seen.blockerAttention).toBe("covered");
    expect.soft(seen.canRetry).toBe(false);
  };

  /** Every read of the person's view from the verdict until at least 60 seconds later shows the question and nothing beside it. */
  async function onlyTheQuestion(name: string, s: Seeded) {
    const reads: Array<{ at: string; inbox: string[]; canRetry: boolean; blockerAttention: string | null; counts: View["counts"] }> = [];
    const firstAt = Date.now();
    await until(`${name} Inbox reads across 60 seconds`, 120_000, async () => {
      const current = await view(s);
      reads.push({ at: new Date().toISOString(), inbox: boxInbox(current), canRetry: current.canRetry, blockerAttention: current.blockerAttention, counts: current.counts });
      return current;
    }, () => Date.now() - firstAt >= 62_000);
    probe("reads", { case: name, reads });
    expect.soft(reads.filter(read => read.inbox.includes("blocker_attention")).length).toBe(0);
    expect.soft(reads.filter(read => read.blockerAttention !== "covered").length).toBe(0);
    expect.soft(reads.filter(read => read.canRetry).length).toBe(0);
    expect.soft(reads.at(-1)!.counts.blockers).toBe(0);
    expect(reads.every(read => read.inbox.includes("issue_thread_interaction"))).toBe(true);
  }

  const verdictHold = [expect.objectContaining({ fingerprint: "native-restart", cause: "native_restart_recovery_blocked",
    ownerType: "board", status: "resolved", outcome: "blocked", replay: "blocked",
    check: { kind: "person_owned", reason: "question_pending", nextCheckInMinutes: 60 } })];

  it("R2: shows only the question, with no blocker item and no Retry, on every read for 60 seconds after the verdict", async () => {
    const { s, seen } = await afterCheckMark("R2");
    // The cut run: failed by restart recovery's no-claim branch; the task blocked from In review; the hold settled.
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_restart_recovery_blocked" });
    expect(seen.status).toBe("blocked");
    expect(seen.holds).toEqual(verdictHold);
    // The Problem beside the question is the bare blocker item, not a card that option F leaves alone.
    expect(seen.inboxAll.filter(kind => ["failed_run", "recovery_action"].includes(kind))).toEqual([]);
    await onlyTheQuestion("R2", s);
  }, 600_000);

  /** S2: the answer, and the 150 seconds after it. It starts with the server, beside the other cases' reads. */
  async function answerS2() {
    const { s, seen } = await afterCheckMark("S2");
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/respond`,
      { answers: [{ questionId: "finish", optionIds: ["a"] }] });
    // The answer's delivery is recorded; then the first started run of the assignee, or the deadline.
    await until("S2 answer delivered", 60_000, () => server!.api<Json[]>("GET", `/issues/${s.issueId}/activity`),
      activity => activity.some(entry => entry.action === "issue.question_response_delivered"));
    let started = true;
    const after = await until("S2 started run since the answer", 150_000, () => view(s),
      current => runsSince(seen, current, s.cutRunId).some(run => run.started)).catch(error => { started = false; return error; });
    const atRest = started ? await until("S2 runs ended", 150_000, () => view(s),
      current => !current.runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status))) : await view(s);
    const record = { started, runsSinceAnswer: runsSince(seen, atRest, s.cutRunId), holds: atRest.holds, status: atRest.status,
      inbox: atRest.inbox, interruption: atRest.interruption, executionBlockerCanRetry: atRest.executionBlockerCanRetry };
    probe("s2_record", { case: "S2", record, view: atRest, lastWait: started ? null : String(after) });
    return record;
  }
  it("S2, R2 answered: the runs, holds and task status in the 150 seconds after the answer are the base's", async () => {
    // The base's own record (f0ebde60): the answer is saved behind the stop checks and starts no run in this time.
    expect(await s2).toEqual({ started: false, runsSinceAnswer: [], status: "blocked", inbox: ["blocker_attention"],
      interruption: { state: "failed", canRetry: true, userAction: null }, executionBlockerCanRetry: true, holds: verdictHold });
  }, 600_000);

  /** Ends the question without an answer through its route, and reads the person's view at once. */
  async function endWithoutAnswer(name: string, ending: "dismiss" | "skip" | "cancel" | "withdraw") {
    const { s, seen } = await afterCheckMark(name);
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${ending}`, ending === "dismiss" ? {} : { reason: "Not needed now." });
    const atOnce = await view(s);
    probe("ending_at_once", { case: name, ending, view: atOnce, runsSince: runsSince(seen, atOnce, s.cutRunId) });
    return { s, seen, atOnce };
  }

  /** The server's sweep can look at the task between the end of the card and this read. When no wake is saved yet, it
   * continues the cut run, with and without the view under test. The task is then no longer Blocked. */
  async function atOnceOrContinued(s: Seeded, atOnce: View, expected: Partial<View>) {
    if (atOnce.facts.activity.includes("issue.continued_automatically")) expect((await view(s)).status).not.toBe("blocked");
    else expect({ ...atOnce, inbox: boxInbox(atOnce) }).toMatchObject(expected);
  }

  it("N1, R2 dismissed: at once the base's view comes back, the blocker item and the Retry with it", async () => {
    const { s, atOnce } = await endWithoutAnswer("N1", "dismiss");
    await atOnceOrContinued(s, atOnce, {
      status: "blocked", inbox: ["blocker_attention"], interruption: { state: "failed", canRetry: true, userAction: null }, holds: verdictHold });
  }, 600_000);

  it("N2, R2 skipped: the cut run continues from saved work, and nothing is left for the person", async () => {
    const { s } = await endWithoutAnswer("N2skip", "skip");
    const continued = await until("N2 skip: continuation started", 120_000, () => view(s),
      current => current.runs.some(run => run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("ending_continued", { case: "N2skip", view: continued });
    expect(continued.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
    expect(continued.facts.activity).toContain("issue.thread_interaction_skipped");
  }, 600_000);

  it("N2, R2 cancelled by the person: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { s, atOnce } = await endWithoutAnswer("N2cancel", "cancel");
    await atOnceOrContinued(s, atOnce, { status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 600_000);

  it("N2, R2 withdrawn by the board: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { s, atOnce } = await endWithoutAnswer("N2withdraw", "withdraw");
    await atOnceOrContinued(s, atOnce, { status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 600_000);

  /** L cases: shape R2 with one thing changed. The person's view and the hold rows are the base's. */
  async function settled(name: string) {
    const s = seeded.get(name)!;
    const seen = await until(`${name} verdict`, VERDICT_MS, () => view(s),
      current => current.holds.some(hold => hold.check && hold.check.kind !== "exact_recovery_pending")
        || current.holds.some(hold => hold.status === "resolved" && hold.outcome === "restored"));
    probe("l_case", { case: name, ...seen });
    // The L line: no check that applies carries the flag (on the base none ever does).
    expect(seen.flagged).toEqual([]);
    return seen;
  }
  const settledHold = (reason: string) => [expect.objectContaining({ fingerprint: "native-restart", cause: "native_restart_recovery_blocked",
    ownerType: "board", status: "resolved", outcome: "blocked", replay: "blocked",
    check: { kind: "person_owned", reason, nextCheckInMinutes: 60 } })];

  it("L1: a confirmation in place of the question keeps the blocker item and the Retry", async () => {
    const seen = await settled("L1");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 600_000);

  it("L2: a question that wakes only on acceptance keeps the blocker item and the Retry", async () => {
    const seen = await settled("L2");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 600_000);

  it("L3: a board user's question that names the cut run keeps the blocker item and the Retry", async () => {
    const seen = await settled("L3");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 600_000);

  it("L4: a question addressed to an agent keeps the blocker item and the Retry", async () => {
    const seen = await settled("L4");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 600_000);

  it("L5: a confirmation beside the question keeps the blocker item and the Retry", async () => {
    const seen = await settled("L5");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction", "issue_thread_interaction"], canRetry: true, status: "blocked",
      holds: settledHold("question_pending") });
  }, 600_000);

  type Undo = (() => Promise<unknown>) | null;
  type AfterMark = { what: string; act: (s: Seeded) => Promise<Undo>; then: ReturnType<typeof viewAfter>;
    /** Only where a real cut run answers differently: a Retry of it is accepted and starts. */ thenR1?: Partial<ReturnType<typeof viewAfter>> };
  const byPerson = <T = Json>(method: string, url: string, body?: unknown) => server!.api<T>(method, url, body);
  /** The person's view: what a read shows of the task. */
  const viewAfter = (seen: View) => ({ status: seen.status, inbox: boxInbox(seen), interruption: seen.interruption, blockerAttention: seen.blockerAttention });
  const uncovered: ReturnType<typeof viewAfter> = { status: "blocked", inbox: ["blocker_attention", "issue_thread_interaction"], blockerAttention: "needs_attention",
    interruption: { state: "waiting_for_user", canRetry: true, userAction: "question" } };
  const withoutRetry = (userAction: string) => ({ ...uncovered, interruption: { state: "waiting_for_user", canRetry: false, userAction } });
  /** One fact changes after the mark. `act` returns what takes it back, or null where only a new decision could. `then` is the
   * whole view on the first read after it, as the base shows it (read there, in both shapes). */
  const afterMark: Record<(typeof AFTER_MARK)[number], AfterMark> = {
    T1: { what: "a board user asks a question of their own", then: { ...uncovered, inbox: [...uncovered.inbox, "issue_thread_interaction"] },
      act: async s => {
        const card = await byPerson("POST", `/issues/${s.issueId}/interactions`, boardQuestion);
        return () => byPerson("POST", `/issues/${s.issueId}/interactions/${card.id}/cancel`, {}); } },
    T2: { what: "an approval is linked and pending", then: { ...withoutRetry("approval"), inbox: ["approval", ...uncovered.inbox] },
      act: async s => {
        const approval = await byPerson("POST", `/companies/${s.companyId}/approvals`, { type: "request_board_approval",
          payload: { title: "Press the record", summary: "May the record be pressed?" }, issueIds: [s.issueId] });
        return () => byPerson("DELETE", `/issues/${s.issueId}/approvals/${approval.id}`); } },
    T3: { what: "the agent is paused", then: withoutRetry("resume"),
      act: async s => {
        await byPerson("POST", `/agents/${s.agentId}/pause`, {});
        return async () => { // The route answers while the agent still resumes.
          await byPerson("POST", `/agents/${s.agentId}/resume`, {});
          await until("the agent is ready again", 30_000, () => byPerson("GET", `/agents/${s.agentId}`), agent => agent.lifecycleState === "ready"); }; } },
    T3tree: { what: "the task is paused", then: withoutRetry("resume"),
      act: async s => {
        const paused = await byPerson("POST", `/issues/${s.issueId}/tree-holds`, { mode: "pause" });
        return () => byPerson("POST", `/issues/${s.issueId}/tree-holds/${paused.hold.id}/release`, {}); } },
    T4: { what: "a person blocks the task again", then: uncovered,
      act: async s => { await byPerson("PATCH", `/issues/${s.issueId}`, { status: "blocked" }); return null; } },
    T5reopened: { what: "a done prerequisite is reopened", then: uncovered,
      act: async s => {
        await byPerson("PATCH", `/issues/${s.prerequisiteId}`, { status: "todo" });
        return () => byPerson("PATCH", `/issues/${s.prerequisiteId}`, { status: "done" }); } },
    T5linked: { what: "a new prerequisite is linked", then: uncovered,
      act: async s => { await linkPrerequisite(server!, s.companyId, s.issueId, "todo"); return null; } },
    T6: { what: "a Retry is asked for through the API", then: withoutRetry("question"),
      thenR1: { inbox: ["issue_thread_interaction"], interruption: { state: "working", canRetry: false, userAction: null }, blockerAttention: "none" },
      act: async s => {
        await byPerson("POST", `/issues/${s.issueId}/retry`, { idempotencyKey: randomUUID(), observedRunId: s.cutRunId }); return null; } },
    T7: { what: "the person writes a message", then: { status: "todo", inbox: [], interruption: { state: "failed", canRetry: true, userAction: null }, blockerAttention: "none" },
      act: async s => { await byPerson("POST", `/issues/${s.issueId}/comments`, { body: "Take the second song." }); return null; } },
    T8: { what: "the task is reassigned", then: withoutRetry("resume"),
      // The new assignee is paused first, so that no run of its own starts beside this read.
      act: async s => {
        await byPerson("POST", `/agents/${s.otherAgentId}/pause`, {});
        await byPerson("PATCH", `/issues/${s.issueId}`, { assigneeAgentId: s.otherAgentId }); return null; } },
  };
  async function changeAfterMark(name: (typeof AFTER_MARK)[number], shape: "R1" | "R2", s: Seeded, seen: View) {
    readCover(seen);
    // The note's two values stand together: only the question waits, and when the holds it read were last written.
    const both = [true, "number"];
    expect.soft(seen.marks.map(mark => [(mark as Json).ownQuestionOnly, typeof (mark as Json).ownQuestionHoldsWrittenAt])).toEqual(shape === "R1" ? [both, both] : [both]);
    const undo = await afterMark[name].act(s);
    const atOnce = await view(s);
    let back: View | null = null;
    if (undo) { await undo(); back = await view(s); }
    probe("after_mark", { case: name, shape, atOnce, back });
    const { then, thenR1 } = afterMark[name];
    if (shape === "R1" && thenR1) expect.soft(viewAfter(atOnce)).toMatchObject(thenR1);
    else expect.soft(viewAfter(atOnce)).toEqual(then);
    if (back) readCover(back);
  }
  it.each(AFTER_MARK.map(name => [name, afterMark[name].what] as const))("%s, shape R2: %s; the next read is the base's, and the cover is back once the fact is taken back", async name => {
    const { s, seen } = await afterCheckMark(name);
    await changeAfterMark(name, "R2", s, seen);
  }, 600_000);

  it("T1, taken back after a check that saw the second question: the view from before the change stays until the next check", async () => {
    const { s, seen } = await afterCheckMark("T1late");
    expect(seen.flagged).toEqual([]);
    await byPerson("POST", `/issues/${s.issueId}/interactions/${s.cardIds[1]}/cancel`, {});
    const after = await view(s);
    probe("after_mark", { case: "T1late", shape: "R2", atOnce: after, back: null });
    expect(viewAfter(after)).toEqual(uncovered);
  }, 600_000);

  /** What the server tells the other agent, whose own task waits for this one. Its wake is the server's; the text is made
   * anew at each call, as at the delivery of the wake. */
  async function waitingAgent(s: Seeded) {
    await server!.api("POST", `/companies/${s.companyId}/issues`, { title: "Release the record", status: "blocked", assigneeAgentId: s.otherAgentId, blockedByIssueIds: [s.issueId] });
    const agentId = s.otherAgentId!, companyId = s.companyId;
    const run = await until("the waiting agent's wake", 300_000, async () => (await fixture!.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))).find(row => row.contextSnapshot?.blockerStall), row => row !== undefined);
    const [{ buildPaperclipWakePayload }, { renderPaperclipWakePrompt }] = await Promise.all([import("../services/heartbeat.js"), import("@paperclipai/adapter-utils/server-utils")]);
    return async (moment: string) => {
      const prompt = renderPaperclipWakePrompt(await buildPaperclipWakePayload({ db: fixture!, companyId, agentId, runId: run!.id, contextSnapshot: run!.contextSnapshot! }));
      const told = prompt.slice(prompt.indexOf("## Stalled dependency")).split("\n## ")[0]!;
      probe("waiting_agent", { case: s.issueId, moment, told });
      return told;
    };
  }
  const hasACard = (told: string) => {
    expect.soft(told).toContain("The user already has a card for it, so do not ask them again.");
    expect.soft(told).toContain("- the user's card says: Needs human attention.");
    expect.soft(told).not.toContain("Escalate:");
  };
  it.each([["W1", "cancelled"], ["W2", "answered"]] as const)("%s: an agent that waits for the task is told that the person has a card, while the question is open, with another card beside it, and once it is %s", async (name, end) => {
    const { s, seen } = await afterCheckMark(name);
    readCover(seen);
    const told = await waitingAgent(s);
    hasACard(await told("open"));
    readCover(await view(s));
    const other = await byPerson("POST", `/issues/${s.issueId}/interactions`, boardQuestion);
    hasACard(await told("another card beside it"));
    expect.soft((await view(s)).blockerAttention).toBe("needs_attention");
    await byPerson("POST", `/issues/${s.issueId}/interactions/${other.id}/cancel`, {});
    await byPerson("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${end === "answered" ? "respond" : "cancel"}`,
      end === "answered" ? { answers: [{ questionId: "finish", optionIds: ["a"] }] } : {});
    const text = await told(end), after = await view(s);
    probe("waiting_agent_end", { case: name, view: after });
    if (after.status === "blocked") hasACard(text);
    else expect(text).not.toContain("Escalate:");
  }, 900_000);

  it("L10a control: with no question, the cut run continues in a fresh run from saved work", async () => {
    const s = seeded.get("L10a")!;
    const seen = await until("L10a continuation started", VERDICT_MS, () => view(s),
      current => current.runs.some(run => run.id !== s.cutRunId && run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("l_case", { case: "L10a", ...seen });
    // The continuation itself fails on this box (no provider), so only these lasting facts are read.
    expect(seen.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
  }, 600_000);

  it("L10b control: a question whose run ended before the restart shows only the question", async () => {
    const s = seeded.get("L10b")!;
    const seen = await view(s);
    probe("l_case", { case: "L10b", ...seen });
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["issue_thread_interaction"], canRetry: false, status: "in_review", holds: [] });
  }, 60_000);

  /** One case of shape R1, at its question verdict. */
  async function boxVerdict(name: string) {
    const s = await boxCases.get(name)!;
    const seen = await view(s);
    probe("after_check_mark", { case: name, ...seen });
    return { s, seen };
  }
  /** Shape R1's holds at the verdict: the release's own, and the file save's. */
  const bothHolds = [["native-continuation", "board"], ["native-workspace", "system"]].map(([fingerprint, ownerType]) => expect.objectContaining({ fingerprint, ownerType,
    cause: "native_continuation_requires_reconciliation", status: "resolved", outcome: "blocked", replay: "blocked",
    check: { kind: "person_owned", reason: "question_pending", nextCheckInMinutes: 60 } }));

  itInBox("R1: the failed re-attachment leaves a hold with a complete save and one with the block, and the person sees only the question for 60 seconds", async () => {
    const { s, seen } = await boxVerdict("R1");
    // 1 and 2. The run failed with that code, and its error names the fence that a server which stays up meets.
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation" });
    const run = await server!.api<Json>("GET", `/heartbeat-runs/${s.cutRunId}`);
    expect(run.error).toContain("runner_state_identity_mismatch: authority_indeterminate");
    // 3 and 6. Two settled holds with the verdict: the file save's, system-owned, and the release's own.
    expect(seen.holds).toEqual(bothHolds);
    // 4. The save is complete, and the run's own work is in the task's folder on the host. The receipt of the block is on the release's hold alone.
    const rows = await reader!.$client`select evidence->'systemRecovery'->>'state' as save, evidence->'nativeFailureBlock'->>'runId' as receipt from issue_recovery_actions
      where company_id = ${s.companyId} and source_issue_id = ${s.issueId} order by fingerprint`;
    expect(rows.map(row => ({ ...row }))).toEqual([{ save: null, receipt: s.cutRunId }, { save: "complete", receipt: null }]);
    expect(seen.facts.activity).toContain("issue.workspace_recovered");
    // 5. The base blocked the task from In progress, and the block's own row is there.
    expect(seen.status).toBe("blocked");
    expect(seen.facts.block).toEqual([expect.objectContaining({ previousStatus: "in_progress" })]);
    expect(seen.facts.cards).toEqual([expect.objectContaining({ kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", byAgent: true })]);
    await onlyTheQuestion("R1", s);
  }, 1_500_000);

  /** Every turn the scripted provider received for one task, with that turn's whole input. */
  const turnsOf = (key: string): Json[] => readFileSync(path.join(box!.directory, "provider/provider-entry.jsonl"), "utf8").trim().split("\n")
    .map(line => JSON.parse(line) as Json).filter(entry => entry.event === "turn_input" && entry.input.includes(`:${key}x`));

  itInBox("S1, R1 answered: the base brings the answer to a started run, which finishes the task", async () => {
    const { s, seen } = await boxVerdict("S1");
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/respond`, { answers: [{ questionId: "finish", optionIds: ["lesson-layout"] }] });
    const settled = await until("S1 settled", 600_000, () => view(s),
      current => current.status === "done" && !current.runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status)));
    const received = turnsOf("S1").filter(turn => turn.input.replaceAll("\\", "").includes('"questionId":"finish","optionIds":["lesson-layout"]'));
    probe("s1_record", { case: "S1", runsSinceAnswer: runsSince(seen, settled, s.cutRunId), view: settled, received: received.map(turn => ({ at: turn.at, script: turn.script })) });
    expect(runsSince(seen, settled, s.cutRunId).filter(run => run.status === "succeeded")).toEqual([expect.objectContaining({ started: true })]);
    // The receipt is the answer in a turn's input at the provider's entry, not the delivery's row.
    expect(received.length).toBeGreaterThan(0);
    expect(settled.inbox).toEqual([]);
    expect(settled.canRetry).toBe(false);
  }, 1_800_000);

  itInBox("S3, R1 with two own questions: both stay covered until the first answer, and the base's view follows it", async () => {
    const { s, seen } = await boxVerdict("S3");
    expect(seen.holds).toEqual(bothHolds);
    expect(boxInbox(seen).filter(kind => kind === "issue_thread_interaction").length).toBe(2);
    readCover(seen); // S3a
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/respond`, { answers: [{ questionId: "finish", optionIds: ["lesson-layout"] }] });
    // S3b. The answer's wake is deferred behind the second question, so the view is the base's again.
    const after = await until("S3 first answer's wake deferred", 60_000, async () => ({ wakes: await reader!.$client`select reason, status, requested_by_actor_type as actor from agent_wakeup_requests
      where company_id = ${s.companyId} and payload->>'issueId' = ${s.issueId} and status = 'deferred_issue_execution'`, seen: await view(s) }), current => current.wakes.length > 0);
    probe("s3b_record", { case: "S3", wakes: after.wakes, view: after.seen });
    expect(after.wakes.map(wake => ({ ...wake }))).toEqual([{ reason: "issue_commented", status: "deferred_issue_execution", actor: "user" }]);
    expect({ status: after.seen.status, inbox: boxInbox(after.seen), holds: after.seen.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention", "issue_thread_interaction"], holds: bothHolds });
  }, 1_500_000);

  async function endBoxQuestion(name: string, ending: "dismiss" | "skip" | "cancel" | "withdraw") {
    const { s, seen } = await boxVerdict(name);
    expect(seen.holds).toEqual(bothHolds);
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${ending}`, ending === "dismiss" ? {} : { reason: "Not needed now." });
    const atOnce = await view(s);
    probe("ending_at_once", { case: name, ending, view: atOnce, runsSince: runsSince(seen, atOnce, s.cutRunId) });
    return { s, seen, atOnce };
  }

  itInBox("N1, R1 dismissed: at once the base's view comes back, the blocker item and the Retry with it", async () => {
    const { s, atOnce } = await endBoxQuestion("R1dismissed", "dismiss");
    await atOnceOrContinued(s, atOnce, {
      status: "blocked", inbox: ["blocker_attention"], interruption: { state: "failed", canRetry: true, userAction: null }, holds: bothHolds });
  }, 1_500_000);

  itInBox("N2, R1 skipped: the cut run continues from saved work, and nothing is left for the person", async () => {
    const { s, seen } = await endBoxQuestion("R1skipped", "skip");
    const settled = await until("R1skipped continued", 420_000, () => view(s),
      current => current.status === "done" && !current.runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status)));
    probe("ending_settled", { case: "R1skipped", view: settled, runsSince: runsSince(seen, settled, s.cutRunId) });
    // The end is what counts, not the number of runs. On newer bases the first run after the skip fails with this one code, with and
    // without the view under test, and the next run finishes the task. Any other failure is a fault. The newest run comes first.
    const [last, ...earlier] = runsSince(seen, settled, s.cutRunId);
    expect(last).toMatchObject({ status: "succeeded", started: true });
    expect(earlier.filter(run => run.status !== "failed" || run.errorCode !== "native_continuation_requires_reconciliation")).toEqual([]);
    expect(settled.holds.map(hold => [hold.fingerprint, hold.status, hold.outcome])).toEqual([["native-continuation", "resolved", "restored"], ["native-workspace", "resolved", "restored"]]);
    expect(settled.inbox).toEqual([]);
  }, 1_800_000);

  itInBox.each([["R1cancelled", "cancel"], ["R1withdrawn", "withdraw"]] as const)("N2, %s: at once the blocker item stays, and the settled holds keep their verdict", async (name, ending) => {
    const { s, atOnce } = await endBoxQuestion(name, ending);
    await atOnceOrContinued(s, atOnce, { status: "blocked", inbox: ["blocker_attention"], holds: bothHolds });
  }, 1_500_000);

  itInBox("N3, R1 with two own questions and one dismissed: the other one is still the whole view, and nothing starts", async () => {
    const { s, seen, atOnce } = await endBoxQuestion("N3", "dismiss");
    expect(runsSince(seen, atOnce, s.cutRunId)).toEqual([]);
    expect(atOnce.holds).toEqual(bothHolds);
    expect(boxInbox(atOnce)).toContain("issue_thread_interaction");
    readCover(atOnce);
  }, 1_500_000);

  itInBox.each(AFTER_MARK.map(name => [name, afterMark[name].what] as const))("%s, shape R1: %s; the next read is the base's, and the cover is back once the fact is taken back", async name => {
    const { s, seen } = await boxVerdict(`${name}box`);
    await changeAfterMark(name, "R1", s, seen);
  }, 1_500_000);

  itInBox("R1 with the save taken over before the release: the person sees only the question for 60 seconds", async () => {
    const { s, seen } = await boxVerdict("R1two");
    expect(seen.holds).toEqual(bothHolds);
    await onlyTheQuestion("R1two", s);
  }, 1_500_000);

  itInBox("two holds: the newest check decides, a later no over an earlier yes and a later yes over an earlier no", async () => {
    const no = await boxVerdict("newerNo");
    // The board's question was open at the second check. It is gone now, and only a later check can say so.
    await byPerson("POST", `/issues/${no.s.issueId}/interactions/${no.s.cardIds.at(-1)}/cancel`, {});
    const afterNo = await view(no.s);
    const yes = await boxVerdict("newerYes");
    probe("newest_check", { case: "newerNo", view: afterNo, yes: yes.seen });
    expect({ inbox: boxInbox(afterNo), canRetry: afterNo.canRetry }).toEqual({ inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true });
    readCover(yes.seen);
  }, 1_500_000);

  itInBox.each([
    ["L1box", "a confirmation in place of the question", ["blocker_attention", "issue_thread_interaction"]],
    ["L2box", "a question that wakes only on acceptance", ["blocker_attention", "issue_thread_interaction"]],
    ["L3box", "a board user's question that names the cut run", ["blocker_attention", "issue_thread_interaction"]],
    ["L4box", "a question addressed to an agent", ["blocker_attention"]],
    ["L5box", "a confirmation beside the question", ["blocker_attention", "issue_thread_interaction", "issue_thread_interaction"]],
    ["L7", "an unfinished dependency", ["blocker_attention", "issue_thread_interaction"]],
  ] as const)("%s, shape R1 with %s: the blocker item and the Retry stay", async (name, _what, inbox) => {
    const { seen } = await boxVerdict(name);
    expect(seen.flagged).toEqual([]);
    expect({ status: seen.status, inbox: boxInbox(seen), canRetry: seen.canRetry, holds: seen.holds }).toEqual({ status: "blocked", inbox, canRetry: true, holds: bothHolds });
  }, 1_500_000);

  itInBox("L8: an unclear state of the run beside the file save keeps its recovery card and the Retry", async () => {
    const { s, seen } = await boxVerdict("L8");
    expect(seen.flagged).toEqual([]);
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
    const [hold] = await reader!.$client`select evidence->>'recoveryMode' as mode from issue_recovery_actions where company_id = ${s.companyId} and source_issue_id = ${s.issueId} and cause = 'native_session_interrupted'`;
    expect(hold).toEqual({ mode: "ambiguous_state" });
    expect(seen.holds.map(entry => [entry.cause, entry.ownerType, entry.status]).sort()).toEqual([
      ["native_continuation_requires_reconciliation", "system", "resolved"], ["native_session_interrupted", "board", "active"]]);
    expect({ status: seen.status, inbox: boxInbox(seen), canRetry: seen.canRetry }).toEqual({
      status: "blocked", inbox: ["issue_thread_interaction", "recovery_action"], canRetry: true });
  }, 1_500_000);

  itInBox("L9: a replay conflict of the run, outside the restart class, keeps the blocker item and the Retry", async () => {
    const { s, seen } = await boxVerdict("L9");
    expect(seen.flagged).toEqual([]);
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_event_replay_conflict" });
    expect(seen.holds.map(entry => [entry.cause, entry.ownerType, entry.status, entry.replay]).sort()).toEqual([
      ["native_continuation_requires_reconciliation", "system", "resolved", "blocked"], ["native_event_replay_conflict", "board", "resolved", "blocked"]]);
    expect({ status: seen.status, inbox: boxInbox(seen), canRetry: seen.canRetry }).toEqual({
      status: "blocked", inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true });
  }, 1_500_000);

  // Reuse three settled R1 fixtures after the box runs. A pass checks one hold per run, newest run first.
  // Hold A at the first run's coordinator while B checks the other two. Move only the deadlines in the
  // test database, never write a verdict. The counts and pass times below must prove the inversion.
  itInBox("overlapping passes: the last observation wins even when its pass started first", async () => {
    await Promise.allSettled([s2, ...boxCases.values()]);
    const db = reader!.$client;
    const tasks = await Promise.all(["R1", "R1two", "newerYes"].map(name => boxCases.get(name)!));
    const rows = await db`select h.source_issue_id as task, h.id, h.evidence->'freshContinuationCheck' as mark
      from issue_recovery_actions h join heartbeat_runs r on r.company_id = h.company_id and r.id::text = h.evidence->>'runId'
      where h.source_issue_id in ${db(tasks.map(t => t.issueId))} and h.evidence#>>'{automaticRecovery,replay}' = 'blocked'
      order by r.finished_at desc, h.id`;
    expect(rows).toHaveLength(6);
    const [gate, yes, no] = [...new Set(rows.map(row => row.task as string))].map(id => tasks.find(t => t.issueId === id)!);
    if (!gate || !yes || !no) throw new Error("Expected two holds on each of three cut runs");
    const pair = (task: Seeded) => rows.filter(row => row.task === task.issueId);
    for (const task of tasks) expect(pair(task)).toHaveLength(2);
    const extra = (task: Seeded) => server!.api<Json>("POST", `/issues/${task.issueId}/interactions`, boardQuestion);
    const cancel = (task: Seeded, card: Json) => server!.api("POST", `/issues/${task.issueId}/interactions/${card.id}/cancel`, {});
    const first = await extra(yes);
    await server!.stop();
    const due = (ids: string[], time: number) => db`update issue_recovery_actions set evidence =
      jsonb_set(evidence, '{freshContinuationCheck,nextCheckAt}', to_jsonb(${time}::bigint)) where id in ${db(ids)}`;
    const checked = async (task: Seeded, index: number) => {
      const row = pair(task)[index]!;
      const [current] = await until("another hourly check", 90_000,
        () => db`select evidence->'freshContinuationCheck' as mark from issue_recovery_actions where id = ${row.id}`,
        result => result[0]?.mark.checks > row.mark.checks);
      expect(current!.mark.checks).toBe(row.mark.checks + 1);
      expect(current!.mark.nextCheckAt - current!.mark.checkedAt).toBe(3_600_000);
      return current!.mark;
    };
    const lock = await db.reserve();
    let other: Server | undefined;
    let last: Json | undefined;
    try {
      await lock`begin`;
      const [held] = await lock`select pg_backend_pid() as pid from native_run_finalizations where run_id = ${gate.cutRunId} for update`;
      const a = tasks.map(t => pair(t)[0]!.id as string);
      await due(a, Date.now());
      // Run the disposition worker alone: a normal boot also starts a second pass for person input.
      server = await startMaintenanceServer(database!.connectionString, { enabled: false });
      await until("pass A waiting on the first coordinator", 90_000, () =>
        db`select 1 from pg_stat_activity where ${held!.pid} = any(pg_blocking_pids(pid))`, result => result.length > 0);
      // A already selected its rows. Leave only the other hold on each target due for B.
      await due(a, Date.now() + 3_600_000);
      await due([yes, no].map(t => pair(t)[1]!.id as string), Date.now());
      other = await startMaintenanceServer(database!.connectionString, { enabled: false });
      const before = await Promise.all([checked(yes, 1), checked(no, 1)]);
      probe("overlap_before", { before });
      expect(before.map(mark => mark.ownQuestionOnly === true)).toEqual([false, true]);
      await cancel(yes, first);
      last = await extra(no);
    } finally {
      await lock`rollback`;
      lock.release();
      await other?.stop();
    }
    const after = await Promise.all([yes, no].map(async task => ({ task, a: await checked(task, 0), b: await checked(task, 1) })));
    // Only the agent's question is open on both tasks when the Inbox is read.
    await cancel(no, last!);
    for (const { task, a, b } of after) {
      const seen = await view(task);
      probe("overlap_after", { laterYes: task === yes, issueId: task.issueId, a, b, inbox: boxInbox(seen), canRetry: seen.canRetry, status: seen.status });
      expect(a.checkedAt).toBeLessThan(b.checkedAt);
      expect(a.ownQuestionOnly === true).toBe(task === yes);
      expect(b.ownQuestionOnly === true).toBe(task === no);
      expect(seen.status).toBe("blocked");
      expect(seen.runs.map(run => run.id)).toEqual([task.cutRunId]);
      if (task === yes) readCover(seen);
      else expect({ inbox: boxInbox(seen), canRetry: seen.canRetry }).toEqual({ inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true });
    }
  }, 1_500_000);
});

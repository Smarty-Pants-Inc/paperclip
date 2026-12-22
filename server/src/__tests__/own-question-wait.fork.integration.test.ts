// Fork-only. The agent's own open question beside a native run that was cut off before it finished.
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
// a settled hold. R1, R2, S3 and N3 assert what the person should see once the view follows the open question; on a
// base without that change they fail. The other cases record the base: on the first reads after the person's act, and
// to the case's end where the base reaches one within minutes. The head must equal the base there, compared by phase,
// with identities normalized and each check's next time taken relative to the check. The L cases also read that no
// check mark carries the flag `ownQuestionOnly`. What waits for the fallback's hourly check (S2, S3's second answer, a
// cancelled or withdrawn question, each hold's second check) is followed on the real server by a drive, not here.
// The reads are written to the probe file ($OWN_QUESTION_PROBE, or a file under the temp directory).
//
// On fix-line the release writes a second hold in R1's shape when the system took over the file save before the release
// ran. The cases want the shape with one hold, so the reader's row lock lets the release go first. A case is made again
// (in another company) when the second hold came all the same, or when it has a run more than its shape has; the probe
// file names each such try.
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
import { eq } from "drizzle-orm";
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
    | "board_question_naming_cut_run" | "earlier_run_question_to_agent">;
};
const CASES = {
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
} satisfies Record<string, CaseSpec>;
type CaseName = keyof typeof CASES;
type Seeded = { companyId: string; agentId: string; issueId: string; cutRunId: string | null;
  earlierRunId: string; cardIds: string[] };

/** One case of shape R1. `cut` is how its run ends; `cards` changes what is open on the task when the server checks. */
type BoxSpec = {
  script: "ask-hold" | "confirm-hold" | "ask-end-then-ask-hold" | "hold";
  /** `reattach`: R1 itself. `replay_conflict`: the box's saved Runner state goes back to an older one, as a restored
   * snapshot does. `box_silent`: the box stops answering while the run starts. */
  cut: "reattach" | "replay_conflict" | "box_silent";
  /** Raised while the run is live. `instead` also takes the run's own question away again. */
  card?: { instead: boolean; by: "agent" | "board"; body: (made: { cutRunId: string; otherAgentId: string }) => Json };
  dependency?: boolean;
};
const own = { ...QUESTION, continuationPolicy: "wake_assignee" };
const BOX_CASES = {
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
  L7: { script: "ask-hold", cut: "reattach", dependency: true },
  L8: { script: "hold", cut: "box_silent", card: { instead: false, by: "agent", body: () => own } },
  L9: { script: "hold", cut: "replay_conflict", card: { instead: false, by: "agent", body: () => own } },
} satisfies Record<string, BoxSpec>;
type BoxCaseName = keyof typeof BOX_CASES;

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
  const seeded = new Map<CaseName, Seeded>();
  let box: { directory: string; front: Awaited<ReturnType<typeof startWssFront>>; environmentId?: string } | undefined;
  /** A second client: a case holds one of its connections while its run's coordinator row is busy. */
  let reader: ReturnType<typeof createDb> | undefined;
  const boxCases = new Map<BoxCaseName, Promise<Seeded>>();

  /** Raises one card through the interactions route, as its maker does. */
  async function raise(a: Server, s: Omit<Seeded, "cardIds">, card: CaseSpec["cards"][number], token: string, otherAgentId: string) {
    const asAgent = { authorization: `Bearer ${token}`, "x-paperclip-run-id": s.earlierRunId };
    const body = card === "earlier_run_confirmation" ? CONFIRMATION
      : card === "earlier_run_question_on_accept" ? { ...QUESTION, continuationPolicy: "wake_assignee_on_accept" }
      : card === "earlier_run_question_to_agent" ? { ...QUESTION, continuationPolicy: "wake_assignee", addresseeAgentId: otherAgentId }
      : card === "board_question_naming_cut_run" ? { ...QUESTION, continuationPolicy: "wake_assignee", sourceRunId: s.cutRunId }
      : { ...QUESTION, continuationPolicy: "wake_assignee" };
    const created = await a.api<Json>("POST", `/issues/${s.issueId}/interactions`, body,
      card === "board_question_naming_cut_run" ? {} : asAgent);
    return created.id as string;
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
    await db.update(issues).set({ executionRunId: earlier!.id, checkoutRunId: earlier!.id }).where(eq(issues.id, issueId));
    const base = { companyId, agentId: agent!.id, issueId, cutRunId, earlierRunId: earlier!.id };
    const cardIds: string[] = [];
    for (const card of spec.cards.filter(card => card !== "board_question_naming_cut_run"))
      cardIds.push(await raise(a, base, card, key.token as string, other!.id));
    // It succeeded, and the task went to In review.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(now - 6 * 60_000) }).where(eq(heartbeatRuns.id, earlier!.id));
    await db.update(issues).set({ status: spec.status, executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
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
      await db.update(issues).set({ executionRunId: cutRunId, checkoutRunId: cutRunId }).where(eq(issues.id, issueId));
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
      await db.update(heartbeatRuns).set({ nextEventSeq: 3 } as Partial<typeof heartbeatRuns.$inferInsert>).where(eq(heartbeatRuns.id, cutRunId));
      if (spec.cards.includes("board_question_naming_cut_run")) cardIds.push(await raise(a, base, "board_question_naming_cut_run", key.token as string, other!.id));
    }
    seeded.set(spec.name as CaseName, { ...base, cardIds });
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
      const inTurn = async (name: BoxCaseName) => {
        if (free > 0) free--; else await new Promise<void>(resolve => waiting.push(resolve));
        try { return await makeInBox(name); } finally { const next = waiting.shift(); if (next) next(); else free++; }
      };
      for (const name of Object.keys(BOX_CASES) as BoxCaseName[]) {
        const made = inTurn(name);
        made.catch(() => undefined); // Reported by the case that waits for it.
        boxCases.set(name, made);
      }
    } else server = await startMaintenanceServer(database.connectionString);
  }, 600_000);

  afterAll(async () => {
    const errors: unknown[] = [];
    await Promise.allSettled(boxCases.values());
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
   * Then it holds the new file-save hold's row until the release waits for it, so that the release comes before the
   * system takes the save over: in the other order the release writes a second hold. It locks rows and edits none. */
  async function cutWhileWaiting(runId: string, providerLeaseId: string) {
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
        from native_run_finalizations where run_id = ${runId} and runner_retirement is not null for update`)[0],
        async row => Date.now() >= Number(row.lease_ends) + 1_500);
      await holding("the file-save hold", async () => (await connection`select evidence ? 'systemRecovery' or evidence ? 'nativeFailureBlock' as settled
        from issue_recovery_actions where fingerprint = ${`native-workspace:${runId}`} for update`)[0],
        async row => row.settled || (await connection`select 1 from pg_stat_activity where pg_backend_pid() = any(pg_blocking_pids(pid))
          and query ilike 'update "issue_recovery_actions"%'`).length > 0);
    } finally { connection.release(); }
  }

  async function makeInBox(name: BoxCaseName): Promise<Seeded> {
    const spec: BoxSpec = BOX_CASES[name];
    const read = reader!.$client;
    for (let attempt = 1; ; attempt++) {
      const key = `${name}x${attempt}`;
      const company = await server!.api<Json>("POST", "/companies", { name: `Own question ${key}` });
      const companyId = company.id as string;
      box!.environmentId ??= (await environmentOnce(companyId)) as string;
      const agentBody = { adapterType: "paperclip_runner", defaultEnvironmentId: box!.environmentId,
        adapterConfig: { provider: "codex", env: { OPENAI_API_KEY: { type: "plain", value: "own-question-fixture-not-a-key" } } } };
      const agent = await server!.api<Json>("POST", `/companies/${companyId}/agents`, { ...agentBody, name: "Task agent" });
      const other = spec.card ? await server!.api<Json>("POST", `/companies/${companyId}/agents`, { ...agentBody, name: "Reviewer" }) : null;
      const token = (await server!.api<Json>("POST", `/agents/${agent.id}/keys`, { name: "own-question" })).token as string;
      await until(`${key} agent ready`, 90_000, () => server!.api<Json>("GET", `/agents/${agent.id}`), current => current.lifecycleState === "ready");
      const task = await server!.api<Json>("POST", `/companies/${companyId}/issues`, { title: `Finish-line card (${name})`, description: `script:${spec.script}:${key}`,
        status: "todo", assigneeAgentId: agent.id });
      const issueId = task.id as string;
      const latestRun = async () => (await read`select r.id, r.status, l.provider_lease_id as lease, r.runner_profile_json->'sessionCheckpoint'->'governedWait'->'sourceEvent' is not null as waits,
        exists (select 1 from heartbeat_run_events e where e.run_id = r.id and e.event_type = 'turn.submitted') as submitted,
        exists (select 1 from heartbeat_run_events e where e.run_id = r.id and e.event_type = 'native.process_start_requested') as starting
        from heartbeat_runs r left join environment_leases l on l.heartbeat_run_id = r.id where r.issue_id = ${issueId} order by r.created_at desc limit 1`)[0] as Json | undefined;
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
        const [first] = await read`select id, status from issue_thread_interactions where issue_id = ${issueId} order by created_at limit 1`;
        if (first!.status === "pending") await server!.api("POST", `/issues/${issueId}/interactions/${first!.id}/skip`, {});
      };
      if (spec.dependency) {
        const before = await server!.api<Json>("POST", `/companies/${companyId}/issues`, { title: "Record the first song", status: "todo" });
        await server!.api("PATCH", `/issues/${issueId}`, { blockedByIssueIds: [before.id] });
      }
      if (spec.cut === "reattach") await Promise.all([raiseCard(), cutWhileWaiting(cutRunId, providerLeaseId)]);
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
        await raiseCard();
        await until(`${key} later events accepted`, 60_000, async () => { try { return acked(); } catch { return 0; } }, value => value >= copied); // The first event after the copy, or a later one.
        const pids = runnersOf(providerLeaseId);
        for (const pid of pids) process.kill(pid, "SIGSTOP");
        for (const entry of readdirSync(early)) if (statSync(path.join(early, entry)).isFile()) cpSync(path.join(early, entry), path.join(saved, entry));
        for (const pid of pids) process.kill(pid, "SIGKILL");
      }
      const made: Seeded = { companyId, agentId: agent.id, issueId, cutRunId, earlierRunId: "", cardIds: [] };
      const seen = await until(`${key} checked`, 300_000, () => view(made), current => current.holds.length > 0 && current.holds.every(hold =>
        !(hold.status === "active" || hold.replay === "blocked") || (spec.cut === "replay_conflict" ? hold.status === "resolved" && current.status === "blocked"
          : hold.check !== null && hold.check.kind !== "exact_recovery_pending")) && current.status === "blocked");
      made.cardIds = (await read`select id from issue_thread_interactions where issue_id = ${issueId} order by created_at`).map(card => card.id as string);
      const oneHold = seen.holds.length === 1;
      // On a loaded host the server can interrupt a run while it starts, and continue it in a second one.
      const ownRunsOnly = seen.runs.length === (spec.script === "ask-end-then-ask-hold" ? 2 : 1);
      probe("made_in_box", { case: name, attempt, oneHold, ownRunsOnly, issueId, cutRunId, holds: seen.holds });
      if (ownRunsOnly && (spec.cut !== "reattach" || oneHold)) return made;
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
      failedRunCard: items.some(item => item.sourceKind === "failed_run"),
      status: task.status as string,
      interruption: task.interruption ? { state: task.interruption.state, canRetry: task.interruption.canRetry === true,
        userAction: task.interruption.userAction ?? null } : null,
      executionBlockerCanRetry: task.executionBlocker ? task.executionBlocker.canRetry === true : null,
      canRetry: task.interruption?.canRetry === true,
      flagged: holds.filter(hold => hold.evidence?.freshContinuationCheck?.ownQuestionOnly !== undefined).map(hold => String(hold.fingerprint).split(":")[0]),
      holds: holds.map(hold => ({ fingerprint: String(hold.fingerprint).split(":")[0], cause: hold.cause, ownerType: hold.ownerType,
        status: hold.status, outcome: hold.outcome, replay: hold.evidence?.automaticRecovery?.replay ?? null,
        check: hold.evidence?.freshContinuationCheck ? { kind: hold.evidence.freshContinuationCheck.kind,
          reason: hold.evidence.freshContinuationCheck.reason,
          nextCheckInMinutes: Math.round((hold.evidence.freshContinuationCheck.nextCheckAt - hold.evidence.freshContinuationCheck.checkedAt) / 60_000) } : null,
        continuationRunId: hold.evidence?.freshContinuation?.continuationRunId ?? null })),
      runs: runs.map(run => ({ id: (run.runId ?? run.id) as string, status: run.status as string, errorCode: (run.errorCode ?? null) as string | null,
        startedAt: (run.startedAt ?? null) as string | null, createdAt: run.createdAt as string,
        retryOfRunId: (run.retryOfRunId ?? null) as string | null })),
    };
  }
  type View = Awaited<ReturnType<typeof view>>;

  /** The question verdict: a check mark of kind person_owned, reason question_pending, on a settled hold. */
  const isVerdict = (hold: View["holds"][number]) => hold.status === "resolved" && hold.outcome === "blocked" && hold.replay === "blocked"
    && hold.check?.kind === "person_owned" && hold.check.reason === "question_pending";
  async function afterCheckMark(name: CaseName) {
    const s = seeded.get(name)!;
    const seen = await until(`${name} question verdict`, 120_000, () => view(s), current => current.holds.some(isVerdict));
    probe("after_check_mark", { case: name, ...seen });
    return { s, seen };
  }

  /** The runs made since a person's act, labelled by their place, not their ids. */
  function runsSince(before: View, after: View, cutRunId: string | null) {
    const known = new Set(before.runs.map(run => run.id));
    return after.runs.filter(run => !known.has(run.id)).map(run => ({ status: run.status, errorCode: run.errorCode,
      started: run.startedAt !== null, retryOfCutRun: run.retryOfRunId !== null && run.retryOfRunId === cutRunId }));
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
    // Every read of the person's view from the verdict until at least 60 seconds later.
    const reads: Array<{ at: string; inbox: string[]; canRetry: boolean }> = [];
    const firstAt = Date.now();
    await until("R2 Inbox reads across 60 seconds", 120_000, async () => {
      const current = await view(s);
      reads.push({ at: new Date().toISOString(), inbox: current.inbox, canRetry: current.canRetry });
      return current;
    }, () => Date.now() - firstAt >= 60_000);
    probe("r2_reads", { case: "R2", reads });
    expect.soft(reads.filter(read => read.inbox.includes("blocker_attention")).length).toBe(0);
    expect.soft(reads.filter(read => read.canRetry).length).toBe(0);
    expect(reads.every(read => read.inbox.includes("issue_thread_interaction"))).toBe(true);
  }, 300_000);

  it("S2, R2 answered: the runs, holds and task status in the 150 seconds after the answer are the base's", async () => {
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
    // The base's own record (f0ebde60): the answer is saved behind the stop checks and starts no run in this time.
    expect(record).toEqual({ started: false, runsSinceAnswer: [], status: "blocked", inbox: ["blocker_attention"],
      interruption: { state: "failed", canRetry: true, userAction: null }, executionBlockerCanRetry: true, holds: verdictHold });
  }, 600_000);

  /** Ends the question without an answer through its route, and reads the person's view at once. */
  async function endWithoutAnswer(name: CaseName, ending: "dismiss" | "skip" | "cancel" | "withdraw") {
    const { s, seen } = await afterCheckMark(name);
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${ending}`, ending === "dismiss" ? {} : { reason: "Not needed now." });
    const atOnce = await view(s);
    probe("ending_at_once", { case: name, ending, view: atOnce, runsSince: runsSince(seen, atOnce, s.cutRunId) });
    return { s, seen, atOnce };
  }

  it("N1, R2 dismissed: at once the base's view comes back, the blocker item and the Retry with it", async () => {
    const { atOnce } = await endWithoutAnswer("N1", "dismiss");
    expect({ status: atOnce.status, inbox: atOnce.inbox, interruption: atOnce.interruption, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], interruption: { state: "failed", canRetry: true, userAction: null }, holds: verdictHold });
  }, 300_000);

  it("N2, R2 skipped: the cut run continues from saved work, and nothing is left for the person", async () => {
    const { s } = await endWithoutAnswer("N2skip", "skip");
    const continued = await until("N2 skip: continuation started", 120_000, () => view(s),
      current => current.runs.some(run => run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("ending_continued", { case: "N2skip", view: continued });
    expect(continued.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
    expect(continued.facts.activity).toContain("issue.thread_interaction_skipped");
  }, 300_000);

  it("N2, R2 cancelled by the person: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { atOnce } = await endWithoutAnswer("N2cancel", "cancel");
    expect({ status: atOnce.status, inbox: atOnce.inbox, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 300_000);

  it("N2, R2 withdrawn by the board: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { atOnce } = await endWithoutAnswer("N2withdraw", "withdraw");
    expect({ status: atOnce.status, inbox: atOnce.inbox, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 300_000);

  /** L cases: shape R2 with one thing changed. The person's view and the hold rows are the base's. */
  async function settled(name: CaseName) {
    const s = seeded.get(name)!;
    const seen = await until(`${name} verdict`, 120_000, () => view(s),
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
  }, 180_000);

  it("L2: a question that wakes only on acceptance keeps the blocker item and the Retry", async () => {
    const seen = await settled("L2");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L3: a board user's question that names the cut run keeps the blocker item and the Retry", async () => {
    const seen = await settled("L3");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L4: a question addressed to an agent keeps the blocker item and the Retry", async () => {
    const seen = await settled("L4");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L5: a confirmation beside the question keeps the blocker item and the Retry", async () => {
    const seen = await settled("L5");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction", "issue_thread_interaction"], canRetry: true, status: "blocked",
      holds: settledHold("question_pending") });
  }, 180_000);

  it("L10a control: with no question, the cut run continues in a fresh run from saved work", async () => {
    const s = seeded.get("L10a")!;
    const seen = await until("L10a continuation started", 120_000, () => view(s),
      current => current.runs.some(run => run.id !== s.cutRunId && run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("l_case", { case: "L10a", ...seen });
    // The continuation itself fails on this box (no provider), so only these lasting facts are read.
    expect(seen.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
  }, 180_000);

  it("L10b control: a question whose run ended before the restart shows only the question", async () => {
    const s = seeded.get("L10b")!;
    const seen = await view(s);
    probe("l_case", { case: "L10b", ...seen });
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["issue_thread_interaction"], canRetry: false, status: "in_review", holds: [] });
  }, 60_000);

  /** One case of shape R1, at its question verdict. */
  async function boxVerdict(name: BoxCaseName) {
    const s = await boxCases.get(name)!;
    const seen = await view(s);
    probe("after_check_mark", { case: name, ...seen });
    return { s, seen };
  }
  const saveHold = [expect.objectContaining({ fingerprint: "native-workspace", cause: "native_continuation_requires_reconciliation", ownerType: "system",
    status: "resolved", outcome: "blocked", replay: "blocked", check: { kind: "person_owned", reason: "question_pending", nextCheckInMinutes: 60 } })];
  /** The failed agent's own Inbox entry. It stands beside every case of shape R1 and Needs You does not draw it. */
  const boxInbox = (seen: View) => seen.inbox.filter(kind => kind !== "agent_error_alert");
  const readCover = (seen: View) => {
    expect.soft(boxInbox(seen)).not.toContain("blocker_attention");
    expect.soft(seen.canRetry).toBe(false);
  };

  itInBox("R1: the failed re-attachment leaves one system hold with a complete save, and the person sees only the question for 60 seconds", async () => {
    const { s, seen } = await boxVerdict("R1");
    // 1 and 2. The run failed with that code, and its error names the fence that a server which stays up meets.
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_continuation_requires_reconciliation" });
    const run = await server!.api<Json>("GET", `/heartbeat-runs/${s.cutRunId}`);
    expect(run.error).toContain("runner_state_identity_mismatch: authority_indeterminate");
    // 3 and 6. One settled hold, the file save's, system-owned, with the verdict.
    expect(seen.holds).toEqual(saveHold);
    // 4. The save is complete, and the run's own work is in the task's folder on the host.
    const [hold, ...others] = await reader!.$client`select evidence->'systemRecovery'->>'state' as save, evidence->'nativeFailureBlock'->>'runId' as receipt from issue_recovery_actions where source_issue_id = ${s.issueId}`;
    expect(others).toEqual([]);
    expect(hold).toEqual({ save: "complete", receipt: s.cutRunId });
    expect(seen.facts.activity).toContain("issue.workspace_recovered");
    // 5. The base blocked the task from In progress, and the block's own row is there.
    expect(seen.status).toBe("blocked");
    expect(seen.facts.block).toEqual([expect.objectContaining({ previousStatus: "in_progress" })]);
    expect(seen.facts.cards).toEqual([expect.objectContaining({ kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", byAgent: true })]);
    const reads: Array<{ at: string; inbox: string[]; canRetry: boolean }> = [];
    const firstAt = Date.now();
    await until("R1 Inbox reads across 60 seconds", 120_000, async () => {
      const current = await view(s);
      reads.push({ at: new Date().toISOString(), inbox: boxInbox(current), canRetry: current.canRetry });
      return current;
    }, () => Date.now() - firstAt >= 60_000);
    probe("r1_reads", { case: "R1", reads });
    expect.soft(reads.filter(read => read.inbox.includes("blocker_attention")).length).toBe(0);
    expect.soft(reads.filter(read => read.canRetry).length).toBe(0);
    expect(reads.every(read => read.inbox.includes("issue_thread_interaction"))).toBe(true);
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
    expect(seen.holds).toEqual(saveHold);
    expect(boxInbox(seen).filter(kind => kind === "issue_thread_interaction").length).toBe(2);
    readCover(seen); // S3a
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/respond`, { answers: [{ questionId: "finish", optionIds: ["lesson-layout"] }] });
    // S3b. The answer's wake is deferred behind the second question, so the view is the base's again.
    const after = await until("S3 first answer's wake deferred", 60_000, async () => ({ wakes: await reader!.$client`select reason, status, requested_by_actor_type as actor from agent_wakeup_requests
      where company_id = ${s.companyId} and payload->>'issueId' = ${s.issueId} and status = 'deferred_issue_execution'`, seen: await view(s) }), current => current.wakes.length > 0);
    probe("s3b_record", { case: "S3", wakes: after.wakes, view: after.seen });
    expect(after.wakes.map(wake => ({ ...wake }))).toEqual([{ reason: "issue_commented", status: "deferred_issue_execution", actor: "user" }]);
    expect({ status: after.seen.status, inbox: boxInbox(after.seen), holds: after.seen.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention", "issue_thread_interaction"], holds: saveHold });
  }, 1_500_000);

  async function endBoxQuestion(name: BoxCaseName, ending: "dismiss" | "skip" | "cancel" | "withdraw") {
    const { s, seen } = await boxVerdict(name);
    expect(seen.holds).toEqual(saveHold);
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${ending}`, ending === "dismiss" ? {} : { reason: "Not needed now." });
    const atOnce = await view(s);
    probe("ending_at_once", { case: name, ending, view: atOnce, runsSince: runsSince(seen, atOnce, s.cutRunId) });
    return { s, seen, atOnce };
  }

  itInBox("N1, R1 dismissed: at once the base's view comes back, the blocker item and the Retry with it", async () => {
    // The sweep continues the cut run later, on its next look at this company. No event in this test bounds that time.
    const { atOnce } = await endBoxQuestion("R1dismissed", "dismiss");
    expect({ status: atOnce.status, inbox: boxInbox(atOnce), interruption: atOnce.interruption, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], interruption: { state: "failed", canRetry: true, userAction: null }, holds: saveHold });
  }, 1_500_000);

  itInBox("N2, R1 skipped: the cut run continues from saved work, and nothing is left for the person", async () => {
    const { s, seen } = await endBoxQuestion("R1skipped", "skip");
    const settled = await until("R1skipped continued", 420_000, () => view(s),
      current => current.status === "done" && !current.runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status)));
    probe("ending_settled", { case: "R1skipped", view: settled, runsSince: runsSince(seen, settled, s.cutRunId) });
    expect(runsSince(seen, settled, s.cutRunId)).toEqual([expect.objectContaining({ status: "succeeded", started: true })]);
    expect(settled.holds).toEqual([expect.objectContaining({ fingerprint: "native-workspace", status: "resolved", outcome: "restored" })]);
    expect(settled.inbox).toEqual([]);
  }, 1_800_000);

  itInBox.each([["R1cancelled", "cancel"], ["R1withdrawn", "withdraw"]] as const)("N2, %s: at once the blocker item stays, and the settled hold keeps its verdict", async (name, ending) => {
    const { atOnce } = await endBoxQuestion(name, ending);
    expect({ status: atOnce.status, inbox: boxInbox(atOnce), holds: atOnce.holds }).toEqual({ status: "blocked", inbox: ["blocker_attention"], holds: saveHold });
  }, 1_500_000);

  itInBox("N3, R1 with two own questions and one dismissed: the other one is still the whole view, and nothing starts", async () => {
    const { s, seen, atOnce } = await endBoxQuestion("N3", "dismiss");
    expect(runsSince(seen, atOnce, s.cutRunId)).toEqual([]);
    expect(atOnce.holds).toEqual(saveHold);
    expect(boxInbox(atOnce)).toContain("issue_thread_interaction");
    readCover(atOnce);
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
    expect({ status: seen.status, inbox: boxInbox(seen), canRetry: seen.canRetry, holds: seen.holds }).toEqual({ status: "blocked", inbox, canRetry: true, holds: saveHold });
  }, 1_500_000);

  itInBox("L8: an unclear state of the run beside the file save keeps its recovery card and the Retry", async () => {
    const { s, seen } = await boxVerdict("L8");
    expect(seen.flagged).toEqual([]);
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
    const [hold] = await reader!.$client`select evidence->>'recoveryMode' as mode from issue_recovery_actions where source_issue_id = ${s.issueId} and cause = 'native_session_interrupted'`;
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
});

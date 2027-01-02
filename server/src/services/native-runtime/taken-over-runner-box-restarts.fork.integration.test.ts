// Fork: a server takes a running turn over from another one, as when servers are replaced. The turn ends and its session stays
// idle in the sandbox. Then the sandbox restarts, or that server ends as well. The next message goes on in the same
// conversation. Real queue, PostgreSQL, object store, executor and Runner; the other servers are processes of their own. The
// sandbox provider and the model are stand-ins.
import { and, eq, isNull, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { getRunLogStore } from "../run-log-store.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = ["Check March.", "Check May.", "Check April too.", "Check June as well."];
/** The command by which a server looks whether the Runner's process lives. */
const LOOK = "paperclip-runner-recovery-check";

describeEmbeddedPostgres("an idle session whose turn another server has taken over", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // Before the fixture's own cleanup, which closes the database.
  afterEach(async () => { down = false; for (const reply of lost.splice(0)) reply(); await t?.release("answer"); await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  type Other = Awaited<ReturnType<typeof t.otherServer>>;
  const otherServer = () => t.otherServer({ sameHome: true });
  /** While true the sandbox is down: no command runs in it, until the next message wakes it. */
  let down = false;
  /** How often a server's look has proven that the Runner is gone. */
  let looks = 0;
  /** Looks that get no answer until a second one is asked for. The first is the server's own, the second the next message's. */
  let held: null | (() => void)[] = null;
  /** While true, no look at the Runner's process gets an answer: whether it lives is unknown. */
  let blind = false;
  /** The most Runners that were alive in a sandbox at any call into it. */
  let most = 0;
  /** Until it is over, the server that started the Runner gets no answer why the Runner ended. */
  let reason: null | Promise<unknown> = null;
  /** Looks whose reply is lost on its way to the server. */
  const lost: (() => void)[] = [];
  /** What the agent answers to each message. */
  let reply = "Checked.";
  beforeEach(async ({ task }) => {
    if (!boxSupported) return;
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    down = false; looks = 0; held = null; blind = false; most = 0; reason = null; reply = "Checked.";
    t = await refusingSandboxTask(fixture, { agentFiles: true, codex: task.name.startsWith("Codex") });
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
    t.provider.before = async method => {
      if (method === "environmentResumeLease") down = false;
      most = Math.max(most, ...runners());
      if (down && method === "environmentExecute") throw new Error("the sandbox is not running");
    };
    t.provider.around = async (args, run) => {
      const result = await run();
      if (args.includes(LOOK) && result.exitCode === 45) looks++;
      return result;
    };
    t.provider.needs = async command => {
      if (command.includes("paperclip-runner-diagnostics")) await reason;
      if (!command.includes(LOOK)) return 0;
      if (blind) throw new Error("the sandbox gives no answer");
      if (held) await new Promise<void>(answer => {
        held!.push(answer);
        if (held!.length < 2) return;
        for (const go of held!) go();
        held = null;
      });
      return 0;
    };
  });

  /** The person talks with the agent in a chat instead of a task. The model ends its turns with the finish tool, or with words only. */
  const inChat = () => t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
  const runners = () => [...t.boxes.values()].map(box => box.runners());
  const idleTimeout = async (idleTimeoutMs: number) => {
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig as object, idleTimeoutMs } }).where(eq(agents.id, t.agentId));
  };
  /** The turn at work when its server ends: the conversation's first, one on a Runner still awake from the turn before, or one
   * that opened the conversation again after an ordinary sleep. Only the last has a run.attach in the server's journal, and the
   * server that takes it over then asks the Runner no question (isResumeProbeCommand). */
  type Turn = "first" | "awake" | "asleep";
  /** A turn that is at work on the server given, after the turns before it. */
  async function atWork(turn: Turn, wakeup?: Other["wakeup"]) {
    if (turn !== "first") {
      if (turn === "asleep") await idleTimeout(1_000);
      await t.say(WORDS[0]!, {}, wakeup);
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      if (turn === "asleep") {
        await expect.poll(runners, { timeout: 60_000 }).toEqual([0]);
        await idleTimeout(600_000);
      }
    }
    const before = (await t.turns()).length;
    await t.hold("answer");
    void t.say(WORDS[before]!, {}, wakeup).then(() => wakeup ? undefined : t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(before + 1);
  }
  async function turnEnds(taken?: Promise<unknown>) {
    await t.release("answer");
    await taken;
    await t.heartbeat.drainActiveRunExecutions();
    const runs = await t.runs();
    expect(runs.map(run => run.status), runs.at(-1)!.error ?? "the turn").toEqual(runs.map(() => "succeeded"));
    expect(runners(), "the session stays idle in its sandbox").toEqual([1]);
  }
  async function ends(other: Other) {
    const ended = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await ended;
  }
  /** The first server ends in the middle of the turn. This server, which was up all the time, takes the turn over, or one more does. */
  async function takenOver(turn: Turn, next?: () => Promise<Other>) {
    const other = await otherServer();
    await atWork(turn, other.wakeup);
    await ends(other);
    const by = await next?.(), run = (await t.runs()).at(-1)!;
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    let dialled = 0;
    t.provider.answers = () => ++dialled > 0;
    const taken = by ? by.takesOver() : t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await expect.poll(() => dialled, { timeout: 60_000 }).toBeGreaterThan(0);
    await turnEnds(taken);
    return by;
  }
  const restarts = () => { down = true; for (const box of t.boxes.values()) box.halt(); };

  /** What the agent has posted in the task or chat, and by which run, oldest first. */
  const posted = () => t.db.select({ run: issueComments.createdByRunId, body: issueComments.body }).from(issueComments)
    .where(and(eq(issueComments.companyId, t.companyId), eq(issueComments.issueId, t.issueId), eq(issueComments.authorAgentId, t.agentId), isNull(issueComments.deletedAt)))
    .orderBy(issueComments.createdAt);

  /** The next message is answered in the same conversation, by one Runner, and nothing of it is lost. */
  async function expectSameConversation() {
    const count = (await t.turns()).length + 1, words = WORDS.slice(0, count);
    await t.say(words.at(-1)!);
    const runs = await t.drain(), opens = await t.opens(), turns = await t.turns();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    expect(runs.map(run => run.status), seen).toEqual(words.map(() => "succeeded"));
    expect(new Set(runs.map(run => run.nativeSessionId)).size, seen).toBe(1);
    expect(opens.map(open => open.thread), "one conversation").toEqual(opens.map(() => opens[0]!.thread));
    expect(turns.map(turn => turn.before), "each turn knows the ones before it").toEqual(words.map((_, n) => n));
    expect(await t.heard(words.at(-1)!)).toBe(1);
    const answers = await posted();
    for (const run of runs) expect(answers.filter(answer => answer.run === run.id).map(answer => answer.body), "one answer to each message").toEqual([reply]);
    // Both raw records are whole: the conversation's own file in its sandbox, and the log of each run.
    const asked = (await t.histories())[0]!.trim().split("\n").map(line => JSON.parse(line)).filter(entry => entry.message?.role === "user");
    expect(asked.map(entry => WORDS.filter(text => entry.message.content.includes(text)).at(-1))).toEqual(words);
    for (const run of runs) expect((await getRunLogStore().read({ store: run.logStore as never, logRef: run.logRef! })).content).toContain(run.id);
    expect(runners(), "one Runner").toEqual([1]);
    expect(most, "never two Runners").toBe(1);
  }

  /** The third message is answered by the server's own further work, in a new conversation and once. */
  async function expectNewConversation() {
    const old = (await t.opens())[0]!.thread;
    await expect.poll(async () => {
      // Every waiting time of that work is over.
      const later = new Date(Date.now() + 60 * 60_000);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      return (await posted()).slice(2).map(answer => answer.body);
    }, { timeout: 120_000, interval: 250 }).toEqual([reply]);
    const last = (await t.runs()).at(-1)!, turn = (await t.turns()).at(-1)!;
    expect((await posted()).at(-1)!.run).toBe(last.id);
    expect(last.status).toBe("succeeded");
    expect(turn.before).toBe(0);
    expect(turn.thread).not.toBe(old);
    expect(await t.heard(WORDS[2]!)).toBe(1);
    expect(most, "never two Runners").toBe(1);
  }

  boxIt.each(["awake", "asleep"] as const)("goes on when the sandbox restarted and the server has not noticed yet: %s", async turn => {
    await takenOver(turn);
    held = [];
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt.each(["first", "awake", "asleep"] as const)("goes on when the sandbox restarted and the server looked before the message came: %s", async turn => {
    await takenOver(turn);
    restarts();
    looks = 0;
    down = false;
    await expect.poll(() => looks, { timeout: 30_000 }).toBeGreaterThan(0);
    await expectSameConversation();
    // That start opened the old Runner once more, only to save its turn. The conversation outlives one more restart.
    restarts();
    await expectSameConversation();
  }, 280_000);

  // Beside the cases above, which are tasks whose turns end with the finish tool and whose idle session is saved early.
  boxIt.each((["not noticed", "looked"] as const).flatMap(server => ([["chat", "finish tool", "early"], ["chat", "words only", "early"],
    ["task", "words only", "early"], ["chat", "finish tool", "not early"], ["task", "finish tool", "not early"], ["chat", "finish tool", "only up to the turn before"]] as const).map(row => [server, ...row] as const)))(
    "goes on when the sandbox restarted, the server has %s: %s, %s, saved %s", async (server, place, end, saved) => {
    if (saved === "not early") vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "");
    let refused = 0;
    if (saved === "only up to the turn before") t.provider.refuse = async ({ direction, to }) =>
      direction === "out" && to.includes("/failover-backups/") && (await t.turns()).length > 1 && ++refused > 0;
    if (place === "chat") await inChat();
    if (end === "words only") {
      await t.wordsOnly();
      reply = "Codex completed the fake turn.";
    }
    await takenOver("awake");
    if (saved === "only up to the turn before") await expect.poll(() => refused, { timeout: 30_000 }).toBeGreaterThan(0);
    if (server === "not noticed") held = [];
    restarts();
    t.provider.refuse = () => false;
    if (server === "looked") {
      looks = 0;
      down = false;
      await expect.poll(() => looks, { timeout: 30_000 }).toBeGreaterThan(0);
    }
    await expectSameConversation();
    expect((await t.runs()).at(-1)!.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: place === "chat" ? { conversationMode: true } : { kind: "pi_rpc" } });
  }, 280_000);

  boxIt("goes on in a chat when the server that took the turn over ends as well, the sandbox still up", async () => {
    await inChat();
    await ends((await takenOver("awake", otherServer))!);
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the server that took the turn over ends as well, the sandbox still up", async () => {
    await ends((await takenOver("awake", otherServer))!);
    await expectSameConversation();
  }, 280_000);

  boxIt("goes on when the sandbox restarted and the server that started the Runner still reads why it ended", async () => {
    await atWork("awake");
    await turnEnds();
    reason = expect.poll(async () => {
      const run = (await t.runs())[2];
      return run?.logRef ? (await getRunLogStore().read({ store: run.logStore as never, logRef: run.logRef })).content : "";
    }, { timeout: 60_000 }).toContain("warm runner connection interrupted");
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("control: starts no second Runner when nobody can tell whether the first one lives", async () => {
    await takenOver("awake");
    blind = true;
    await expectSameConversation();
  }, 280_000);

  boxIt("control: goes on when the message comes at once", async () => {
    await takenOver("awake");
    await expectSameConversation();
  }, 280_000);

  boxIt("control: goes on when the sandbox was stopped in the ordinary way", async () => {
    await takenOver("awake");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("control: goes on when the sandbox restarted under the server that started the Runner", async () => {
    await atWork("awake");
    await turnEnds();
    restarts();
    await expectSameConversation();
  }, 280_000);

  boxIt("answers in a new conversation when the sandbox restarted and every look says that the old process can't be read", async () => {
    await takenOver("awake");
    t.provider.answersCommand = args => args.includes(LOOK) ? { exitCode: 46 } : undefined;
    restarts();
    await t.say(WORDS[2]!);
    await expectNewConversation();
  }, 280_000);

  // A provider ends a command at its limit, but the reply can still be lost. The start's own look has the shortest limit of all.
  boxIt("goes on without its look when the reply to it is lost", async () => {
    await takenOver("awake");
    t.provider.needs = async (command, limitMs) => {
      if (command.includes(LOOK) && limitMs <= 5_000) await new Promise<void>(reply => lost.push(reply));
      return 0;
    };
    await expectSameConversation();
    expect(lost.length, "one reply was lost").toBe(1);
    // It comes after all, and changes nothing.
    lost.splice(0)[0]!();
    await expectSameConversation();
  }, 280_000);

  // The time is the product's own: without an answer, a start gives the old Runner up after half a minute, and only then can
  // another server answer. A server that ends before that leaves the message with a start that nobody ends.
  boxIt("gives the old Runner up within 45 s when no look gets an answer, and another server answers in the chat", async () => {
    await inChat();
    const server = (await takenOver("awake", otherServer))!, before = t.provider.before!;
    let woken = 0;
    t.provider.before = async (method, id) => {
      if (method === "environmentResumeLease" && !woken) { woken = Date.now(); restarts(); }
      await before(method, id);
    };
    t.provider.needs = async command => command.includes(LOOK) && woken ? Infinity : 0;
    void t.say(WORDS[2]!, {}, server.wakeup).catch(() => undefined);
    await expect.poll(() => woken, { timeout: 60_000 }).toBeGreaterThan(0);
    await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 45_000 }).toBe("failed");
    await ends(server);
    expect(await t.heard(WORDS[2]!)).toBe(0);
    t.provider.needs = async () => 0;
    await expectNewConversation();
  }, 280_000);

  boxIt("control: a close that a server has begun still counts when that server ends before the Runner suspends", async () => {
    await idleTimeout(5_000);
    const server = (await takenOver("awake", otherServer))!, { id } = (await t.runs()).at(-1)!;
    const [last] = await t.db.execute(sql`select max(split_part(part, ':', 2)::int) as seq from native_runner_checkpoints where run_id = ${id} and part like 'command:%'`);
    // When the session has been idle for long enough, its server first drains the Runner and then asks it to suspend. The server
    // ends as that second command reaches the database.
    await t.db.execute(sql.raw(`create function hold_suspend() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock(72441); raise exception 'the server is gone'; end $$;
      create trigger hold_suspend before insert on native_runner_checkpoints for each row
        when (new.run_id = '${id}' and new.part = 'command:${Number(last!.seq) + 2}') execute function hold_suspend()`));
    try {
      await t.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(72441)`);
        await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = 72441 and not granted`)).length,
          { timeout: 60_000 }).toBe(1);
        await ends(server);
      });
    } finally {
      await t.db.execute(sql.raw("drop trigger hold_suspend on native_runner_checkpoints; drop function hold_suspend()"));
    }
    expect(runners()).toEqual([1]);
    await t.say(WORDS[2]!);
    const next = (await t.drain()).at(-1)!;
    expect(next.status).toBe("failed");
    expect(next.error).toContain("resumed_not_suspended");
    expect(await t.heard(WORDS[2]!)).toBe(0);
    expect(most, "never two Runners").toBe(1);
  }, 280_000);

  boxIt("Codex: a start looks for no ended Runner", async () => {
    await takenOver("awake");
    held = [];
    restarts();
    await t.say(WORDS[2]!);
    const last = (await t.drain()).at(-1)!;
    expect(last.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: { kind: "codex" } });
    expect(last.status).toBe("failed");
    expect(last.error).toContain("native_runner_warm_attachment_runner_exited");
    expect(await t.heard(WORDS[2]!)).toBe(0);
    expect(most, "never two Runners").toBe(1);
  }, 280_000);
});

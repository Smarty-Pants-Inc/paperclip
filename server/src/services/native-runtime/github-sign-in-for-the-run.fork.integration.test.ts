// Fork: with PAPERCLIP_GITHUB_KEEP_SIGN_IN_FOR_RUN a box asks the server for a GitHub App's sign-in once in a run, and gives it
// to that run's later commands. Real queue, worker, PostgreSQL, vault, executor, Runner, bridge, launchers, `gh` and `git`.
// Stand-ins: the provider at its plug-in's RPC edge, the model (it runs its commands in its own shell, in the box), and
// GitHub, which answers under its own names over TLS and takes only sign-ins it gave out and that have not ended.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { basename, dirname, join } from "node:path";
import { promisify } from "node:util";
import { gunzipSync, zstdDecompressSync } from "node:zlib";
import { desc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { agents, authUsers, companyMemberships, connectionGrantDelegations, connectionGrantMembers, connectionGrants, environmentLeases, heartbeatRuns, issueComments, issues, nativeRunFinalizations, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { connectGitHub, fetchFromGitHubStandIn, GITHUB_PROXY_PORT, gitHubStandIn, type GitHubStandIn } from "../../__tests__/helpers/github-stand-in.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/cut-line-refusing-sandbox-provider.fork.js";
import { routeApp } from "../../__tests__/helpers/route-test-harness.js";
import { agentRoutes } from "../../routes/agents.js";
import { toolAccessRoutes } from "../../routes/tool-access.js";
import { instanceSettingsService } from "../instance-settings.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const SETTING = "PAPERCLIP_GITHUB_KEEP_SIGN_IN_FOR_RUN", MINUTE = 60_000;
const APP = "example-org/app", OTHER = "example-org/other";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a GitHub sign-in that a box keeps for its run", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // Without a `gh` on this machine the cases fail and say so. They don't skip.
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, github: GitHubStandIn;
  const proxied = new Set<number>();
  /** The questions of the box's commands that reached the server, and what it answered. */
  const asked: { repository: unknown; names: string[]; keep: unknown; orders: number }[] = [];
  const onAnswer = (message: unknown) => {
    const { request, response } = message as { request: IncomingMessage; response: ServerResponse };
    if (request.url !== "/runtime-tools/github/credentials" || !request.headers["x-paperclip-github-capability"] || response.statusCode !== 200) return;
    asked.push({ repository: request.headers["x-paperclip-github-repository"], names: Object.keys(request.headers).sort(), keep: response.getHeader("x-paperclip-github-keep"), orders });
  };

  /** The orders to forget that the server sent for themselves, each counted once it was carried out in the box. Whatever starts in a box, and
   * the end of a bridge, give one along the way. */
  let orders = 0;
  /** Every command for GitHub that the server ran in a box, but for its look for questions. */
  const commands: string[] = [];
  const isOrder = (command: string) => /for gateway in[^]*\ndone$/.test(command);
  const onCommand = (message: unknown) => {
    const { process: child } = message as { process: ChildProcess };
    process.nextTick(() => {
      const command = child.spawnargs?.at(-1) ?? "";
      if (child.spawnfile !== "nsenter") return;
      if (isOrder(command) || command.includes("/paperclip-runner/github/") && !command.includes("basename")) commands.push(command);
      if (isOrder(command)) child.once("close", () => { orders += 1; });
    });
  };

  async function begin(setting: "true" | undefined, options: Parameters<typeof refusingSandboxTask>[1] = {}) {
    asked.length = commands.length = orders = 0;
    proxied.clear();
    vi.stubEnv(SETTING, setting);
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", "400");
    t = await refusingSandboxTask(fixture, options);
    // The cases share a company. What an earlier one connected is switched off.
    await t.db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.companyId, t.companyId));
    github = await gitHubStandIn(dirname(t.controller));
    vi.stubGlobal("fetch", fetchFromGitHubStandIn(github.url));
    vi.stubEnv("SERVER_PROCESS_GITHUB", github.url);
    subscribe("http.server.response.finish", onAnswer);
    subscribe("child_process", onCommand);
  }
  afterEach(async () => {
    unsubscribe("http.server.response.finish", onAnswer);
    unsubscribe("child_process", onCommand);
    await t?.close();
    await github?.close();
    vi.unstubAllGlobals();
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
  });

  const connect = (kind: "agent" | "organization" | "user", person?: string, options?: Parameters<typeof connectGitHub>[5]) => connectGitHub(t, github, [APP, OTHER], kind, person, options);

  /** What a server's own clock does. After a stopped run the next one waits for it. */
  const clock = async () => {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepPendingCleanupLeases();
    await t.heartbeat.resumeQueuedRuns();
  };
  /** A cancelled run's execution goes on while its Runner lives. The server's own clock ends it. */
  async function isOver(ended: Promise<unknown>) {
    let over = false;
    void ended.finally(() => { over = true; }).catch(() => undefined);
    await expect.poll(async () => { await clock(); return over; }, { timeout: 180_000, interval: 1_000, message: "the run's execution is over" }).toBe(true);
  }
  /** A run of the task begins, and the model is at work in its turn until the answer is released. */
  async function start(words: string | null, context: Record<string, unknown> = {}, wakeup?: Parameters<Task["say"]>[2]) {
    const turns = (await t.turns()).length, stoppedBefore = (await t.runs()).at(-1)?.status === "cancelled";
    await t.hold("answer");
    // Another server says that it has taken a wake only when the run is over.
    const said = words ? t.say(words, context, wakeup) : undefined;
    const ended = !words ? t.wake() : wakeup ? said!.then(() => t.runs()) : said!.then(() => t.drain());
    ended.catch(() => undefined);
    await expect.poll(async () => {
      if (stoppedBefore) await clock();
      return (await t.turns()).length;
    }, { timeout: 120_000, message: "the model's turn" }).toBe(turns + 1);
    const { pid } = [...t.boxes.values()].at(-1)!;
    if (!proxied.has(pid)) {
      const proxy = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(pid), "--", process.execPath, github.proxy], { stdio: ["ignore", "pipe", "inherit"] });
      await new Promise((resolve, reject) => { proxy.stdout.once("data", resolve); proxy.once("exit", reject); });
      proxied.add(pid);
    }
    asked.length = 0;
    return { ended };
  }
  /** One run of the task. The model does `work` in its turn, and then ends it. */
  async function run(words: string | null, work: () => Promise<void>, context: Record<string, unknown> = {}) {
    const { ended } = await start(words, context);
    try {
      await work();
    } finally { await t.release("answer"); }
    const last = (await ended).at(-1)!;
    expect(last, last.error ?? "").toMatchObject({ status: "succeeded" });
    return last;
  }
  const gh = (repository = APP) => `gh api repos/${repository} --jq .full_name`;
  const git = (repository = APP) => `git ls-remote https://github.com/${repository}`;
  /** The model runs these commands, one after the other, until one fails. */
  const shell = (...commands: string[]) => t.shell(["set -e", `export HTTPS_PROXY=http://127.0.0.1:${GITHUB_PROXY_PORT} SSL_CERT_FILE='${github.ca}' GIT_SSL_CAINFO='${github.ca}'`, ...commands].join("\n"));
  const times = (count: number, ...commands: string[]) => Array.from({ length: count }, () => commands).flat();
  const HEAD = `${"a".repeat(40)}\tHEAD`;
  const lines = (stdout: string) => stdout.trim().split("\n");

  /** Somebody of the company writes on the task while its turn runs, and the model gets the words. */
  async function writes(person: string, body: string) {
    const before = (await t.steers()).length;
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await expect.poll(async () => (await t.steers()).slice(before).filter(({ text }) => text!.includes(body)).length, { timeout: 30_000 }).toBe(1);
    // From now on the run works for them.
    await expect.poll(async () => (await t.runs()).at(-1)!.responsibleUserId, { timeout: 30_000 }).toBe(person);
  }
  async function colleague() {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Ben", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    return id;
  }

  /** The pages that the task's owner uses. */
  const pages = () => routeApp(t.db, { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true,
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never, toolAccessRoutes, db => agentRoutes(db));
  /** A person lets the company's agents use a connection, on its page. */
  async function letsAgentsUse(connectionId: string) {
    const saved = await request(pages()).put(`/api/tool-connections/${connectionId}/installs`).send({ installs: [{ targetType: "company", targetId: t.companyId }] });
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
  }

  /** Another agent, with a task of its own. The provider hands it the box of the first one. */
  async function anotherAgent(changes: Partial<typeof agents.$inferInsert> = {}) {
    const agentId = randomUUID(), issueId = randomUUID();
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    await t.db.insert(agents).values({ ...agent!, id: agentId, name: "Another", ...changes });
    await t.db.insert(issues).values({ id: issueId, companyId: t.companyId, title: "Check the other ledger", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: t.owner, createdByUserId: t.owner, executionWorkspaceId: null, projectId: issue!.projectId });
    t.workOn(issueId);
    [t.provider.handsOut] = t.boxes.keys();
    const wakeup: Parameters<Task["say"]>[2] = (_agent, wake) => t.heartbeat.wakeup(agentId, wake).then(() => t.drain());
    return { agentId, wakeup };
  }

  /** Behind the launchers: what the gateway of this run's session says to a command that names `run`, or 0 for no answer. */
  const askAs = (broker: { url: string; token: string }, run: string, say = "answer.status") => `node -e '
    fetch("${broker.url}/runtime-tools/github/credentials", { method: "POST", signal: AbortSignal.timeout(5000), body: JSON.stringify({ repository: "${APP}" }),
      headers: { authorization: "Bearer ${broker.token}", "x-paperclip-github-capability": "${broker.token}", "content-type": "application/json",
        "x-paperclip-github-repository": "${APP}", "x-paperclip-github-run": "${run}" } }).then(answer => ${say}).then(console.log, () => console.log(0))'`;
  /** Somebody in the newest box who belongs to no run says this script. */
  const shellInBox = (script: string) => promisify(execFile)("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String([...t.boxes.values()].at(-1)!.pid), "--", "sh", "-c", script]).then(({ stdout }) => stdout);
  /** The newest box's files of such a name, as the host knows them. */
  async function filesInBox(name: RegExp) {
    const files = [...t.boxes.values()].at(-1)!.outside("/box");
    return (await readdir(files, { recursive: true })).filter(path => name.test(basename(path))).map(path => join(files, path));
  }
  const broker = async () => JSON.parse(await readFile((await filesInBox(/^broker\.json$/))[0]!, "utf8")) as { url: string; token: string };
  /** A process that the model leaves behind in the box. On `go` it runs one more command, and says what came of it. */
  async function leaveBehind(...commands: string[]) {
    const at = (name: string) => join(dirname(t.controller), `left-behind.${name}`);
    for (const name of ["go", "said"]) await rm(at(name), { force: true });
    await writeFile(at("sh"), `until [ -e '${at("go")}' ]; do sleep 0.1; done\n{ ${commands.join("; ")}; } > '${at("saying")}' 2>/dev/null\nmv '${at("saying")}' '${at("said")}'\n`);
    const said = await shell(`setsid nohup bash '${at("sh")}' > /dev/null 2>&1 &`);
    expect(said, said.stderr).toMatchObject({ code: 0 });
    return async () => {
      await writeFile(at("go"), "");
      return vi.waitFor(() => readFile(at("said"), "utf8"), { timeout: 60_000, interval: 50 }).then(lines);
    };
  }
  const leftOver = `timeout 15 ${gh()} || echo refused`;

  /** Where these words lie: a file of the box or the server, a table of the database, or an object in the storage, which has
   * the saves and the runs' logs. */
  async function whereIs(words: string[]) {
    const found: string[] = [], root = dirname(t.controller);
    for (const entry of await readdir(root, { recursive: true, withFileTypes: true })) {
      if (!entry.isFile()) continue;
      const path = join(entry.parentPath, entry.name), text = await readFile(path).catch(() => null);
      if (text && words.some(word => text.includes(word))) found.push(path);
    }
    const tables = await t.db.execute(sql`select format('%I.%I', schemaname, tablename) as name from pg_tables where schemaname not in ('pg_catalog', 'information_schema')`) as unknown as { name: string }[];
    expect(tables.length).toBeGreaterThan(50);
    for (const { name } of tables) for (const word of words) {
      const rows = await t.db.execute(sql`select 1 from ${sql.raw(name)} as r where position(${word} in r::text) > 0 limit 1`) as unknown as unknown[];
      if (rows.length) found.push(name);
    }
    const storage = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/maintenance-test/`;
    const keys = [...(await (await fetch(`${storage}?list-type=2`)).text()).matchAll(/<Key>(.*?)<\/Key>/g)].map(([, key]) => key!);
    for (const key of keys) {
      const raw = Buffer.from(await (await fetch(storage + encodeURIComponent(key))).arrayBuffer());
      const packed = ({ "1f8b": gunzipSync, "28b5": zstdDecompressSync } as Record<string, ((bytes: Buffer) => Buffer) | undefined>)[raw.subarray(0, 2).toString("hex")];
      if (words.some(word => (packed?.(raw) ?? raw).includes(word))) found.push(`object ${key}`);
    }
    return found;
  }

  boxIt("is asked for once in a run for each repository, and again in the next run, which gets nothing when it may not have GitHub", async () => {
    await begin("true");
    await connect("agent");
    const first = await run(null, async () => {
      const said = await shell(...times(10, gh(), git()));
      expect(said, said.stderr).toMatchObject({ code: 0 });
      expect(lines(said.stdout)).toEqual(times(10, APP, HEAD));
      expect(asked.map(({ repository }) => repository)).toEqual([APP]);
      expect(String(asked[0]!.keep).split(" ")[1], "for ten minutes of its hour").toBe(String(10 * MINUTE));
      const other = await shell(...times(3, gh(OTHER), git(OTHER)), gh());
      expect(lines(other.stdout), other.stderr).toEqual([...times(3, OTHER, HEAD), APP]);
      expect(asked.map(({ repository }) => repository)).toEqual([APP, OTHER]);
      // The run's name is for the box alone. What reaches the server is what reached it before.
      expect(asked[0]!.names.filter(name => name.startsWith("x-paperclip-github"))).toEqual(["x-paperclip-github-capability", "x-paperclip-github-repository"]);
      // A command that can't tell its run for sure asks, each time.
      const unsure = await shell("unset PAPERCLIP_RUN_ID_FILE", ...times(2, gh()));
      expect(lines(unsure.stdout), unsure.stderr).toEqual([APP, APP]);
      expect(asked).toHaveLength(4);
    });
    const second = await run("Check April too.", async () => {
      const said = await shell(...times(3, gh(), git()));
      expect(lines(said.stdout), said.stderr).toEqual(times(3, APP, HEAD));
      expect(asked.map(({ repository }) => repository)).toEqual([APP]);
    });
    // A stranger's words: from here on the task's runs may read, and get no sign-in.
    await t.db.update(issues).set({ sourceTrust: { preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" } as never }).where(eq(issues.id, t.issueId));
    const uses = github.uses.length;
    const third = await run("Check May too.", async () => {
      const said = await shell(`${gh()} || echo refused`, `${git()} || echo refused`);
      expect(lines(said.stdout)).toEqual(["refused", "refused"]);
      expect(said.stderr).toContain("GitHub access unavailable");
      expect(asked.map(({ keep }) => keep)).toEqual([undefined, undefined]);
      expect(github.uses).toHaveLength(uses);
    });
    expect([second.nativeSessionId, third.nativeSessionId], "one session").toEqual([first.nativeSessionId, first.nativeSessionId]);
    expect(t.boxes.size).toBe(1);
    expect(github.signIns).not.toEqual([]);
    expect(await whereIs(github.signIns.map(({ token }) => token))).toEqual([]);
    const known = await whereIs([first.id, third.id]);
    expect(known, "the search finds what is there").toContain("public.heartbeat_runs");
    for (const place of [join(dirname(t.controller), "b0"), "object "]) expect(known.filter(found => found.startsWith(place)), place).not.toEqual([]);
  }, 400_000);

  boxIt("is renewed five minutes before GitHub ends it, here after 60 seconds, and `gh` and `git` go on across it", async () => {
    await begin("true");
    await connect("agent");
    github.lives.push(6 * MINUTE);
    await run(null, async () => {
      const signIn = `$(gh api repos/${APP} --jq .sign_in)`;
      const said = await shell(`first=${signIn}`, `until [ "${signIn}" != "$first" ]; do ${git()}; done`, git(), gh());
      expect(Date.now(), "within the first sign-in's own time").toBeLessThan(github.signIns[0]!.endsAt);
      expect(said, said.stderr).toMatchObject({ code: 0 });
      expect(said.stderr).toBe("");
      // The second sign-in was asked for once. The box counts the first one's time from before its question, so in the last
      // moment of that time a command or two may have asked for it again.
      const minutes = asked.map(({ keep }) => Number(String(keep).split(" ")[1]) / MINUTE);
      expect(minutes.filter(left => left > 9)).toHaveLength(1);
      expect(asked.length).toBeLessThan(github.uses.length);
      // Every command got its answer: with the first sign-in until its time was over, and with the second from then on.
      const renewed = github.uses.indexOf(2);
      expect(github.uses).toEqual(github.uses.map((_, command) => command < renewed ? 1 : 2));
      expect(github.uses.length - renewed).toBeGreaterThanOrEqual(3);
    });
  }, 300_000);

  /** The clock of the box, which the test moves on to so many minutes after the start: the bridge's process there reads it. */
  async function boxClock() {
    const time = join(dirname(t.controller), "time"), at = (minutes: number) => writeFile(time, String(minutes * MINUTE));
    await at(0);
    await writeFile(`${time}.cjs`, `const { readFileSync } = require("node:fs"), now = Date.now;\nDate.now = () => now() + Number(readFileSync('${time}', "utf8"));\n`);
    t.provider.beforeOrder = async (order) => {
      if (order.args?.some(arg => /nohup .*paperclip-bridge-server/.test(arg))) order.env = { ...order.env, NODE_OPTIONS: `--require=${time}.cjs` };
    };
    return at;
  }
  /** `gh` and `git` both work, and the server was asked so many times in this run. */
  async function twoCommands(questions: number) {
    const said = await shell(gh(), git());
    expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD]);
    expect(asked).toHaveLength(questions);
  }

  boxIt("is asked for again ten minutes after it was fetched, however often it was used, while the App's token is the same", async () => {
    await begin("true");
    await connect("agent");
    const at = await boxClock();
    await run(null, async () => {
      await twoCommands(1);
      for (const minute of [4, 8]) {
        await at(minute);
        await twoCommands(1);
      }
      await at(10);
      await twoCommands(2);
      await at(18);
      await twoCommands(2);
      await at(20);
      await twoCommands(3);
      expect(github.signIns, "the App's token has most of its hour left").toHaveLength(1);
    });
  }, 300_000);

  boxIt("is handed out no more in the 11th minute when the agent's access is taken away in the 9th, and no order says so", async () => {
    await begin("true");
    const { grantId } = await connect("agent"), at = await boxClock();
    await run(null, async () => {
      await twoCommands(1);
      await at(8);
      // As when it is done on another server: no word of it reaches this one's session.
      await t.db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.id, grantId));
      await twoCommands(1);
      const uses = github.uses.length;
      await at(10);
      const said = await shell(`${gh()} || echo refused`, `${git()} || echo refused`, askAs(await broker(), (await t.runs()).at(-1)!.id, "answer.text()"));
      expect(lines(said.stdout).slice(0, 2), said.stderr).toEqual(["refused", "refused"]);
      expect(lines(said.stdout)[2]).toContain("unavailable");
      expect(said.stdout).not.toContain(github.signIns[0]!.token);
      expect(github.uses).toHaveLength(uses);
      expect(orders).toBe(0);
    });
  }, 300_000);

  boxIt("is gone once the run is over: a command left behind gets nothing, and neither does a second agent in the box that names that run", async () => {
    await begin("true");
    await connect("agent");
    let goOn!: () => Promise<string[]>, first!: Awaited<ReturnType<typeof broker>>;
    const { id } = await run(null, async () => {
      first = await broker();
      const [{ id }] = await t.runs();
      const said = await shell(gh(), git(), askAs(first, id));
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD, "200"]);
      expect(asked).toHaveLength(1);
      goOn = await leaveBehind(leftOver);
    });
    expect(orders, "before the run was over").toBe(1);
    const uses = github.uses.length;
    expect(await goOn()).toEqual(["refused"]);
    // The session is closed when nothing more comes. Then another agent, with a task of its own and no GitHub, gets the same box
    // from the provider. Before that close the server starts nobody else there.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const { wakeup } = await anotherAgent();
    const { ended } = await start("Check the other ledger.", {}, wakeup);
    try {
      const said = await shell(askAs(first, id), `export PAPERCLIP_RUN_ID_FILE='${join(dirname(t.controller), "first-run")}'`, `echo ${id} > "$PAPERCLIP_RUN_ID_FILE"`, leftOver);
      expect(lines(said.stdout), said.stderr).not.toContain("200");
      expect(lines(said.stdout).at(-1)).toBe("refused");
    } finally { await t.release("answer"); await ended; }
    expect(t.boxes.size).toBe(1);
    expect(github.uses).toHaveLength(uses);
  }, 400_000);

  boxIt("is gone once a person's Stop has ended the turn: the run ends as any other, and its session goes on without it", async () => {
    await begin("true");
    await connect("agent");
    await t.endlessTurns(true);
    await t.answersStop();
    const { ended } = await start(null), { id, nativeSessionId } = (await t.runs()).at(-1)!, first = await broker();
    await t.release("answer");
    const said = await shell(...times(3, gh()));
    expect(lines(said.stdout), said.stderr).toEqual([APP, APP, APP]);
    expect(asked).toHaveLength(1);
    const goOn = await leaveBehind(leftOver, askAs(first, id)), uses = github.uses.length;
    await request(pages()).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);
    await ended;
    expect(orders, "before the run was over").toBe(1);
    const left = await goOn();
    expect(left[0]).toBe("refused");
    expect(left[1]).not.toBe("200");
    expect(github.uses).toHaveLength(uses);
    await t.endlessTurns(false);
    const next = await run("Check April too.", async () => {
      expect(await broker(), "the same bridge").toEqual(first);
      const again = await shell(...times(2, gh()));
      expect(lines(again.stdout), again.stderr).toEqual([APP, APP]);
      expect(asked).toHaveLength(1);
    });
    expect(next.nativeSessionId).toBe(nativeSessionId);
  }, 300_000);

  boxIt("is gone once the run is over when the session ends with it, also while the bridge's own process lives on", async () => {
    await begin("true");
    await connect("agent");
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, lifecycleMode: "per_turn" } }).where(eq(agents.id, t.agentId));
    const { ended } = await start(null), first = await broker(), { id } = (await t.runs()).at(-1)!;
    const said = await shell(gh(), gh(), askAs(first, id));
    expect(lines(said.stdout), said.stderr).toEqual([APP, APP, "200"]);
    expect(asked).toHaveLength(1);
    const goOn = await leaveBehind(askAs(first, id));
    for (const box of t.boxes.values()) box.halt = () => {};
    // The files with the process's number are gone before the command that ends it arrives. A look at a folder that is just being deleted can fail.
    t.provider.beforeOrder = async ({ args }) => {
      if (args?.some(arg => arg.includes('kill "$pid"'))) for (const file of await filesInBox(/^server.*\.pid$/).catch(() => [])) await rm(file, { force: true });
    };
    await t.release("answer");
    expect((await ended).at(-1)).toMatchObject({ status: "succeeded" });
    expect(await goOn()).not.toEqual(["200"]);
  }, 300_000);

  boxIt("is gone as soon as a run is cancelled, with the command that ends its bridge and no order of its own, while the model still hangs", async () => {
    await begin("true");
    await connect("agent");
    await t.endlessTurns(true);
    const { ended } = await start(null), first = await broker(), { id } = (await t.runs()).at(-1)!;
    await t.release("answer");
    const said = await shell(gh(), gh(), askAs(first, id));
    expect(lines(said.stdout), said.stderr).toEqual([APP, APP, "200"]);
    expect(asked).toHaveLength(1);
    // The box stays up, so only the end of the bridge can take the sign-in away. The model does not answer the Stop, and the run's execution waits for it.
    const box = [...t.boxes.values()].at(-1)!, halt = box.halt;
    box.halt = () => {};
    let over = false;
    void ended.finally(() => { over = true; }).catch(() => undefined);
    const before = commands.length, cancelled = t.heartbeat.cancelRun(id, "Stopped by a person");
    await expect.poll(() => shellInBox(askAs(first, id)).then(lines), { timeout: 30_000, interval: 100 }).not.toEqual(["200"]);
    expect(over, "the run's execution is over").toBe(false);
    const sent = commands.slice(before);
    expect(sent.filter(command => command.includes("for gateway in")), "one command, which ends the bridge").toEqual([expect.stringContaining('kill "$pid"')]);
    expect(orders).toBe(0);
    await cancelled;
    box.halt = halt;
    await isOver(ended);
    expect((await t.runs()).at(-1)).toMatchObject({ id, status: "cancelled" });
    expect(orders, "and none when it is").toBe(0);
  }, 300_000);

  /** The provider's stop is undone, and the end of the bridge never arrives: the box goes on after the run, with all that lives in it. */
  function boxGoesOn() {
    for (const box of t.boxes.values()) box.halt = () => {};
    t.provider.loseCommand = args => args.some(arg => arg.includes('kill "$pid"'));
  }

  /** A process in the box that goes on asking for the stopped run's sign-in, and says each time whether a Runner of a later run lived before it
   * asked, and what it got. */
  async function keepsAsking(broker: { url: string; token: string }, run: string) {
    const at = (name: string) => join(dirname(t.controller), `watch.${name}`);
    await writeFile(at("cjs"), `const { appendFileSync, existsSync, readdirSync, readFileSync, readlinkSync } = require("node:fs");
const box = readlinkSync("/proc/self/ns/net");
// A Runner is known by all its words: the first run's lives on. The server asks the same program for its version before it starts one, and has it
// end what a Runner left behind ("reap-lineage").
const runners = () => readdirSync("/proc").flatMap(id => { try {
  const words = readFileSync("/proc/" + id + "/cmdline", "utf8");
  return /^\\d+$/.test(id) && readlinkSync("/proc/" + id + "/ns/net") === box && words.split("\\0")[0].endsWith("paperclip-runnerd") && !/--build-metadata|\\0reap-lineage\\0/.test(words) ? [words] : [];
} catch { return []; } });
const earlier = new Set(runners());
(async () => {
  while (!existsSync(${JSON.stringify(at("end"))})) {
    const later = runners().some(words => !earlier.has(words));
    const got = await fetch("${broker.url}/runtime-tools/github/credentials", { method: "POST", signal: AbortSignal.timeout(500), body: JSON.stringify({ repository: "${APP}" }),
      headers: { authorization: "Bearer ${broker.token}", "x-paperclip-github-capability": "${broker.token}", "content-type": "application/json",
        "x-paperclip-github-repository": "${APP}", "x-paperclip-github-run": "${run}" } }).then(answer => answer.status, () => 0);
    appendFileSync(${JSON.stringify(at("said"))}, (later ? "after " : "before ") + got + "\\n");
  }
})();
`);
    const { pid } = [...t.boxes.values()].at(-1)!;
    const watch = spawn("nsenter", ["--preserve-credentials", "--user", "--mount", "--net", "--target", String(pid), "--", process.execPath, at("cjs")], { stdio: "inherit" });
    const said = async () => lines(await readFile(at("said"), "utf8").catch(() => ""));
    const got = async (when: string) => new Set((await said()).filter(line => line.startsWith(when)).map(line => line.split(" ")[1]));
    await expect.poll(() => got("before"), { timeout: 30_000 }).toContain("200");
    return { got, end: async () => { await writeFile(at("end"), ""); await new Promise(resolve => watch.exitCode === null ? watch.once("close", resolve) : resolve(null)); } };
  }

  boxIt.each([
    ["the same server, with a revoked grant", { access: "revoked" }], ["another server, with a revoked grant", { access: "revoked", anotherServer: true }],
    ["another server, without a GitHub connection", { access: "gone", anotherServer: true }],
    ["the same server, for another agent to which the grant was passed on", { access: "passed on" }],
  ] as [string, { access: "revoked" | "gone" | "passed on"; anotherServer?: boolean }][])(
    "of a stopped run costs the box no order, and is forgotten before a Runner of the next run lives: on %s", async (_case, { access, anotherServer }) => {
    if (anotherServer) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    await begin("true");
    const { connectionId, grantId } = await connect("agent");
    await t.endlessTurns(true);
    await t.answersStop();
    // The other server dies once the run is stopped. What it knew of the box is gone with it.
    const other = anotherServer ? await t.otherServer() : undefined;
    const { ended } = await start(other ? "Check March." : null, {}, other?.wakeup), first = await broker();
    await t.release("answer");
    const { id } = (await t.runs()).at(-1)!, box = [...t.boxes.values()].at(-1)!;
    const said = await shell(...times(3, gh()));
    expect(lines(said.stdout), said.stderr).toEqual([APP, APP, APP]);
    if (!other) expect(asked).toHaveLength(1);
    t.provider.reopenRecordedFolder = true;
    boxGoesOn();
    await t.heartbeat.cancelRun(id, "Stopped by a person");
    if (other) other.child.kill("SIGKILL");
    else await isOver(ended);
    expect((await t.runs()).at(-1)).toMatchObject({ id, status: "cancelled" });
    expect(orders, "a command would undo the stop of the box").toBe(0);
    const watch = await keepsAsking(first, id);
    t.provider.loseCommand = undefined;
    await t.endlessTurns(false);
    // Meanwhile the agent's access is taken away, or the box goes to somebody else.
    if (access === "revoked") await t.db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.id, grantId));
    if (access === "gone") await t.db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
    // The box is free for somebody else once the server takes it for stopped. The first run's Runner is gone, its bridge's process is not.
    if (access === "passed on") {
      await expect.poll(async () => {
        await clock();
        return (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, id)))[0]?.cleanupStatus;
      }, { timeout: 120_000, interval: 1_000 }).toBe("success");
      box.crashRunner();
    }
    const another = access === "passed on" ? await anotherAgent() : undefined;
    if (another) await t.db.insert(connectionGrantDelegations).values({ companyId: t.companyId, grantId, agentId: another.agentId, createdByUserId: t.owner });
    const uses = github.uses.length, next = await start("Check April too.", {}, another?.wakeup);
    try {
      const after = await shell(askAs(first, id), `${gh()} || echo refused`, `${gh()} || echo refused`);
      expect(lines(after.stdout)[0], "the first run's bridge, for the first run").not.toBe("200");
      expect(lines(after.stdout).slice(1), after.stderr).toEqual(another ? [APP, APP] : ["refused", "refused"]);
      const [theirs] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, another?.agentId ?? t.agentId)).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
      expect(asked.map(({ keep }) => keep && String(keep).split(" ")[0]), "asked anew").toEqual(
        { revoked: [undefined, undefined], gone: [], "passed on": [theirs!.id] }[access]);
    } finally {
      await t.release("answer");
      await next.ended;
      await watch.end();
    }
    expect(await watch.got("after"), "since a Runner of the next run lives").not.toContain("200");
    expect((await watch.got("after")).size).toBeGreaterThan(0);
    expect([...t.boxes.values()], "one box").toEqual([box]);
    if (another) return;
    expect(github.uses).toHaveLength(uses);
    const servers = await t.db.select({ runId: nativeRunFinalizations.runId, pid: nativeRunFinalizations.controllerPid }).from(nativeRunFinalizations);
    expect((await t.runs()).map(run => servers.find(({ runId }) => runId === run.id)?.pid)).toEqual([other?.child.pid ?? process.pid, process.pid]);
  }, 400_000);

  boxIt("of a stopped run is forgotten when an HTTP/2 bridge starts in the box, for an agent that has no Runner", async () => {
    await begin("true", { duplexChannel: true });
    await connect("agent");
    await t.endlessTurns(true);
    await t.answersStop();
    const { ended } = await start(null), first = await broker(), { id } = (await t.runs()).at(-1)!, box = [...t.boxes.values()].at(-1)!;
    await t.release("answer");
    const said = await shell(gh(), gh(), askAs(first, id));
    expect(lines(said.stdout), said.stderr).toEqual([APP, APP, "200"]);
    expect(asked).toHaveLength(1);
    boxGoesOn();
    await t.heartbeat.cancelRun(id, "Stopped by a person");
    await isOver(ended);
    t.provider.loseCommand = undefined;
    // The box is free for somebody else once the server takes it for stopped.
    await expect.poll(async () => {
      await clock();
      return (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, id)))[0]?.cleanupStatus;
    }, { timeout: 120_000, interval: 1_000 }).toBe("success");
    box.crashRunner();
    expect(orders).toBe(0);
    // The other agent's program runs without a Runner. All it does is to ask the first run's bridge, in the first run's name, before its start and in it.
    const program = join(dirname(t.controller), "other-agent"), answers = `${program}.said`;
    await writeFile(program, `#!/bin/sh\n{ echo "$PAPERCLIP_API_BRIDGE_MODE"; ${askAs(first, id)}; } > '${answers}'\n`, { mode: 0o755 });
    expect(lines((await shellInBox(askAs(first, id))))).toEqual(["200"]);
    // An agent without a Runner has a key of its own for the server.
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    await instanceSettingsService(t.db).updateExperimental({ enableSandboxDuplexBridge: true });
    const { wakeup } = await anotherAgent({ adapterType: "gemini_local", adapterConfig: { command: program, engine: "cli" } });
    await t.say("Check the other ledger.", {}, wakeup);
    expect(lines(await readFile(answers, "utf8"))[0], "its bridge").toBe("http2_v1");
    expect(lines(await readFile(answers, "utf8"))[1], "the first run's sign-in").not.toBe("200");
    expect([...t.boxes.values()], "one box").toEqual([box]);
  }, 300_000);

  boxIt("does not go on into the next run when the box could not be told: that run gets a bridge of its own, and the old one has nothing left", async () => {
    await begin("true");
    await connect("agent");
    let first!: Awaited<ReturnType<typeof broker>>;
    const { id } = await run(null, async () => {
      first = await broker();
      const said = await shell(gh(), gh());
      expect(lines(said.stdout), said.stderr).toEqual([APP, APP]);
      expect(asked).toHaveLength(1);
      t.provider.needs = command => isOrder(command) ? Infinity : 0;
    });
    t.provider.needs = undefined;
    await run("Check April too.", async () => {
      expect(await broker()).not.toEqual(first);
      const said = await shell(askAs(first, id), gh(), gh());
      expect(lines(said.stdout).slice(1), said.stderr).toEqual([APP, APP]);
      expect(lines(said.stdout)[0]).not.toBe("200");
      expect(asked).toHaveLength(1);
    });
  }, 300_000);

  boxIt("is asked for again by the next command when a person's own account becomes the answer during the run", async () => {
    await begin("true");
    await connect("organization");
    const person = await connect("user", t.owner, { installed: false });
    await run(null, async () => {
      const before = await shell(gh(), git(), gh());
      expect(lines(before.stdout), before.stderr).toEqual([APP, HEAD, APP]);
      expect(asked).toHaveLength(1);
      const uses = github.uses.length;
      await letsAgentsUse(person.connectionId);
      await expect.poll(() => orders, { timeout: 10_000 }).toBe(1);
      // This account can't sign in, and the shared App's sign-in is not given in its place.
      const after = await shell(...times(2, `${gh()} || echo refused`));
      expect(lines(after.stdout), after.stderr).toEqual(["refused", "refused"]);
      expect(asked.map(({ keep }) => typeof keep)).toEqual(["string", "undefined", "undefined"]);
      expect(github.uses).toHaveLength(uses);
    });
  }, 300_000);

  boxIt("keeps a person's sign-in back while the box still has to forget the App's: until the order arrives, and after one that did not", async () => {
    await begin("true");
    await connect("organization");
    const person = await connect("user", t.owner, { installed: false, token: `gho_${randomUUID().replaceAll("-", "")}` }), theirs = github.signIns.length;
    await run(null, async () => {
      const before = await shell(gh(), git(), gh());
      expect(lines(before.stdout), before.stderr).toEqual([APP, HEAD, APP]);
      expect(asked).toHaveLength(1);
      expect(github.uses).not.toContain(theirs);
      // An order takes its time, and at first it is lost on its way.
      let tried = 0, arrives = false;
      t.provider.needs = async command => {
        if (!isOrder(command)) return 0;
        tried += 1;
        await new Promise(resolve => setTimeout(resolve, 2_000)); // test-budget:allow-sleep: the time a box needs for a command; an answer that did not wait for it would come first.
        return arrives ? 0 : Infinity;
      };
      await letsAgentsUse(person.connectionId);
      // Another repository is a new question for the server, and the person's account is its answer.
      const kept = await shell(`timeout 6 ${gh(OTHER)} || echo refused`);
      expect(lines(kept.stdout)).toEqual(["refused"]);
      expect(tried, "the change of the connection, and the command's own").toBeGreaterThan(1);
      expect(github.uses).not.toContain(theirs);
      expect(asked).toHaveLength(1);
      arrives = true;
      github.uses.length = 0;
      const after = await shell(gh(OTHER), gh(), git());
      expect(lines(after.stdout), after.stderr).toEqual([OTHER, APP, HEAD]);
      expect(new Set(github.uses)).toEqual(new Set([theirs]));
      expect(asked.length).toBeGreaterThan(3);
      expect(new Set(asked.slice(1).map(({ orders }) => orders)), "after the one order that arrived").toEqual(new Set([1]));
    });
  }, 300_000);

  boxIt("stays through messages into the running turn, whoever writes, while nobody has a GitHub account: no command to the box", async () => {
    await begin("true");
    await connect("organization");
    const ben = await colleague();
    await run(null, async () => {
      const twoCommands = async () => {
        const said = await shell(gh(), git());
        expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD]);
        expect(asked).toHaveLength(1);
      };
      await twoCommands();
      const before = commands.length;
      expect(before, "the bridge's start and its answer").toBeGreaterThan(1);
      for (const person of [t.owner, ben]) {
        await writes(person, `And ${person}, please.`);
        await twoCommands();
      }
      expect(commands.slice(before)).toEqual([]);
    });
  }, 300_000);

  boxIt("is never given to a run that somebody with a GitHub account of their own writes to: the next command gets theirs", async () => {
    await begin("true");
    await connect("organization");
    const ben = await colleague();
    const account = await connect("user", ben, { token: `gho_${randomUUID().replaceAll("-", "")}` });
    const bens = github.signIns.length;
    await run(null, async () => {
      const said = await shell(gh(), git());
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD]);
      expect(github.uses, "the shared App's").not.toContain(bens);
      github.uses.length = 0;
      await writes(ben, "And April, please.");
      const after = await shell(gh(), git());
      expect(lines(after.stdout), after.stderr).toEqual([APP, HEAD]);
      expect(new Set(github.uses)).toEqual(new Set([bens]));
      expect(asked.map(({ keep }) => keep)).toEqual([undefined, undefined, undefined, undefined]);
    });
    // Without the account nothing stands in the way any more.
    await t.db.delete(connectionGrants).where(eq(connectionGrants.id, account.grantId));
    await run("Check May too.", async () => {
      const said = await shell(gh(), git());
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD]);
      expect(asked).toHaveLength(1);
    });
  }, 300_000);

  boxIt("goes on under the App's own name when nobody tells the server that a person connected, in commits too, until the person's sign-in is first given out", async () => {
    await begin("true");
    await connect("organization");
    await run(null, async () => {
      const checkout = join(dirname(t.controller), "checkout");
      /** A commit in a checkout of the first repository, and who made it. */
      const commit = [`git -C '${checkout}' commit -q --allow-empty -m Ledger`, `git -C '${checkout}' log -1 --format='%an|%ae|%cn'`];
      const APPS = "example-app[bot]|7+example-app[bot]@users.noreply.github.com|example-app[bot]", THEIRS = "ben|42+ben@users.noreply.github.com|ben";
      const before = await shell(`git init -q '${checkout}'`, `git -C '${checkout}' remote add origin https://github.com/${APP}`, gh(), ...commit);
      expect(lines(before.stdout), before.stderr).toEqual([APP, APPS]);
      expect(asked).toHaveLength(1);
      // The account is there, and no word of it reached the server's session.
      await connect("user", t.owner, { token: `gho_${randomUUID().replaceAll("-", "")}` });
      const theirs = github.signIns.length;
      const meanwhile = await shell(...commit, gh(), git());
      expect(lines(meanwhile.stdout), meanwhile.stderr).toEqual([APPS, APP, HEAD]);
      expect(asked).toHaveLength(1);
      expect(github.uses).not.toContain(theirs);
      // Another repository is a new question, and its answer is theirs. From then on everything is.
      github.uses.length = 0;
      const after = await shell(gh(OTHER), ...commit, gh(), git());
      expect(lines(after.stdout), after.stderr).toEqual([OTHER, THEIRS, APP, HEAD]);
      expect(orders).toBe(1);
      expect(new Set(github.uses)).toEqual(new Set([theirs]));
    });
  }, 300_000);

  boxIt("is asked for by each command where a person's sign-in could be the answer, or the shared App has a list of people", async () => {
    await begin("true");
    const shared = await connect("organization");
    const threeCommands = async (questions: number) => {
      const said = await shell(gh(), git(), gh());
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD, APP]);
      expect(asked).toHaveLength(questions);
    };
    await run(null, () => threeCommands(1));
    // Somebody else's account, which can't answer for this run's person. A message from its owner makes it the answer.
    const person = await connect("user", randomUUID());
    await run("Check April too.", () => threeCommands(3));
    await t.db.delete(connectionGrants).where(eq(connectionGrants.id, person.grantId));
    await t.db.insert(connectionGrantMembers).values({ companyId: t.companyId, grantId: shared.grantId, subjectType: "user", subjectId: t.owner });
    await run("Check May too.", () => threeCommands(3));
  }, 400_000);

  boxIt("is asked for by each command unless it ends by itself within eight hours, and is the App's sign-in alone", async () => {
    await begin("true");
    const own = (app: { connectionId: string }) => t.db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, app.connectionId));
    const threeCommands = async (questions: number) => {
      const said = await shell(gh(), git(), gh());
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD, APP]);
      expect(asked).toHaveLength(questions);
    };
    const app = await connect("agent");
    await run(null, async () => {
      await threeCommands(1);
      const { url, token } = await broker(), { id } = (await t.runs()).at(-1)!;
      const kept = JSON.parse((await shell(askAs({ url, token }, id, "answer.text()"))).stdout) as { env: Record<string, string> };
      expect(asked, "from the box's memory").toHaveLength(1);
      expect(new Set(Object.values(kept.env).filter(value => /ghs_|gho_|ghu_|ghr_|PRIVATE KEY/.test(value)))).toEqual(new Set([github.signIns[0]!.token]));
      expect(JSON.stringify(kept)).not.toMatch(/refresh|PRIVATE KEY/i);
    });
    await own(app);
    github.lives.push(9 * 60 * MINUTE);
    const long = await connect("agent");
    await run("Check April too.", () => threeCommands(3));
    await own(long);
    // The agent's own account, not an App: its sign-in names no end.
    await connect("agent", undefined, { token: `gho_${randomUUID().replaceAll("-", "")}` });
    await run("Check May too.", () => threeCommands(3));
  }, 400_000);

  boxIt("is asked for by each command while the setting is off", async () => {
    await begin(undefined);
    await connect("agent");
    const commands = async () => {
      const said = await shell(gh(), git(), gh());
      expect(lines(said.stdout), said.stderr).toEqual([APP, HEAD, APP]);
      return asked.map(({ keep }) => typeof keep);
    };
    await run(null, async () => {
      expect(await commands()).toEqual(["undefined", "undefined", "undefined"]);
      expect(Object.keys(await broker())).toEqual(["url", "token"]);
    });
    vi.stubEnv(SETTING, "true");
    await run("Check April too.", async () => {
      expect(await commands(), "a session that began before the setting").toHaveLength(3);
    });
    await run("Check May too.", async () => {
      expect(await commands(), "a session that began with it").toEqual(["string"]);
    }, { refreshTools: true });
  }, 400_000);
});

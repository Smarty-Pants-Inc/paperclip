import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { companyMemberships, companySecretVersions, createDb, instanceUserRoles } from "@paperclipai/db";
import { enableRegisteredDatabaseWorkNotifications } from "@paperclipai/db/work-signals";
import { registerCrossProcessLiveEvents } from "../realtime/cross-process-live-events.js";
import { publishLiveEvent } from "../services/live-events.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// A person sees a secret that an agent proposes before it is saved, but never its value. A plain SHA-256 of a short value,
// or its length, gives the value away to whoever tries the likely ones. So nobody gets either: not in the list of
// proposals, and not in the company's history, on any way that hands the history out. Entries saved with the hash keep it
// in the database, and no read returns it.
// The real server runs as its own process on a real database; people sign in, and the agents ask from their own runs.

/** A process agent's run: it sends the request that the test has ready for it, with the run's own key, and reports the answer. */
const ERRAND = `(async () => {
  const errand = await (await fetch(process.env.ERRAND_SINK)).json();
  if (!errand) return;
  const answer = await fetch(process.env.PAPERCLIP_API_URL + "/api" + errand.path, {
    method: errand.method, headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
    ...(errand.body ? { body: JSON.stringify(errand.body) } : {}) });
  await fetch(process.env.ERRAND_SINK, { method: "POST", body: JSON.stringify({ status: answer.status, text: await answer.text() }) });
})();`;

type Answer = { status: number; text: string };
type Reader = "server admin" | "company admin" | "viewer" | "another agent";
const PEOPLE: Reader[] = ["server admin", "company admin", "viewer"];
const HASH_FIELD = "valueFingerprintSha256";

/** What of a proposed value an answer gives away: its hash, the first ten signs of it, or a field that holds hash or length. */
function givesAway(text: string, values: readonly string[]) {
  const hashes = values.map((value) => createHash("sha256").update(value).digest("hex"));
  return [...hashes, ...hashes.map((hash) => hash.slice(0, 10)), `"${HASH_FIELD}"`, '"valueLength"'].filter((part) => text.includes(part));
}

describe("the hash and the length of a secret that an agent proposes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let port: number;
  let server: ServerProcess;
  let companyId = "", taskId = "", proposerId = "", otherAgentId = "", profile = "";
  const cookies = {} as Record<Reader, string>;
  let nextErrand: { path: string; method: string; body?: unknown } | null = null;
  let report: (answer: Answer) => void = () => {};
  const sink = createHttpServer(async (req, res) => {
    if (req.method === "GET") {
      const errand = nextErrand;
      nextErrand = null;
      return res.end(JSON.stringify(errand));
    }
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    report(JSON.parse(text) as Answer);
  });

  const as = async (who: Reader, method: string, path: string, body?: unknown): Promise<Answer> => {
    if (who === "another agent") return fromRun(otherAgentId, method, path, body);
    const answer = await server.api(cookies[who], method, path, body);
    return { status: answer.status, text: typeof answer.body === "string" ? answer.body : JSON.stringify(answer.body) };
  };
  const ok = async (who: Reader, method: string, path: string, body?: unknown) => {
    const answer = await as(who, method, path, body);
    expect(answer.status, `${method} ${path}: ${answer.text}`).toBeLessThan(300);
    return JSON.parse(answer.text);
  };
  /** Starts a run of the agent and returns the server's answer to the one request it makes in it. */
  async function fromRun(agentId: string, method: string, path: string, body?: unknown) {
    const answered = new Promise<Answer>((resolve) => { report = resolve; });
    nextErrand = { method, path, body };
    await ok("server admin", "POST", `/agents/${agentId}/heartbeat/invoke`, {});
    return answered;
  }
  async function propose(value: string) {
    const answer = await fromRun(proposerId, "POST", "/agents/me/secret-proposals",
      { kind: "secret", name: `doors/${randomUUID().slice(0, 8)}`, value, justification: "The cleaning plan needs the door code." });
    expect(answer.status, answer.text).toBe(201);
    expect(givesAway(answer.text, [value]), "the proposing agent's own answer").toEqual([]);
    return JSON.parse(answer.text) as { id: string; proposedName: string };
  }

  const pluginRead = () => ({ companyId, params: { companyId, action: "secret.proposal.created" } });
  /** Every way that hands out the company's history or its proposals, and who may use it. */
  const ways = (): Array<{ way: string; path: string; method?: string; body?: unknown; refused?: Reader[] }> => {
    const company = `/companies/${companyId}`;
    // The audit list with who did what needs a right that no role brings along, except for the server's admin.
    const auditors: Reader[] = ["company admin", "viewer", "another agent"];
    return [
      { way: "the company's history", path: `${company}/activity?limit=500` },
      { way: "the history of proposals", path: `${company}/activity?entityType=company_secret_proposal` },
      { way: "a task's history", path: `/issues/${taskId}/activity` },
      { way: "a task's recent history", path: `/issues/${taskId}/activity?view=recent` },
      { way: "a task's opening read", path: `/issues/${taskId}/chat-bootstrap` },
      { way: "the opening read of several tasks", path: `${company}/issues/chat-bootstrap?ids=${taskId}` },
      { way: "a person's profile", path: `${company}/users/${profile}/profile` },
      { way: "the audit list", path: `${company}/audit/agent-actions?limit=200`, refused: auditors },
      { way: "the audit list of one person's agents", path: `${company}/audit/agent-actions?responsibleUserId=${profile}&limit=200`, refused: auditors },
      { way: "the audit list of all actors", path: `${company}/audit/agent-actions?actorScope=all&limit=200` },
      { way: "the audit list as a file", path: `${company}/audit/agent-actions.csv?actorScope=all`, refused: auditors },
      { way: "the history that plugins read", path: "/plugins/history-reader/actions/history", method: "POST",
        body: pluginRead(), refused: ["viewer"] },
      ...["pending", "approved", "rejected"].map((status) => (
        { way: `the ${status} proposals`, path: `${company}/secret-proposals?status=${status}`, refused: ["another agent"] as Reader[] })),
    ];
  };
  async function expectNobodyGets(values: readonly string[], when: string, readers: Reader[] = [...PEOPLE, "another agent"]) {
    for (const reader of readers) {
      for (const { way, path, method = "GET", body, refused } of ways()) {
        const answer = await as(reader, method, path, body);
        const label = `${when}: ${reader}, ${way}`;
        expect.soft(answer.status, `${label}: ${answer.text.slice(0, 300)}`).toBe(refused?.includes(reader) ? 403 : 200);
        expect.soft(givesAway(answer.text, values), label).toEqual([]);
      }
    }
  }
  const savedEntry = async (id: string) =>
    (await db.execute(sql`select to_jsonb(entry)::text as saved from activity_log entry where id = ${id}`))[0]!.saved as string;

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "secret-proposal-hash-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-secret-proposal-hash-");
    db = createDb(database.connectionString);
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    await new Promise<void>((resolve) => sink.listen(0, "127.0.0.1", resolve));
    const people = {} as Record<Reader, string>;
    for (const [index, who] of PEOPLE.entries()) {
      const person = await signUp(server, `person${index}`);
      people[who] = person.id;
      cookies[who] = person.cookie;
    }
    await db.insert(instanceUserRoles).values({ userId: people["server admin"], role: "instance_admin" });
    companyId = (await ok("server admin", "POST", "/companies", { name: "Cleaning" })).id;
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: people["company admin"], status: "active", membershipRole: "admin" },
      { companyId, principalType: "user", principalId: people.viewer, status: "active", membershipRole: "viewer" },
    ]);
    profile = people["server admin"];
    const agent = async (name: string) => (await ok("server admin", "POST", `/companies/${companyId}/agents`, {
      name, adapterType: "process", runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      adapterConfig: { command: process.execPath, args: ["-e", ERRAND], env: { ERRAND_SINK: `http://127.0.0.1:${(sink.address() as AddressInfo).port}/` } },
    })).id as string;
    proposerId = await agent("Planner");
    otherAgentId = await agent("Bookkeeper");
    taskId = (await ok("server admin", "POST", `/companies/${companyId}/issues`, { title: "Plan the cleaning", status: "backlog" })).id;

    const root = join(home, "history-reader");
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({
      name: "history-reader", version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
    }));
    await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify({
      id: "history-reader", apiVersion: 1, version: "1.0.0", displayName: "History", description: "Read the history",
      author: "Example", categories: ["automation"], capabilities: ["authorization.audit.read"], entrypoints: { worker: "./worker.js" },
    })};`);
    const sdk = new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url);
    await writeFile(join(root, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
      runWorker(definePlugin({ async setup(ctx) {
        ctx.actions.register("history", ({ companyId, action }) => ctx.authorization.audit.search({ companyId, action, limit: 100 }));
      } }), import.meta.url);
    `);
    expect((await ok("server admin", "POST", "/plugins/install", { packageName: root, isLocalPath: true })).status).toBe("ready");
  }, STARTUP_DEADLINE_MS + 120_000);

  afterAll(async () => {
    await server?.stop();
    sink.closeAllConnections();
    await new Promise<void>((resolve) => sink.close(() => resolve()));
    await db?.$client.end();
    await database?.cleanup();
    if (home) await removeTestHome(home);
  });

  it("reaches nobody after the proposal, after a yes and after a no, and the yes saves the value as before", async () => {
    const values = ["4711", "swordfish"];
    const accepted = await propose(values[0]!);
    const refused = await propose(values[1]!);
    await expectNobodyGets(values, "after the proposal");

    // The list still tells the one who decides all the rest.
    const listed = (await ok("company admin", "GET", `/companies/${companyId}/secret-proposals?status=pending`)) as Array<Record<string, any>>;
    expect(listed.find((row) => row.id === accepted.id)).toMatchObject({
      kind: "secret", status: "pending", proposedName: accepted.proposedName, justification: "The cleaning plan needs the door code.",
      proposedBy: { id: proposerId, name: "Planner" }, viewerCanApprove: true, approveBlockReason: null,
    });
    expect((await ok("viewer", "GET", `/companies/${companyId}/secret-proposals?status=pending`))[0]).toMatchObject({
      viewerCanApprove: false, approveBlockReason: "Company admin access required",
    });
    const barred = await as("viewer", "POST", `/companies/${companyId}/secret-proposals/${accepted.id}/approve`, {});
    expect(barred.status, barred.text).toBe(403);

    const yes = await as("company admin", "POST", `/companies/${companyId}/secret-proposals/${accepted.id}/approve`, {});
    expect(yes.status, yes.text).toBe(200);
    expect.soft(givesAway(yes.text, values), "the answer to the yes").toEqual([]);
    const { status, createdSecretId } = JSON.parse(yes.text);
    expect(status).toBe("approved");
    const [version] = await db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, createdSecretId));
    expect(version!.valueSha256, "the value saved is the one that was proposed").toBe(createHash("sha256").update(values[0]!).digest("hex"));
    await expectNobodyGets(values, "after a yes");

    const no = await as("company admin", "POST", `/companies/${companyId}/secret-proposals/${refused.id}/reject`, { reason: "Not needed." });
    expect(no.status, no.text).toBe(200);
    expect.soft(givesAway(no.text, values), "the answer to the no").toEqual([]);
    expect(JSON.parse(no.text)).toMatchObject({ status: "rejected", resolutionReason: "Not needed." });
    await expectNobodyGets(values, "after a no");

    // The history still names both proposals; the database holds neither hash nor length for a new entry.
    const history = (await ok("viewer", "GET", `/companies/${companyId}/activity?entityType=company_secret_proposal`)) as Array<Record<string, any>>;
    for (const { id } of [accepted, refused]) {
      const created = history.find((row) => row.action === "secret.proposal.created" && row.entityId === id)!;
      expect.soft(created.details).toEqual({ kind: "secret", issueId: null, targetAgentId: null, configPath: null });
      expect.soft(givesAway(await savedEntry(created.id), values), "the new entry in the database").toEqual([]);
    }
  }, 240_000);

  it("of an entry saved before stays in the database as it was, and no read returns it", async () => {
    const value = "0815", hash = createHash("sha256").update(value).digest("hex");
    const save = async (actor: { type: string; id: string }, action: string, entity: { type: string; id: string }, details: object) =>
      (await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, agent_id,
        responsible_user_id, details) values (${companyId}, ${actor.type}, ${actor.id}, ${action}, ${entity.type}, ${entity.id}, ${proposerId},
        ${profile}, ${JSON.stringify(details)}::jsonb) returning id`))[0]!.id as string;
    const kept = { kind: "secret", issueId: taskId, targetAgentId: null, configPath: null };
    // The entry as the server saved it, and the same field on a person's entry about a task: a task's history and a
    // person's profile show only such entries.
    const proposed = await save({ type: "agent", id: proposerId }, "secret.proposal.created",
      { type: "company_secret_proposal", id: randomUUID() }, { ...kept, [HASH_FIELD]: hash });
    const onTask = await save({ type: "user", id: profile }, "issue.updated", { type: "issue", id: taskId }, { ...kept, [HASH_FIELD]: hash });
    const before = await Promise.all([savedEntry(proposed), savedEntry(onTask)]);
    expect(before.every((entry) => entry.includes(hash))).toBe(true);

    await expectNobodyGets([value], "an entry from before");

    // Each way still shows the entry, with everything else in it.
    const entries = async (path: string) => {
      const answer = await ok("server admin", "GET", path);
      return (answer.items ?? answer.recentActivity ?? answer) as Array<{ id: string; details: unknown }>;
    };
    const company = `/companies/${companyId}`;
    for (const [id, path] of [
      [proposed, `${company}/activity?limit=500`], [proposed, `${company}/audit/agent-actions?limit=200`],
      [proposed, `${company}/audit/agent-actions?responsibleUserId=${profile}&limit=200`],
      [onTask, `/issues/${taskId}/activity`], [onTask, `/issues/${taskId}/chat-bootstrap`],
    ] as const) expect.soft((await entries(path)).find((entry) => entry.id === id)?.details, path).toEqual(kept);
    const read = await ok("server admin", "POST", "/plugins/history-reader/actions/history", pluginRead());
    expect.soft(JSON.stringify(read), "the plugin").toContain(proposed);

    expect(await Promise.all([savedEntry(proposed), savedEntry(onTask)])).toEqual(before);

    // Details that are only a text stay that text, also one that reads like a value of another kind.
    for (const text of ["null", "false", "9007199254740993"]) {
      const id = await save({ type: "user", id: profile }, "issue.updated", { type: "issue", id: taskId }, text as unknown as object);
      for (const path of [`${company}/activity?limit=500`, `/issues/${taskId}/activity`])
        expect.soft((await entries(path)).find((entry) => entry.id === id)?.details, `${text}, ${path}`).toBe(text);
    }
  }, 240_000);

  it("is not in what an open page is sent live, for a new entry or for one that an older server saved", async () => {
    // One person's own machine sends its page each new entry whole. Several server processes share the work: the one that
    // sends an entry to the page reads it from the database, also when another process, on an older version, saved it.
    await server.stop();
    server = await startServerProcess(database.connectionString, home, port, undefined,
      { PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", PAPERCLIP_CROSS_PROCESS_WORK: "true",
        PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host });
    const socket = new WebSocket(`ws://127.0.0.1:${port}/api/companies/${companyId}/events/ws`, { headers: { origin: `http://127.0.0.1:${port}` } });
    const frames: string[] = [];
    socket.on("message", (bytes) => frames.push(bytes.toString()));
    await once(socket, "open");
    const sentFor = (entityId: string) => vi.waitFor(() => {
      const frame = frames.find((text) => text.includes("secret.proposal.created") && text.includes(entityId));
      expect(frame, "the page is told of the entry").toBeDefined();
      return JSON.parse(frame!).payload.details as unknown;
    }, { timeout: 30_000, interval: 50 });
    const values = ["2580", "1337"];
    const proposal = await propose(values[0]!);
    const kept = { kind: "secret", issueId: null, targetAgentId: null, configPath: null };
    expect.soft(await sentFor(proposal.id)).toEqual(kept);

    const entityId = randomUUID(), hash = createHash("sha256").update(values[1]!).digest("hex");
    const stopHearing = enableRegisteredDatabaseWorkNotifications(db, () => "controller");
    const olderServer = registerCrossProcessLiveEvents(db);
    try {
      await olderServer.ready;
      const [saved] = await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, agent_id, details)
        values (${companyId}, 'agent', ${proposerId}, 'secret.proposal.created', 'company_secret_proposal', ${entityId}, ${proposerId},
          ${JSON.stringify({ ...kept, [HASH_FIELD]: hash })}::jsonb) returning id`);
      publishLiveEvent({ companyId, type: "activity.logged", payload: { issueId: null } }, { activityId: saved!.id as string });
      expect.soft(await sentFor(entityId)).toEqual(kept);
    } finally {
      await olderServer.stop();
      stopHearing();
      socket.terminate();
    }
    expect.soft(givesAway(frames.join("\n"), values), "all that the page was sent").toEqual([]);
  }, STARTUP_DEADLINE_MS + 120_000);
});

import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { startServer, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";
import { inviteToken } from "./helpers/real-server.fork.js";

// What a person deletes is erased for good, so only a real person's own click may count as one. Agents also work through
// accounts that look like people (a company's service accounts) and with a person's API key. Here the real server runs as its
// own process with sign-in, and made-up people and accounts act on it through its HTTP API.
const support = await getEmbeddedPostgresTestSupport();
const MESSAGE = "Please keep the April figures.";
type Call = (method: string, url: string, body?: unknown) => Promise<{ status: number; body: Json }>;

/** What the cases below need of one server. `named` starts it with the setting that names the people who may erase: the owner alone. */
function serverWithSignIn(named: boolean) {
  const as: Record<string, Call> = {};
  let server: Server;
  let companyId: string;

  async function start() {
    const ownerId = `owner-${randomUUID()}`;
    server = await startServer({ ...WITHOUT_PERIODIC_RECOVERY, PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: randomBytes(24).toString("hex"),
      ...(named ? { PAPERCLIP_ERASING_USER_IDS: `someone-else, ${ownerId}` } : {}) });
    const people: Record<string, { userId: string; cookie: string }> = {};
    for (const name of ["avery", "blake", "helper", "setup"]) {
      const signUp = () => fetch(`${server.base}/api/auth/sign-up/email`, { method: "POST", headers: { "content-type": "application/json", origin: server.base },
        body: JSON.stringify({ name, email: `${name}@example.test`, password: `${name}-made-up-password` }) });
      let answer = await signUp();
      // The server takes only a few sign-ups in a row, and says how long to wait.
      if (answer.status === 429) {
        await new Promise((resolve) => setTimeout(resolve, 1_000 * (Number(answer.headers.get("x-retry-after")) || 60)));
        answer = await signUp();
      }
      expect(answer.status, `${name} signs up`).toBe(200);
      const cookie = answer.headers.getSetCookie().map((each) => each.split(";")[0]).join("; ");
      let userId = (await answer.json() as Json).user.id as string;
      // The setting was there before the owner was. So the owner, and the session, get the id that it names.
      if (named && name === "avery") {
        await server.db.execute(sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
          select ${ownerId}, name, 'owner@example.test', email_verified, created_at, updated_at from "user" where id = ${userId}`);
        await server.db.execute(sql`update session set user_id = ${ownerId} where user_id = ${userId}`);
        userId = ownerId;
      }
      people[name] = { userId, cookie };
    }
    const caller = (headers: Record<string, string>): Call => async (method, url, body) => {
      const response = await fetch(`${server.base}/api${url}`, { method, headers: { "content-type": "application/json", origin: server.base, ...headers },
        body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => ({})) as Json };
    };
    const acting = (name: string) => async (method: string, url: string, body: unknown) => {
      const answer = await caller({ cookie: people[name]!.cookie })(method, url, body);
      expect(answer.status, `${name} ${method} ${url.replace(/invites\/[^/]+/, "invites/…")}`).toBeLessThan(300);
      return answer.body;
    };
    const avery = acting("avery");
    const bootstrap = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config",
      server.config, "--base-url", server.base], { cwd: path.resolve(import.meta.dirname, "../../.."), encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    await avery("POST", `/invites/${inviteToken(bootstrap.split(/\s+/).find((part) => part.startsWith("http")), server.base)}/accept`, { requestType: "human" });
    companyId = (await avery("POST", "/companies", { name: "Made-up company" })).id;
    for (const [name, humanRole] of [["blake", "owner"], ["helper", "operator"], ["setup", "owner"]] as const) {
      const invite = await avery("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole });
      await acting(name)("POST", `/invites/${inviteToken(invite.inviteUrl, server.base)}/accept`, { requestType: "human" });
    }
    await avery("PATCH", `/companies/${companyId}`, { serviceAccountUserIds: [people.helper!.userId, people.setup!.userId] });
    const key = (await avery("POST", "/board-api-keys", { name: "Made-up key" })).token as string;

    as["the owner"] = caller({ cookie: people.avery!.cookie });
    as["another owner"] = caller({ cookie: people.blake!.cookie });
    as["a service account"] = caller({ cookie: people.helper!.cookie });
    as["a service account with the owner's role"] = caller({ cookie: people.setup!.cookie });
    as["the owner's API key"] = caller({ authorization: `Bearer ${key}` });
    as["an agent's run in the owner's session"] = caller({ cookie: people.avery!.cookie, "x-paperclip-run-id": randomUUID() });
  }

  async function made(who: string, url: string, body: Json) {
    const answer = await as[who]!("POST", url, body);
    expect(answer.status, `${who} ${url.split("/").at(-1)}`).toBe(201);
    return answer.body.id as string;
  }
  const task = (who: string) => made(who, `/companies/${companyId}/issues`, { title: `Task ${randomUUID()}`, status: "backlog" });
  /** Read from the database: a deleted task's rows are on no page. */
  async function wordsInActivity(taskId: string) {
    return (await server.db.select({ details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, taskId))))
      .filter((row) => JSON.stringify(row.details ?? {}).includes(MESSAGE)).length;
  }

  /** Who deletes a task with a message on it, and a message of their own: is it refused, and do the words stay? */
  async function expectNothingErased(who: string) {
    const full = await task("the owner"), other = await task("the owner");
    await made("the owner", `/issues/${full}/comments`, { body: MESSAGE });
    const own = await made(who, `/issues/${other}/comments`, { body: MESSAGE });
    const refused = await as[who]!("DELETE", `/issues/${full}`);
    expect([refused.status, refused.body.details]).toEqual([403, { code: "task_record_kept", kept: ["messages"] }]);
    expect((await as["the owner"]!("GET", `/issues/${full}/comments`)).body.map((comment: Json) => comment.body)).toEqual([MESSAGE]);
    expect((await as[who]!("DELETE", `/issues/${other}/comments/${own}`)).status).toBe(200);
    expect([await wordsInActivity(full), await wordsInActivity(other)]).toEqual([1, 1]);
    expect((await as[who]!("DELETE", `/issues/${await task(who)}`)).status).toBe(200);
  }
  async function expectErased(who: string) {
    const whole = await task("the owner"), other = await task("the owner");
    await made("the owner", `/issues/${whole}/comments`, { body: MESSAGE });
    const message = await made(who, `/issues/${other}/comments`, { body: MESSAGE });
    expect([await wordsInActivity(whole), await wordsInActivity(other)]).toEqual([1, 1]);
    expect((await as[who]!("DELETE", `/issues/${whole}`)).status).toBe(200);
    expect((await as[who]!("DELETE", `/issues/${other}/comments/${message}`)).status).toBe(200);
    expect([await wordsInActivity(whole), await wordsInActivity(other)]).toEqual([0, 0]);
  }
  async function expectRunTaggedRefused() {
    const full = await task("the owner");
    await made("the owner", `/issues/${full}/comments`, { body: MESSAGE });
    expect((await as["an agent's run in the owner's session"]!("DELETE", `/issues/${full}`)).body.details).toEqual({ code: "task_record_kept", kept: ["messages"] });
  }
  return { start, stop: async () => { await server?.stop(); }, expectErased, expectNothingErased, expectRunTaggedRefused };
}

describe.skipIf(!support.supported)("whose delete erases, on a server with sign-in", () => {
  const cases = serverWithSignIn(false);
  beforeAll(cases.start, 600_000);
  afterAll(cases.stop, 120_000);

  it.each(["the owner", "another owner"])("%s erases a task and a message, with their words", (who) => cases.expectErased(who), 60_000);
  it.each(["a service account", "a service account with the owner's role", "the owner's API key"])(
    "%s erases no task that has something on it, and no words", (who) => cases.expectNothingErased(who), 60_000);
  it("a request that names an agent's run erases no task either, whoever is signed in", () => cases.expectRunTaggedRefused(), 60_000);
});

describe.skipIf(!support.supported)("whose delete erases, on a server that names its people", () => {
  const cases = serverWithSignIn(true);
  beforeAll(cases.start, 600_000);
  afterAll(cases.stop, 120_000);

  it("the owner whom it names erases", () => cases.expectErased("the owner"), 60_000);
  it.each(["another owner", "a service account", "a service account with the owner's role", "the owner's API key"])(
    "%s erases nothing", (who) => cases.expectNothingErased(who), 60_000);
  it("a request that names an agent's run erases nothing either", () => cases.expectRunTaggedRefused(), 60_000);
});

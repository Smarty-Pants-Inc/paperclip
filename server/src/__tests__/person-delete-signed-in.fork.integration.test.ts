import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { startServer, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";
import { client, inviteToken } from "./helpers/real-server.fork.js";

// What a person deletes is erased for good, so only a real person's own click may count as one. Agents also work through
// accounts that look like people (a company's service accounts) and with a person's API key. Here the real server runs as its
// own process with sign-in, and made-up people and accounts act on it through its HTTP API.
const support = await getEmbeddedPostgresTestSupport();
const MESSAGE = "Please keep the April figures.";
type Call = (method: string, url: string, body?: unknown) => Promise<{ status: number; body: Json }>;

describe.skipIf(!support.supported)("whose delete erases, on a server with sign-in", () => {
  let server: Server;
  let companyId: string;
  const as: Record<string, Call> = {};

  beforeAll(async () => {
    server = await startServer({ ...WITHOUT_PERIODIC_RECOVERY, PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: randomBytes(24).toString("hex") });
    const people: Record<string, { session: ReturnType<typeof client>; userId: string; cookie: string }> = {};
    for (const name of ["avery", "helper", "setup"]) {
      const session = client(server.base, name), email = `${name}@example.test`, password = `${name}-made-up-password`;
      const userId = (await session("sign up", "POST", "/api/auth/sign-up/email", { name, email, password })).user.id as string;
      const signIn = await fetch(`${server.base}/api/auth/sign-in/email`, { method: "POST", body: JSON.stringify({ email, password }),
        headers: { "content-type": "application/json", origin: server.base } });
      people[name] = { session, userId, cookie: signIn.headers.getSetCookie().map((cookie) => cookie.split(";")[0]).join("; ") };
    }
    const avery = people.avery!.session;
    const bootstrap = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config",
      server.config, "--base-url", server.base], { cwd: path.resolve(import.meta.dirname, "../../.."), encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    await avery("accept bootstrap invite", "POST", `/api/invites/${inviteToken(bootstrap.split(/\s+/).find((part) => part.startsWith("http")), server.base)}/accept`,
      { requestType: "human" });
    companyId = (await avery("create company", "POST", "/api/companies", { name: "Made-up company" })).id;
    for (const [name, humanRole] of [["helper", "operator"], ["setup", "owner"]] as const) {
      const invite = await avery("create invite", "POST", `/api/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole });
      await people[name]!.session("accept invite", "POST", `/api/invites/${inviteToken(invite.inviteUrl, server.base)}/accept`, { requestType: "human" });
    }
    await avery("name the service accounts", "PATCH", `/api/companies/${companyId}`, { serviceAccountUserIds: [people.helper!.userId, people.setup!.userId] });
    const key = (await avery("create API key", "POST", "/api/board-api-keys", { name: "Made-up key" })).token as string;

    const caller = (headers: Record<string, string>): Call => async (method, url, body) => {
      const response = await fetch(`${server.base}/api${url}`, { method, headers: { "content-type": "application/json", origin: server.base, ...headers },
        body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => ({})) as Json };
    };
    as["the owner"] = caller({ cookie: people.avery!.cookie });
    as["a service account"] = caller({ cookie: people.helper!.cookie });
    as["a service account with the owner's role"] = caller({ cookie: people.setup!.cookie });
    as["the owner's API key"] = caller({ authorization: `Bearer ${key}` });
    as["an agent's run in the owner's session"] = caller({ cookie: people.avery!.cookie, "x-paperclip-run-id": randomUUID() });
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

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

  it("the owner's own click erases a task and a message, with their words", async () => {
    const whole = await task("the owner"), other = await task("the owner");
    await made("the owner", `/issues/${whole}/comments`, { body: MESSAGE });
    const message = await made("the owner", `/issues/${other}/comments`, { body: MESSAGE });
    expect(await wordsInActivity(whole)).toBe(1);
    expect((await as["the owner"]!("DELETE", `/issues/${whole}`)).status).toBe(200);
    expect((await as["the owner"]!("DELETE", `/issues/${other}/comments/${message}`)).status).toBe(200);
    expect([await wordsInActivity(whole), await wordsInActivity(other)]).toEqual([0, 0]);
  }, 60_000);

  it.each(["a service account", "a service account with the owner's role", "the owner's API key"])(
    "%s erases no task that has something on it, and no words", async (who) => {
      const full = await task("the owner"), empty = await task("the owner");
      await made("the owner", `/issues/${full}/comments`, { body: MESSAGE });
      const own = await made(who, `/issues/${empty}/comments`, { body: MESSAGE });
      const refused = await as[who]!("DELETE", `/issues/${full}`);
      expect([refused.status, refused.body.details]).toEqual([403, { code: "task_record_kept", kept: ["messages"] }]);
      expect((await as["the owner"]!("GET", `/issues/${full}/comments`)).body.map((comment: Json) => comment.body)).toEqual([MESSAGE]);
      expect((await as[who]!("DELETE", `/issues/${empty}/comments/${own}`)).status).toBe(200);
      expect([await wordsInActivity(full), await wordsInActivity(empty)]).toEqual([1, 1]);
      const nothingOnIt = await task(who);
      expect((await as[who]!("DELETE", `/issues/${nothingOnIt}`)).status).toBe(200);
    }, 60_000);

  it("a request that names an agent's run erases no task either, whoever is signed in", async () => {
    const full = await task("the owner");
    await made("the owner", `/issues/${full}/comments`, { body: MESSAGE });
    expect((await as["an agent's run in the owner's session"]!("DELETE", `/issues/${full}`)).body.details).toEqual({ code: "task_record_kept", kept: ["messages"] });
  }, 60_000);
});

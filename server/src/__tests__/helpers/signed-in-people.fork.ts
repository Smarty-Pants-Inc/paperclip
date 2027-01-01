import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import path from "node:path";
import { sql } from "drizzle-orm";
import { expect } from "vitest";
import { startServer, WITHOUT_PERIODIC_RECOVERY, type Json } from "./moved-task-server.js";
import { inviteToken } from "./real-server.fork.js";

export type Call = (method: string, url: string, body?: unknown) => Promise<{ status: number; body: Json }>;

/**
 * The real server with sign-in, and one company in it: its owner, another owner, an operator's and an owner's service account,
 * and the owner's API key. `named` starts it with the setting that names the people who may erase: the owner alone.
 */
export async function startWithSignIn({ named, env = {} }: { named: boolean; env?: Record<string, string> }) {
  const as: Record<string, Call> = {};
  const ownerId = `owner-${randomUUID()}`;
  const server = await startServer({ ...env, ...WITHOUT_PERIODIC_RECOVERY, PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
    PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: randomBytes(24).toString("hex"),
    ...(named ? { PAPERCLIP_ERASING_USER_IDS: `someone-else, ${ownerId}` } : {}) });
  try {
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
      const form = body instanceof FormData;
      const response = await fetch(`${server.base}/api${url}`, { method,
        headers: { ...(form ? {} : { "content-type": "application/json" }), origin: server.base, ...headers },
        body: form ? body : body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => ({})) as Json };
    };
    const acting = (name: string) => async (method: string, url: string, body: unknown) => {
      const answer = await caller({ cookie: people[name]!.cookie })(method, url, body);
      expect(answer.status, `${name} ${method} ${url.replace(/invites\/[^/]+/, "invites/…")}`).toBeLessThan(300);
      return answer.body;
    };
    const avery = acting("avery");
    const bootstrap = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config",
      server.config, "--base-url", server.base], { cwd: path.resolve(import.meta.dirname, "../../../.."), encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    await avery("POST", `/invites/${inviteToken(bootstrap.split(/\s+/).find((part) => part.startsWith("http")), server.base)}/accept`, { requestType: "human" });
    const companyId = (await avery("POST", "/companies", { name: "Made-up company" })).id;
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
    return { server, companyId, as };
  } catch (error) {
    await server.stop();
    throw error;
  }
}

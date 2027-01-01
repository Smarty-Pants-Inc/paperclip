import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import type { Json, Server } from "./helpers/moved-task-server.js";
import { startWithSignIn, type Call } from "./helpers/signed-in-people.fork.js";

// What a person deletes is erased for good, so only a real person's own click may count as one. Agents also work through
// accounts that look like people (a company's service accounts) and with a person's API key. Here the real server runs as its
// own process with sign-in, and made-up people and accounts act on it through its HTTP API.
const support = await getEmbeddedPostgresTestSupport();
const MESSAGE = "Please keep the April figures.";

/** What the cases below need of one server. */
function serverWithSignIn(named: boolean) {
  let server: Server;
  let companyId: string;
  let as: Record<string, Call>;
  const start = async () => { ({ server, companyId, as } = await startWithSignIn({ named })); };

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

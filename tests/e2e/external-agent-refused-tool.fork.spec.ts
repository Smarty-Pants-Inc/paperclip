import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect } from "@playwright/test";
import { BASE, test } from "./external-agent-server";
import { MuseWorker } from "./muse-worker";

const ORIGIN = "https://paperclip.test";
const PROXY = { "x-forwarded-host": "paperclip.test", "x-forwarded-proto": "https" };
type Json = Record<string, any>;

async function setup() {
  let cookie = "";
  const send = async (method: string, path: string, body?: unknown) => {
    const response = await fetch(`${BASE}/api${path}`, { method, headers: { ...PROXY, origin: ORIGIN, cookie, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.status, `${method} ${path} ${text.slice(0, 300)}`).toBeLessThan(300);
    const cookies = response.headers.getSetCookie();
    if (cookies.length) cookie = cookies.map(value => value.split(";")[0]).join("; ");
    return JSON.parse(text) as Json;
  };
  await send("POST", "/auth/sign-up/email", { name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, password: randomUUID() });
  await send("POST", "/bootstrap/claim", {});
  await send("PATCH", "/instance/settings/experimental", { enableNativeRunner: true, enableMuse: true });
  const company = await send("POST", "/companies", { name: "Refused tool" });
  const agentId = (await send("POST", `/companies/${company.id}/muse-invitations`, { name: "Helper", role: "general" })).agent.id as string;
  const binding = `/companies/${company.id}/agents/${agentId}/muse-binding`;
  await expect.poll(async () => (await send("GET", binding)).canConfigureConnection, { timeout: 60_000 }).toBe(true);
  const pairing = await send("POST", binding, {});

  const task = async (description: string) => (await send("POST", `/companies/${company.id}/issues`, { title: `Task ${randomUUID()}`, description, assigneeAgentId: agentId, status: "todo" })).id as string;
  const start = async (onWork: ConstructorParameters<typeof MuseWorker>[3]) => {
    const worker = (await new MuseWorker(BASE, PROXY, pairing.bindingId, onWork).pair(pairing.ticket)).start();
    await expect.poll(async () => (await send("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
    return worker;
  };
  return { send, task, start };
}

test("an external agent hears that a tool request was refused, ends its turn and takes the next task", async ({ instance }) => {
  const { send, task, start } = await setup();
  // The worker asks a question, then uses the same key for another one. The server refuses the second.
  const answers: Json[] = [];
  const question = (idempotencyKey: string, prompt: string) => ({ interactionKind: "questions", title: "Which one?", prompt, continuationPolicy: "wake_assignee", idempotencyKey,
    payload: { version: 1, questions: [{ id: "a", prompt, selectionMode: "single", required: true, options: [{ id: "x", label: "X" }, { id: "y", label: "Y" }] }] } });
  const worker = await start(async ({ offer, tool }) => {
    if (!String(offer.text).includes("ask twice")) return;
    const key = randomUUID();
    answers.push(await tool("request_human_input", question(key, "First question?")));
    answers.push(await tool("request_human_input", question(key, "Another question?")));
  });
  try {
    await task("Please ask twice.");
    await expect.poll(() => answers.length, { timeout: 60_000, message: "both requests get an answer" }).toBe(2);
    expect(answers[0]).toMatchObject({ status: "completed", isError: false });
    expect(answers[1]).toMatchObject({ status: "completed", isError: true });
    expect(answers[1].result.error).toBe("paperclip_runner_tool_idempotency_conflict");

    // The turn is over, so the agent is free for the next task.
    const next = await task("Do this.");
    await expect.poll(async () => (await send("GET", `/issues/${next}`)).status, { timeout: 60_000 }).toBe("done");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

test("a missing document and a conflicting title get public errors without changing the title twice", async ({ instance }) => {
  const { task, start, send } = await setup();
  const answers: Json[] = [];
  const worker = await start(async ({ offer, tool }) => {
    if (!String(offer.text).includes("check the title")) return;
    answers.push(await tool("read_document", { key: "missing" }));
    const idempotencyKey = randomUUID();
    answers.push(await tool("set_task_title", { title: "First title", onlyIfProvisional: false, idempotencyKey }));
    answers.push(await tool("set_task_title", { title: "Other title", onlyIfProvisional: false, idempotencyKey }));
  });
  try {
    const issue = await task("Please check the title.");
    await expect.poll(() => answers.length, { timeout: 60_000 }).toBe(3);
    expect(answers[0]).toMatchObject({ isError: true, result: { error: "paperclip_runner_document_not_found" } });
    expect(answers[1].isError).toBe(false);
    expect(answers[2]).toMatchObject({ isError: true, result: { error: "Task title idempotency key was already used with different arguments" } });
    await expect.poll(async () => (await send("GET", `/issues/${issue}`)).status, { timeout: 60_000 }).toBe("done");
    expect((await send("GET", `/issues/${issue}`)).title).toBe("First title");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

test("a failed wake after create_task commits recovers the saved answer on restart", async ({ instance }) => {
  const { task, start, send } = await setup();
  const db = path.join(instance.home, "instances/default/db");
  function connect() {
    const port = Number(fs.readFileSync(path.join(db, "postmaster.pid"), "utf8").split("\n")[3]);
    const postgres = createRequire(path.resolve(import.meta.dirname, "../../packages/db/package.json"))("postgres");
    return postgres({ host: "127.0.0.1", port, user: "paperclip", password: "paperclip", database: "paperclip", max: 1 });
  }
  let sql = connect();
  const key = randomUUID();
  let answer: Json | undefined;
  let childId: string | undefined;
  let failure: unknown;
  const worker = await start(async ({ offer, tool }) => {
    if (!String(offer.text).includes("create a child")) return;
    try {
      answer = await tool("create_task", { idempotencyKey: key, title: "Follow up", description: "Check the result.", status: "todo" }, async (requestId) => {
        // nextval survives the failed INSERT. Only restart once both the
        // fault and the saved receipt are visible to an independent reader.
        await expect.poll(async () => (await sql`select is_called from wake_attempt`)[0].is_called, { timeout: 30_000 }).toBe(true);
        const [saved] = await sql`select result_json->'semanticToolReceipts'->${key}::text ->'result' as result
          from heartbeat_runs where result_json->'semanticToolReceipts' ? ${key}`;
        childId = saved.result.task.id;
        await sql.end();
        await instance.restart();
        // HTTP readiness precedes controller reattachment. Wait for this call's
        // mailbox notification before the worker requests its original receipt.
        sql = connect();
        await expect.poll(async () => (await sql`select 1 from muse_mailbox_items
          where kind='operation_result' and "references"->>'requestId'=${requestId}`).length, { timeout: 90_000 }).toBe(1);
      });
    } catch (error) {
      failure = error;
      throw error;
    }
  });
  try {
    expect(fs.realpathSync((await sql`show data_directory`)[0].data_directory)).toBe(fs.realpathSync(db));
    // Wake dispatch follows the commit. Fail the first dispatch only, not
    // the idempotent repair that runs when the controller reopens the call.
    await sql`create sequence wake_attempt`;
    await sql`create function fail_first_wake() returns trigger language plpgsql as $$
      begin
        if nextval('wake_attempt') = 1 then raise exception 'private wake diagnostic'; end if;
        return new;
      end $$`;
    await sql`create trigger fail_first_wake before insert on agent_wakeup_requests
      for each row when (new.idempotency_key like 'created-child:%') execute function fail_first_wake()`;
    await task("Please create a child.");
    await expect.poll(() => {
      if (failure) throw failure;
      return answer?.status;
    }, { timeout: 150_000 }).toBe("completed");
    expect(JSON.stringify(answer)).not.toContain("private wake diagnostic");
    expect(answer?.isError).toBe(false);
    expect(answer?.result).toMatchObject({ disposition: "applied", task: { id: childId } });
    expect((await send("GET", `/issues/${childId}`)).title).toBe("Follow up");
    expect(worker.errors).toEqual([]);
  } finally {
    await sql.end();
    await worker.stop();
  }
});

import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect } from "@playwright/test";
import { BASE, test } from "./external-agent-server";
import { MuseWorker } from "./muse-worker";
import { pairDot } from "./external-agent-dot";
import { openShop } from "./external-agent-shop";

const ORIGIN = "https://paperclip.test";
const PROXY = { "x-forwarded-host": "paperclip.test", "x-forwarded-proto": "https" };
type Json = Record<string, any>;

async function board(provider: "muse" | "dot") {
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
  await send("PATCH", "/instance/settings/experimental", { enableNativeRunner: true,
    ...(provider === "dot" ? { enableOpenAiDot: true, enablePublicMcp: true } : { enableMuse: true }) });
  const company = await send("POST", "/companies", { name: "Refused tool" });
  return { send, company };
}

async function setup() {
  const { send, company } = await board("muse");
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
  return { send, task, start, company, agentId };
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

function connect(home: string) {
  const db = path.join(home, "instances/default/db");
  const port = Number(fs.readFileSync(path.join(db, "postmaster.pid"), "utf8").split("\n")[3]);
  const postgres = createRequire(path.resolve(import.meta.dirname, "../../packages/db/package.json"))("postgres");
  return postgres({ host: "127.0.0.1", port, user: "paperclip", password: "paperclip", database: "paperclip", max: 1 });
}

async function assertTestDatabase(sql: ReturnType<typeof connect>, home: string) {
  const db = path.join(home, "instances/default/db");
  expect(fs.realpathSync((await sql`show data_directory`)[0].data_directory)).toBe(fs.realpathSync(db));
}

async function failFirstWake(sql: ReturnType<typeof connect>, home: string) {
  await assertTestDatabase(sql, home);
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
}

test("a retry denied access to a saved child is not a refusal of the write", async ({ instance }) => {
  const { task, start, send, company } = await setup();
  const target = await send("POST", `/companies/${company.id}/agents`, {
    name: "Second", role: "general", adapterType: "process", adapterConfig: { command: "/bin/true" },
  });
  const sql = connect(instance.home);
  const args = { idempotencyKey: randomUUID(), title: "Follow up", description: "Check the result.", status: "todo", assigneeActorId: target.id };
  let states: string[] | undefined;
  let failure: unknown;
  const worker = await start(async ({ tool, receipt }) => {
    try {
      await tool("create_task", args, async first => {
        await expect.poll(async () => (await sql`select is_called from wake_attempt`)[0].is_called, { timeout: 30_000 }).toBe(true);
        await send("POST", `/agents/${target.id}/terminate`, {});
        expect((await send("GET", `/agents/${target.id}`)).status).toBe("terminated");
        await tool("create_task", args, async retry => {
          // Wait for both handlers and cross the bridge again, so an
          // unprocessed retry cannot pass as an open receipt.
          await expect.poll(async () => (await sql`select 1 from heartbeat_run_events
            where payload->>'span'='tool.execute' and payload->>'operation'='create_task'
            and payload->>'outcome'='failed'`).length, { timeout: 30_000 }).toBe(2);
          expect((await tool("list_documents", {})).isError).toBe(false);
          states = [(await receipt(first)).status, (await receipt(retry)).status];
        });
      });
    } catch (error) { failure = error; }
  });
  try {
    await failFirstWake(sql, instance.home);
    await task("Create one follow-up.");
    await expect.poll(() => {
      if (failure) throw failure;
      return states;
    }, { timeout: 90_000 }).toBeDefined();
    expect((await sql`select 1 from issues where title='Follow up'`).length).toBe(1);
    expect(states).toEqual(["pending", "pending"]);
  } finally {
    await worker.stop();
    await sql.end();
  }
});

test("repeating the same invalid question gets an answer every time", async ({ instance }) => {
  const { task, start, send } = await setup();
  const wrong = { interactionKind: "questions", title: "Which?", prompt: "Which?", idempotencyKey: randomUUID(),
    continuationPolicy: "wake_assignee", payload: { version: 1 } };
  const answers: Json[] = [];
  const worker = await start(async ({ offer, tool }) => {
    if (!String(offer.text).includes("repeat")) return;
    for (let i = 0; i < 3; i++) answers.push(await tool("request_human_input", wrong));
  });
  try {
    const first = await task("Please repeat the question.");
    await expect.poll(() => answers.length, { timeout: 60_000 }).toBe(3);
    for (const answer of answers) expect(answer).toMatchObject({ status: "completed", isError: true });
    expect(answers[0].result.error).toContain("Invalid tool input");
    expect(answers[1].result.error).toContain("This exact call");
    expect(answers[2].result.error).toContain("This call was not run");
    const next = await task("Do this.");
    await expect.poll(async () => (await send("GET", `/issues/${next}`)).status, { timeout: 60_000 }).toBe("done");
    expect((await send("GET", `/issues/${first}`)).status).toBe("done");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

test("input errors and reassignment checks before stop return public refusals", async ({ instance }) => {
  const { task, start, send, company, agentId } = await setup();
  const other = await send("POST", `/companies/${company.id}/issues`, { title: "Other", assigneeAgentId: agentId, status: "backlog" });
  const missing = randomUUID();
  const question = { interactionKind: "questions", title: "Which?", prompt: "Which?", continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "a", prompt: "Which?", selectionMode: "single", required: true,
      options: [{ id: "x", label: "X" }, { id: "x", label: "Y" }] }] } };
  const reassign = { assigneeActorId: agentId, expectedAssigneeActorId: agentId, expectedStatusVersion: 0, reason: "Change owner" };
  const answers: string[] = [];
  let current: Promise<string>;
  let failure: unknown;
  const worker = await start(async ({ tool }) => {
    const calls: [string, Json, string][] = [
      ["request_human_input", question, "options"],
      ["request_human_input", { ...question, prompt: " " }, "tool_input_invalid"],
      ["request_human_input", { ...question, interactionKind: "confirmation", targetRevisionId: missing, payload: {} }, "interaction_target_incomplete"],
      ["create_task", { title: "Child", description: "Check", parentTaskId: missing }, "task_not_found"],
      ["create_task", { title: "Child", description: "Check", assigneeActorId: agentId, assigneeUserId: "person" }, "Choose one"],
      ["set_task_title", { title: "  ", onlyIfProvisional: false }, "title"],
      ["set_task_monitor", { monitor: { nextCheckAt: "tomorrow noon", notes: "Check" } }, "nextCheckAt"],
      ["submit_suggestion", { body: " " }, "nonempty body"],
      ["reassign_task", { ...reassign, taskId: missing }, "task_not_found"],
      ["reassign_task", { ...reassign, taskId: other.id, expectedStatusVersion: 999 }, "reassignment_conflict"],
      ["reassign_task", { ...reassign, taskId: await current }, "reassignment_current_task"],
    ];
    try {
      for (const [name, args, reason] of calls) {
        const answer = await tool(name, { ...args, idempotencyKey: randomUUID() });
        expect(answer.status, reason).toBe("completed");
        expect(answer.isError, reason).toBe(true);
        expect(answer.result.error).toContain(reason);
        expect(answer.result.error).not.toContain('"code":');
        answers.push(reason);
      }
    } catch (error) { failure = error; }
  });
  try {
    current = task("Check input errors.");
    const id = await current;
    await expect.poll(() => {
      if (failure) throw failure;
      return answers;
    }, { timeout: 60_000 }).toHaveLength(11);
    await expect.poll(async () => (await send("GET", `/issues/${id}`)).status, { timeout: 60_000 }).toBe("done");
    expect((await send("GET", `/issues/${other.id}`)).status).toBe("backlog");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

async function setupDot(home: string) {
  const { send, company } = await board("dot");
  const { agentId, pairing, mcp, assignment } = await pairDot(send, company.id, ORIGIN, PROXY);
  const sql = connect(home);
  try {
    await assertTestDatabase(sql, home);
    const [binding] = await sql`select id, status, grant_id from dot_agent_bindings where id=${pairing.bindingId}`;
    if (binding.status === "pairing") await mcp("paperclip_dot_pair", { pairingCode: pairing.pairingCode });
    // This local client polls the inbox. Seed only the public HTTPS event
    // subscription prerequisite; no webhook is delivered or tested.
    await sql`insert into mcp_event_subscriptions
      (id, company_id, grant_id, name, binding_id, arguments, delivery_material, verified_at, starts_at, expires_at)
      select ${randomUUID()}, company_id, grant_id, 'paperclip.dot.mailbox_updated', id, '{}'::jsonb, '{}'::jsonb,
        now(), now() + interval '20 hours', now() + interval '23 hours'
      from dot_agent_bindings where id=${binding.id} and company_id=${company.id}`;
    await sql`update dot_agent_bindings set status='ready', ready_at=now() where id=${binding.id} and company_id=${company.id}`;
  } finally {
    await sql.end();
  }
  return { send, company, agentId, assignment };
}

async function shopAssignment(home: string, shop: Awaited<ReturnType<typeof openShop>>) {
  const { send, company, agentId, assignment } = await setupDot(home);
  const apps = `/companies/${company.id}/tools/apps`;
  const app = await send("POST", `${apps}/connect`, { link: shop.url, name: "Shop" });
  const entries = Object.values(app.actions).flat() as Json[];
  const setAccess = (disable?: string) => send("POST", `${apps}/${app.connectionId}/finish`, {
    enabledCatalogEntryIds: entries.filter(e => e.toolName !== disable).map(e => e.catalogEntryId),
    askFirstCatalogEntryIds: entries.filter(e => e.toolName === "ask_first").map(e => e.catalogEntryId),
    access: { agentIds: [agentId] },
  });
  await setAccess();
  const issue = await send("POST", `/companies/${company.id}/issues`, {
    title: "Check stock", description: "Review the shop.", assigneeAgentId: agentId, status: "todo",
  });
  const work = await assignment();
  const name = (action: string) => {
    const offered = work.tools.find(tool => tool.includes(action));
    if (!offered) throw new Error(`Missing shop tool: ${action}`);
    return offered;
  };
  return { ...work, name, setAccess, issue, send };
}

test("Dot with an app gets approval instructions and policy denials without dispatch", async ({ instance }) => {
  const shop = await openShop();
  const sql = connect(instance.home);
  try {
    const { tool, submit, receipt, name, setAccess, issue, finish } = await shopAssignment(instance.home, shop);
    const search = await tool("paperclip_search_assigned_tools", { query: "", schemaOffset: 1 });
    expect(search).toMatchObject({ status: "completed", isError: true });
    expect(search.result.error).toContain("schemaOffset requires schemaTool");
    const askId = await submit(name("ask_first"), { item: "flour" });
    await expect.poll(async () => (await sql`select 1 from issue_thread_interactions where issue_id=${issue.id}
      and kind='request_confirmation' and status='pending'`).length, { timeout: 60_000 }).toBe(1);
    await setAccess("off_later");
    const deniedId = await submit(name("off_later"), { item: "flour" });
    await expect.poll(async () => [(await receipt(askId)).status, (await receipt(deniedId)).status],
      { timeout: 60_000 }).toEqual(["completed", "completed"]);
    const approval = await receipt(askId);
    expect(approval.isError).toBe(true);
    expect(approval.result.error).toContain("Tool action requires approval");
    expect(approval.result.error.split("Do not retry this call now")).toHaveLength(2);
    expect(approval.result.error).toContain("approved actions run automatically");
    expect(approval.result.error).toContain(issue.identifier);
    const denied = await receipt(deniedId);
    expect(denied.isError).toBe(true);
    expect(denied.result.error).toContain("No effective tool profile");
    expect(shop.calls).toEqual([]);
    await finish();
  } finally {
    await sql.end();
    await shop.close();
  }
});

test("Dot with an app hears its reported error both before and after an order", async ({ instance }) => {
  const shop = await openShop();
  try {
    const { tool, name, issue, send, finish } = await shopAssignment(instance.home, shop);
    for (const action of ["says_no", "order_then_error"]) {
      const answer = await tool(name(action), { item: "flour" });
      expect(answer.status).toBe("completed");
      expect(answer.isError).toBe(true);
      expect(answer.result.error).toBe("The connected tool reported an error. Check in the app before you send it again.");
      expect(shop.orders).toEqual(action === "says_no" ? [] : ["flour"]);
    }
    await finish();
    await expect.poll(async () => (await send("GET", `/issues/${issue.id}`)).status, { timeout: 60_000 }).toBe("done");
  } finally {
    await shop.close();
  }
});

test("Dot with an app keeps blocked results and broken transports open", async ({ instance }) => {
  const shop = await openShop();
  const sql = connect(instance.home);
  try {
    const { tool, submit, receipt, name, issue } = await shopAssignment(instance.home, shop);
    const blocked = await submit(name("order_then_blocked"), { item: "rice" });
    const broken = await submit(name("breaks"), { item: "flour" });
    // Wait for both gateway decisions and a subsequent live round trip,
    // not just the initial admissions of the two requests.
    await expect.poll(async () => (await sql`select error_code from tool_invocations
      where issue_id=${issue.id} and status='failed' order by error_code`).map((row: Json) => row.error_code),
      { timeout: 60_000 }).toEqual(["mcp_remote_status", "prompt_injection_blocked"]);
    expect((await tool("list_documents", {})).isError).toBe(false);
    expect(shop.orders).toEqual(["rice"]);
    expect(shop.calls).toContain("breaks");
    expect([(await receipt(blocked)).status, (await receipt(broken)).status]).toEqual(["admitted", "admitted"]);
  } finally {
    await sql.end();
    await shop.close();
  }
});

test("Dot keeps a saved connection request open after the app is switched off", async ({ instance }) => {
  const { send, company, agentId, assignment } = await setupDot(instance.home);
  const sql = connect(instance.home);
  try {
    await assertTestDatabase(sql, instance.home);
    await send("PATCH", "/instance/settings/experimental", { enableGoogleWorkspaceConnector: true });
    const issue = await send("POST", `/companies/${company.id}/issues`, {
      title: "Request access", description: "Check the connection.", assigneeAgentId: agentId, status: "todo",
    });
    const { submit, receipt, tool } = await assignment();
    // The interaction commits before the activity entry. Break only the
    // latter, then change availability while the saved card is pending.
    await sql`create function refuse_card_log() returns trigger language plpgsql as $$
      begin raise exception 'private activity failure'; end $$`;
    await sql`create trigger refuse_card_log before insert on activity_log
      for each row when (new.details->>'interactionKind'='connection_intent') execute function refuse_card_log()`;
    const failures = async () => (await sql`select 1 from heartbeat_run_events
      where payload->>'span'='tool.execute' and payload->>'operation'='connection_request'
        and payload->>'outcome'='failed'`).length;
    const cards = async () => sql`select id from issue_thread_interactions
      where issue_id=${issue.id} and kind='connection_intent' and status='pending'
        and payload->>'serviceSlug'='google-workspace'`;
    const args = { service: "google-workspace" };
    const first = await submit("connection_request", args);
    await expect.poll(failures, { timeout: 60_000 }).toBe(1);
    const saved = await cards();
    expect(saved).toHaveLength(1);
    await send("PATCH", "/instance/settings/experimental", { enableGoogleWorkspaceConnector: false });
    const retry = await submit("connection_request", args);
    await expect.poll(failures, { timeout: 60_000 }).toBe(2);
    expect((await tool("list_documents", {})).isError).toBe(false);
    expect(await cards()).toEqual(saved);
    expect([(await receipt(first)).status, (await receipt(retry)).status]).toEqual(["admitted", "admitted"]);
  } finally {
    await sql.end();
  }
});

for (const workMode of ["planning", "ask"]) {
  test(`Dot can finish a turn in ${workMode} mode after a denied API write`, async ({ instance }) => {
    const { send, company, agentId, assignment } = await setupDot(instance.home);
    const issue = await send("POST", `/companies/${company.id}/issues`, {
      title: "Read only", description: "Check permitted actions.", workMode, assigneeAgentId: agentId, status: "todo",
    });
    const { tool, finish } = await assignment();
    const answer = await tool("call_api", { operationId: "POST /api/issues/{id}/comments",
      pathParams: { id: issue.id }, body: { body: "Comment" } });
    expect(answer).toMatchObject({ status: "completed", isError: true });
    expect(answer.result.error).toContain("only reads");
    // Ending the turn does not itself approve the plan or close a planning task.
    await finish();
    const comments = await send("GET", `/issues/${issue.id}/comments`);
    expect(JSON.stringify(comments)).not.toContain('"body":"Comment"');
  });
}

test("Dot gets record validation failures but not a false refusal after a record is saved", async ({ instance }) => {
  const { send, company, agentId, assignment } = await setupDot(instance.home);
  const sql = connect(instance.home);
  try {
    await assertTestDatabase(sql, instance.home);
    await send("POST", `/companies/${company.id}/issues`, {
      title: "Check records", description: "Maintain a list.", assigneeAgentId: agentId, status: "todo",
    });
    const { tool, submit, receipt } = await assignment();
    const database = "work/items";
    const created = await tool("create_record_database", {
      path: database, name: "Items", naturalKeyColumns: ["name"],
      columns: [{ key: "name", name: "Name", kind: "text" }, { key: "size", name: "Size", kind: "number" }],
    });
    expect(created.isError).toBe(false);
    const item = { database, title: "Sample", properties: { name: "Sample", size: 1 } };
    const saved = await tool("upsert_record", item);
    expect(saved.isError).toBe(false);
    const record = saved.result.record.id;
    const invalid: [string, Json, string][] = [
      ["upsert_record", { ...item, properties: { name: "Sample", colour: "red" } }, "invalid_record_properties"],
      ["upsert_record", { ...item, properties: { name: "Sample", size: "big" } }, "invalid_record_properties"],
      ["upsert_record", { ...item, database: "work/unknown" }, "not found"],
      ["update_record", { record, expectedGeneration: 99, title: "Wrong" }, "record_generation_conflict"],
      ["update_record", { record: randomUUID(), title: "Missing" }, "Record not found"],
      ["get_record", { record: "NOPE-1", database }, "not found"],
      ["create_record_database", { path: "work/other", columns: [{ key: "name", name: "Name", type: "text" }] }, "columns"],
    ];
    for (const [name, args, reason] of invalid) {
      const answer = await tool(name, args);
      expect(answer.isError, reason).toBe(true);
      expect(answer.result.error).toContain(reason);
    }
    // A link with a note is a separate request following the successful upsert.
    // The missing task cannot retroactively make that write a refusal.
    const failed = async () => (await sql`select 1 from heartbeat_run_events where payload->>'span'='tool.execute'
      and payload->>'operation'='upsert_record' and payload->>'outcome'='failed'`).length;
    await expect.poll(failed).toBe(3);
    const requestId = await submit("upsert_record", { ...item, title: "Saved", tasks: [{ issueId: randomUUID(), note: "Link" }] });
    await expect.poll(failed, { timeout: 60_000 }).toBe(4);
    expect((await tool("get_record", { record })).result.title).toBe("Saved");
    expect((await receipt(requestId)).status).toBe("admitted");
  } finally {
    await sql.end();
  }
});

test("Dot gets API input refusals and can finish its turn", async ({ instance }) => {
  const { send, company, agentId, assignment } = await setupDot(instance.home);
  const issue = await send("POST", `/companies/${company.id}/issues`, {
    title: "Check the arguments", description: "Verify these requests.", assigneeAgentId: agentId, status: "todo",
  });
  const { tool, finish } = await assignment();
  const pathParams = { id: issue.id };
  const cases: [string, Json, string][] = [
    ["call_api", { operationId: "GET /api/no-such-thing" }, "Unknown API operation"],
    ["call_api", { operationId: "PATCH /api/issues/{id}", pathParams }, "requires body"],
    ["call_api", { operationId: "POST /api/issues/{id}/comments", pathParams, body: "hello" }, "JSON object"],
    ["call_api", { operationId: "GET /api/companies/{companyId}/issues", pathParams: { companyId: randomUUID() } }, "another company"],
    ["call_api", { operationId: "GET /api/issues/{id}", pathParams, body: {} }, "cannot have a body"],
    ["call_api", { operationId: "GET /api/issues/{id}", pathParams: {} }, "missing path parameter"],
    ["call_api", { operationId: "GET /api/attachments/{attachmentId}/content", pathParams: { attachmentId: randomUUID() } }, "read_task_attachment"],
    ["call_api", { operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId: randomUUID() } }, "from this run only"],
    ["connection_request", { service: "no-such-service" }, "Connection service was not found"],
    ["connection_request", { service: `connection:${randomUUID()}` }, "Tool connection not found"],
    ["create_task", { title: "Task", description: "Check", projectId: "Missing", idempotencyKey: randomUUID() }, "projectId"],
    ["update_routine", { routineId: randomUUID(), title: "Change" }, "Routine not found"],
  ];
  for (const [name, args, reason] of cases) {
    const answer = await tool(name, args);
    expect(answer, reason).toMatchObject({ status: "completed", isError: true });
    expect(answer.result.error).toContain(reason);
  }
  await finish();
  await expect.poll(async () => (await send("GET", `/issues/${issue.id}`)).status, { timeout: 60_000 }).toBe("done");
});

test("Muse gets refusals for task preflight, duplicate keys and project validation", async ({ instance }) => {
  const { task, start, send, company, agentId } = await setup();
  const target = await send("POST", `/companies/${company.id}/agents`, {
    name: "Second", role: "general", adapterType: "process", adapterConfig: { command: "/bin/true" },
  });
  const other = (title: string, status: string) => send("POST", `/companies/${company.id}/issues`, {
    title, description: "Check", assigneeAgentId: agentId, status,
  });
  const mine = await other("Mine to give", "backlog"), closed = await other("Closed", "done");
  const give = { taskId: mine.id, assigneeActorId: target.id, expectedAssigneeActorId: agentId,
    expectedStatusVersion: mine.statusVersion ?? 0, reason: "Change assignee" };
  const create = { title: "Child", description: "Check" };
  const missing = randomUUID();
  const answers: string[] = [];
  let failure: unknown;
  const worker = await start(async ({ tool }) => {
    const calls: [string, Json, string | null][] = [
      ["read_current_wake_comments", {}, "current_wake_comments_unavailable"],
      ["submit_suggestion", { idempotencyKey: "suggest", body: "one" }, null],
      ["submit_suggestion", { idempotencyKey: "suggest", body: "two" }, "Feedback retry key"],
      ["reassign_task", { ...give, idempotencyKey: "closed", taskId: closed.id, expectedStatusVersion: closed.statusVersion ?? 0 }, "state_denied"],
      ["reassign_task", { ...give, idempotencyKey: "number", taskId: mine.identifier }, "tool_input_invalid"],
      ["reassign_task", { ...give, idempotencyKey: "both", assigneeUserId: "someone" }, "Choose one"],
      ["reassign_task", { ...give, idempotencyKey: "missing", assigneeActorId: missing }, "not active"],
      ["reassign_task", { ...give, idempotencyKey: "person", assigneeActorId: null, assigneeUserId: "someone" }, "not active"],
      ["reassign_task", { ...give, idempotencyKey: "assign" }, null],
      ["reassign_task", { ...give, idempotencyKey: "assign", reason: "Different reason" }, "idempotency_conflict"],
      ["report_progress", { idempotencyKey: "report", body: "x", kvLabels: [{ key: "a", value: "1" }, { key: "a", value: "2" }] }, "Duplicate"],
      ["create_task", { ...create, idempotencyKey: "label", kvLabels: [{ key: "paperclip.x", value: "1" }] }, "reserved"],
      ["create_task", { ...create, idempotencyKey: "  " }, "tool_input_invalid"],
      ["create_project", { idempotencyKey: "project", name: "First" }, null],
      ["create_project", { idempotencyKey: "project", name: "Second" }, "idempotency"],
      ["create_project", { idempotencyKey: "goal", name: "Goal", goalId: missing }, "Unknown goal"],
      ["create_project", { idempotencyKey: "repository", name: "Repository", repositoryIds: [missing] }, "repositoryIds"],
      ["get_agent", { actorId: "Second" }, "actorId"],
      ["create_task", { ...create, idempotencyKey: "name", assigneeActorId: "Second" }, "assigneeActorId"],
      ["create_task", { ...create, idempotencyKey: "number", parentTaskId: mine.identifier }, "parentTaskId"],
      ["set_dependencies", { idempotencyKey: "blocker", blockedByTaskIds: [mine.identifier] }, "blockedByTaskIds"],
      ["get_approval", { approvalId: "the plan" }, "approvalId"],
    ];
    try {
      for (const [name, args, reason] of calls) {
        const answer = await tool(name, args);
        expect(answer.status, name).toBe("completed");
        expect(answer.isError, reason ?? name).toBe(reason !== null);
        if (reason) expect(answer.result.error).toContain(reason);
        answers.push(name);
      }
    } catch (error) { failure = error; }
  });
  try {
    const id = await task("Check validation.");
    await expect.poll(() => {
      if (failure) throw failure;
      return answers;
    }, { timeout: 90_000 }).toHaveLength(22);
    await expect.poll(async () => (await send("GET", `/issues/${id}`)).status, { timeout: 60_000 }).toBe("done");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

test("a mode change cannot turn a committed project into a refusal", async ({ instance }) => {
  test.setTimeout(420_000);
  const { task, start, send } = await setup();
  const sql = connect(instance.home);
  const lock = connect(instance.home);
  const args = { idempotencyKey: randomUUID(), name: "Delivery" };
  let current: Promise<string>;
  let states: string[] | undefined;
  let failure: unknown;
  const worker = await start(async ({ tool, receipt }) => {
    try {
      const failures = async () => (await sql`select 1 from heartbeat_run_events
        where payload->>'span'='tool.execute' and payload->>'operation'='create_project'
        and payload->>'outcome'='failed'`).length;
      await tool("create_project", args, async first => {
        // The transaction holds run locks that also gate event persistence.
        // Wait for the commit before reading the timed-out client's trace.
        await expect.poll(async () => (await sql`select 1 from projects where name=${args.name}`).length,
          { timeout: 120_000 }).toBe(1);
        await expect.poll(failures, { timeout: 30_000 }).toBe(1);
        expect((await send("PATCH", `/issues/${await current}`, { workMode: "planning" })).workMode).toBe("planning");
        await tool("create_project", args, async retry => {
          await expect.poll(failures, { timeout: 30_000 }).toBe(2);
          expect((await tool("list_documents", {})).isError).toBe(false);
          states = [(await receipt(first)).status, (await receipt(retry)).status];
        });
      });
    } catch (error) { failure = error; }
  });
  try {
    await assertTestDatabase(sql, instance.home);
    await lock`select pg_advisory_lock(718013)`;
    await sql`create function hold_project() returns trigger language plpgsql as $$
      begin
        -- Keep the write pending past the loopback client's 60s deadline.
        -- The lock times out, but only the lock attempt rolls back.
        perform set_config('lock_timeout', '70s', true);
        begin
          perform pg_advisory_xact_lock(718013);
        exception when lock_not_available then null;
        end;
        return new;
      end $$`;
    await sql`create trigger hold_project before insert on activity_log
      for each row when (new.action='project.created') execute function hold_project()`;
    current = task("Make the project.");
    await current;
    await expect.poll(() => {
      if (failure) throw failure;
      return states;
    }, { timeout: 180_000 }).toBeDefined();
    expect((await sql`select 1 from projects where name=${args.name}`).length).toBe(1);
    expect(states).toEqual(["pending", "pending"]);
  } finally {
    await lock.end();
    await worker.stop();
    await sql.end();
  }
});

test("a failed wake after create_task commits recovers the saved answer on restart", async ({ instance }) => {
  const { task, start, send } = await setup();
  let sql = connect(instance.home);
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
        sql = connect(instance.home);
        await expect.poll(async () => (await sql`select 1 from muse_mailbox_items
          where kind='operation_result' and "references"->>'requestId'=${requestId}`).length, { timeout: 90_000 }).toBe(1);
      });
    } catch (error) {
      failure = error;
      throw error;
    }
  });
  try {
    await failFirstWake(sql, instance.home);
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

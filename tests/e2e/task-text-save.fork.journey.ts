import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type BrowserContext } from "@playwright/test";

// Ours. A page that loses the answer to a save of a task's title or text sends the save again under its id. The route
// writes it once and says that it was a repeat. Two people need a server with real sign-in: the shared one trusts
// every caller as the same person.
test.setTimeout(240_000);

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "task-text-save-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return { origin, config, server, async stop() {
    server.kill("SIGTERM");
    await exited; // The server's folder, with its logs, is kept.
  } };
}

/** A company with its owner and a colleague, each really signed in. */
async function company(browser: Browser, run: (place: {
  send: typeof sendTo; ok: typeof okTo; owner: BrowserContext; colleague: BrowserContext; id: string; prefix: string; origin: string;
}) => Promise<void>) {
  const { origin, config, server, stop } = await authenticatedServer();
  const contexts: BrowserContext[] = [];
  const send: typeof sendTo = (request, method, route, data) => sendTo(request, method, `${origin}/api/${route}`, data);
  const ok: typeof okTo = (request, method, route, data) => okTo(request, method, `${origin}/api/${route}`, data);
  const signedIn = async (name: string) => {
    const context = await browser.newContext({ serviceWorkers: "block", viewport: { width: 1280, height: 900 } });
    contexts.push(context);
    await ok(context.request, "POST", "auth/sign-up/email", { name, email: `${name.toLowerCase()}@example.invalid`, password: randomUUID() });
    return context;
  };
  const accept = (request: APIRequestContext, url: string) =>
    ok(request, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");
    const owner = await signedIn("Writer");
    await accept(owner.request, execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim());
    const { id, issuePrefix } = await ok(owner.request, "POST", "companies", { name: "Saved once" });
    const colleague = await signedIn("Colleague");
    await accept(colleague.request, (await ok(owner.request, "POST", `companies/${id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" })).inviteUrl);
    await run({ send, ok, owner, colleague, id, prefix: issuePrefix, origin });
  } finally {
    await Promise.all(contexts.map(context => context.close()));
    await stop();
  }
}
async function sendTo(request: APIRequestContext, method: "GET" | "POST" | "PATCH", url: string, data?: object) {
  const response = await request.fetch(url, { method, headers: { Origin: new URL(url).origin }, data });
  return { status: response.status(), body: await response.json() };
}
async function okTo(...args: Parameters<typeof sendTo>) {
  const answer = await sendTo(...args);
  expect(answer.status, `${args[1]} ${args[2]}: ${JSON.stringify(answer.body).slice(0, 300)}`).toBeLessThan(300);
  return answer.body;
}

test("a save of the title or text that comes twice is written once", async ({ browser }) => {
  await company(browser, async ({ send, ok, owner, colleague: other, id: companyId }) => {
    const [writer, colleague] = [owner.request, other.request];
    let tasks = 0;
    const newTask = async () => {
      // Each has a title of its own: a second task with a recent open title is answered with the first.
      const start = `Agenda ${tasks += 1}`;
      const { id, identifier } = await ok(writer, "POST", `companies/${companyId}/issues`, { title: start, description: "Notes", status: "backlog" });
      return {
        start, identifier, id,
        save: (who: APIRequestContext, data: object) => send(who, "PATCH", `issues/${id}`, data),
        stored: async () => { const { title, description } = await ok(writer, "GET", `issues/${id}`); return { title, description }; },
        // The task's own record: who changed the title or text, and to what.
        record: async () => ((await ok(writer, "GET", `issues/${id}/activity`)) as { action: string; actorId: string; details: { title?: string; description?: string } }[])
          .filter(entry => entry.action === "issue.updated").map(({ details }) => details.title ?? details.description).reverse(),
      };
    };
    const written = (title: string) => ({ status: 200, body: { title } });
    const repeat = (title: string) => ({ status: 200, body: { title, textSaveRepeated: true, changes: {} } });

    await test.step("the same save twice", async () => {
      const task = await newTask();
      const save = { textSaveId: randomUUID(), title: "Mine", expectedTitle: task.start, description: "My notes", expectedDescription: "Notes" };
      const first = await task.save(writer, save);
      expect(first).toMatchObject(written("Mine"));
      expect(first.body.textSaveRepeated).toBeUndefined();
      expect(await task.save(writer, save)).toMatchObject(repeat("Mine"));
      expect(await task.record()).toEqual(["Mine"]);
    });

    await test.step("again after a colleague put the old title back", async () => {
      const task = await newTask();
      const save = { textSaveId: randomUUID(), title: "Mine", expectedTitle: task.start };
      expect(await task.save(writer, save)).toMatchObject(written("Mine"));
      expect(await task.save(colleague, { title: task.start })).toMatchObject(written(task.start));
      // The answer is the task as it stands, not the title of the save.
      expect(await task.save(writer, save)).toMatchObject(repeat(task.start));
      expect(await task.stored()).toEqual({ title: task.start, description: "Notes" });
      expect(await task.record()).toEqual(["Mine", task.start]);
    });

    await test.step("a refused save has not used its id", async () => {
      const task = await newTask();
      const textSaveId = randomUUID();
      expect(await task.save(writer, { textSaveId, title: "Mine", expectedTitle: "Something else" }))
        .toMatchObject({ status: 409, body: { details: { code: "issue_text_changed" } } });
      const save = { textSaveId, title: "Mine", expectedTitle: task.start };
      const taken = await task.save(writer, save);
      expect(taken).toMatchObject(written("Mine"));
      expect(taken.body.textSaveRepeated).toBeUndefined();
      expect(await task.save(writer, save)).toMatchObject(repeat("Mine"));
    });

    await test.step("the same id with another title or text is refused", async () => {
      const task = await newTask();
      const textSaveId = randomUUID();
      expect(await task.save(writer, { textSaveId, title: "Mine", expectedTitle: task.start })).toMatchObject(written("Mine"));
      for (const other of [{ title: "Another", expectedTitle: "Mine" }, { description: "Other notes", expectedDescription: "Notes" },
        { title: "Mine", expectedTitle: "Mine", description: "Other notes", expectedDescription: "Notes" }]) {
        expect(await task.save(writer, { textSaveId, ...other })).toMatchObject({ status: 409, body: { details: { code: "text_save_id_reused" } } });
      }
      expect(await task.stored()).toEqual({ title: "Mine", description: "Notes" });
      expect(await task.record()).toEqual(["Mine"]);
    });

    await test.step("an id counts for its own person and task only", async () => {
      const [task, other] = [await newTask(), await newTask()];
      const save = { textSaveId: randomUUID(), title: "Mine", expectedTitle: task.start };
      expect(await task.save(writer, save)).toMatchObject(written("Mine"));
      const theirs = { ...save, title: "Theirs", expectedTitle: "Mine" };
      for (const answer of [await task.save(colleague, theirs), await other.save(writer, { ...save, expectedTitle: other.start })]) {
        expect(answer.status).toBe(200);
        expect(answer.body.textSaveRepeated).toBeUndefined();
      }
      expect(await task.save(writer, save)).toMatchObject(repeat("Theirs"));
      expect(await task.save(colleague, theirs)).toMatchObject(repeat("Theirs"));
      expect(await task.record()).toEqual(["Mine", "Theirs"]);
      expect(await other.record()).toEqual(["Mine"]);
    });

    await test.step("copies at the same moment", async () => {
      for (let round = 0; round < 5; round += 1) {
        const task = await newTask();
        const save = { textSaveId: randomUUID(), title: "Mine", expectedTitle: task.start };
        const together = async (copies: number) => {
          const answers = await Promise.all(Array.from({ length: copies }, () => task.save(writer, save)));
          expect(answers.map(answer => answer.status)).toEqual(answers.map(() => 200));
          return answers.filter(answer => !answer.body.textSaveRepeated).length;
        };
        expect(await together(6), "one of them is written").toBe(1);
        expect(await task.save(colleague, { title: task.start })).toMatchObject(written(task.start));
        expect(await together(2), "two repeats write nothing").toBe(0);
        expect(await task.record()).toEqual(["Mine", task.start]);
      }
    });

    await test.step("without an id everything is as before", async () => {
      const task = await newTask();
      const save = { title: "Mine", expectedTitle: task.start };
      expect(await task.save(writer, save)).toMatchObject(written("Mine"));
      expect(await task.save(writer, save)).toMatchObject({ status: 409, body: { details: { code: "issue_text_changed" } } });
      expect(await task.save(colleague, { title: task.start })).toMatchObject(written(task.start));
      const again = await task.save(writer, save);
      expect(again).toMatchObject(written("Mine"));
      expect(again.body.textSaveRepeated).toBeUndefined();
      expect(await task.record()).toEqual(["Mine", task.start, "Mine"]);
    });

    await test.step("concurrent writers without a starting text record the actual prior text", async () => {
      for (const withId of [false, true]) {
        const task = await newTask();
        let previous = "Notes";
        const expected: string[] = [];
        for (let n = 0; n < 6; n++) {
          const texts = [`Section A ${n}`, `Section B ${n}`];
          const answers = await Promise.all([writer, colleague].map((who, i) =>
            task.save(who, { description: texts[i], ...(withId ? { textSaveId: randomUUID() } : {}) })));
          expect(answers.map(answer => answer.status)).toEqual([200, 200]);
          const current = (await task.stored()).description;
          expect(texts).toContain(current);
          expected.push(previous, texts.find(text => text !== current)!);
          previous = current;
        }
        const entries = await ok(writer, "GET", `issues/${task.id}/activity`) as {
          action: string; details: { _previous: { description: string } };
        }[];
        const actual = entries.filter(row => row.action === "issue.updated").map(row => row.details._previous.description);
        expect(actual.sort()).toEqual(expected.sort());
      }
    });

    await test.step("two simultaneous saves can name each other and each has one record", async () => {
      const left = await newTask();
      const right = await newTask();
      const rounds = 20;
      for (let n = 0; n < rounds; n++) {
        const answers = await Promise.all([left, right].map((task, index) =>
          task.save(writer, {
            textSaveId: randomUUID(),
            description: `See ${index ? left.identifier : right.identifier} for part ${n}`,
          })));
        expect.soft(answers.map(answer => answer.status)).toEqual([200, 200]);
      }
      for (const task of [left, right]) {
        expect.soft(await task.record()).toHaveLength(rounds);
        expect.soft((await task.stored()).description).toContain(task === left ? right.identifier : left.identifier);
      }
    });

    await test.step("a saved title starts the task that waited for it, once", async () => {
      const task = await newTask();
      const agent = await ok(writer, "POST", `companies/${companyId}/agents`, {
        name: "Waiting", role: "general", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] },
      });
      const list = await ok(writer, "POST", `companies/${companyId}/record-databases`, { path: "ops/launch", name: "Launch", columns: [] });
      const record = await ok(writer, "POST", `companies/${companyId}/record-databases/${list.id}/records`, { title: "Launch" });
      await ok(writer, "POST", `companies/${companyId}/requirements`, {
        scope: "record_local", localRecordId: record.id, key: "title_ready", title: "The agenda is ready", kind: "state",
        predicate: { kind: "task", issueId: task.id, cel: "issue.title == 'Ready'" },
      });
      const conditions = async () => (await ok(writer, "GET", `companies/${companyId}/records/${record.id}/requirements`)).requirements;
      const [condition] = await conditions();
      expect(condition.outcome).toBe("unmet");
      const { tasks: [waiting] } = await ok(writer, "POST", `companies/${companyId}/coordination/tasks`, {
        tasks: [{ title: "Send the invitations", assigneeAgentId: agent.id, blockedByRecordRequirementIds: [condition.id] }],
      });
      const runs = async () => (await ok(writer, "GET", `issues/${waiting.issueId}/runs`)).length;
      expect(await runs()).toBe(0);
      const save = { textSaveId: randomUUID(), title: "Ready", expectedTitle: task.start };
      expect(await task.save(writer, save)).toMatchObject(written("Ready"));
      expect((await conditions())[0].outcome).toBe("met");
      // Asked at once: a sweep would find the task as well, but only some time later.
      expect(await runs()).toBe(1);
      expect(await task.save(writer, save)).toMatchObject(repeat("Ready"));
      expect(await runs()).toBe(1);
    });

    await test.step("an id goes with title and text only", async () => {
      const task = await newTask();
      for (const data of [{}, { expectedTitle: task.start }, { expectedDescription: "Notes" }]) {
        expect(await task.save(writer, { textSaveId: randomUUID(), ...data })).toMatchObject({ status: 422 });
      }
      expect(await task.record()).toEqual([]);
      expect(await task.save(writer, { textSaveId: randomUUID(), title: "Mine", priority: "high" })).toMatchObject({ status: 422 });
      expect(await task.stored()).toEqual({ title: task.start, description: "Notes" });
    });
  });
});

test("words stay on the page while the right to edit goes and comes back", async ({ browser }) => {
  await company(browser, async ({ ok, owner, colleague, id: companyId, prefix, origin }) => {
    const members = await ok(owner.request, "GET", `companies/${companyId}/members`);
    const member = (members.members ?? members).find((entry: object) => JSON.stringify(entry).includes("colleague@example.invalid"));
    const role = (membershipRole: string | null) => ok(owner.request, "PATCH", `companies/${companyId}/members/${member.id}`, { membershipRole });
    const issue = await ok(owner.request, "POST", `companies/${companyId}/issues`, { title: "Agenda", description: "Notes", status: "backlog" });
    const stored = async () => { const { title, description } = await ok(owner.request, "GET", `issues/${issue.id}`); return { title, description }; };
    const page = await colleague.newPage();
    const dialog = page.getByRole("dialog", { name: "Task title and text" });
    const text = dialog.locator('[contenteditable="true"]');
    const title = dialog.getByRole("textbox", { name: "Task title" });
    const card = page.getByTestId("task-title-card");
    const open = async () => { await card.getByRole("button", { name: "Open title and text" }).click(); await expect(dialog).toBeVisible(); };
    const back = async () => { await dialog.getByRole("button", { name: "Back to task" }).click(); await expect(dialog).toHaveCount(0); };
    await page.goto(`${origin}/${prefix}/issues/${issue.identifier}`);
    await expect(card).toBeVisible({ timeout: 30_000 });
    await open();
    await text.click();
    await page.keyboard.press("Control+End");
    await page.keyboard.type(" and a long thought");
    await expect(text).toHaveText("Notes and a long thought");
    await role("viewer");
    await back(); // Refused, and the page learns why.
    await expect(card.getByText("Draft", { exact: true })).toBeVisible();
    await open();
    await expect(dialog.getByText("You can only read this task.")).toBeVisible();
    await expect(dialog.getByText("Notes and a long thought")).toBeVisible();
    await expect(dialog.getByTestId("task-text-status")).toHaveText("Not saved");
    expect(await stored()).toEqual({ title: "Agenda", description: "Notes" });

    await role("operator");
    // The page asks again when the person comes back to its window, once its last answer has aged.
    await expect(async () => {
      await page.evaluate(() => { for (const target of [document, window]) target.dispatchEvent(new Event("visibilitychange")); window.dispatchEvent(new Event("focus")); });
      await expect(text).toHaveText("Notes and a long thought", { timeout: 1_000 });
    }).toPass({ timeout: 60_000 });
    await expect.poll(stored).toEqual({ title: "Agenda", description: "Notes and a long thought" });
    await title.fill("New words");
    await back();
    await expect.poll(stored).toEqual({ title: "New words", description: "Notes and a long thought" });
    await expect(card.getByText("Draft", { exact: true })).toHaveCount(0);

    await test.step("a member without a role writes, and a viewer's own request is refused", async () => {
      const reload = async () => {
        const learned = page.waitForResponse(r => new URL(r.url()).pathname === "/api/cli-auth/me" && r.ok());
        await page.reload();
        await learned;
        await open();
      };
      await role(null);
      await reload();
      await title.fill("Without a role");
      await text.click();
      await page.keyboard.press("Control+End");
      await page.keyboard.type(", and more");
      await back();
      const written = { title: "Without a role", description: "Notes and a long thought, and more" };
      await expect.poll(stored).toEqual(written);
      await role("viewer");
      await reload();
      await expect(dialog.getByText("You can only read this task.")).toBeVisible();
      await expect(title).toHaveCount(0);
      const refused = await sendTo(colleague.request, "PATCH", `${origin}/api/issues/${issue.id}`, { title: "From a viewer" });
      expect(refused.status).toBe(403);
      expect(await stored()).toEqual(written);
    });
  });
});

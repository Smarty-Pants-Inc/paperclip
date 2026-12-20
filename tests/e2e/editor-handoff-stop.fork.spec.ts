import {
  test,
  expect,
  type APIRequestContext,
  type APIResponse,
} from "@playwright/test";

async function json(response: APIResponse) {
  const text = await response.text();
  expect(response.ok(), `${response.url()}: ${response.status()} ${text}`).toBe(
    true,
  );
  return JSON.parse(text);
}
async function task(
  request: APIRequestContext,
  companyId: string,
  data: Record<string, unknown>,
) {
  return json(
    await request.post(`/api/companies/${companyId}/issues`, {
      data: { title: "Composer stop acceptance", status: "backlog", ...data },
    }),
  );
}
async function running(
  request: APIRequestContext,
  issueId: string,
  adapter: "process" | "paperclip_runner",
) {
  let run:
    | { id: string; status: string; runtimeMode?: string; processPid?: number }
    | undefined;
  await expect
    .poll(
      async () => {
        const runs = await json(
          await request.get(`/api/issues/${issueId}/live-runs`),
        );
        run = runs.find(
          (candidate: { status: string }) => candidate.status === "running",
        );
        return !!run;
      },
      { timeout: 30_000 },
    )
    .toBe(true);
  let fullRun = await json(await request.get(`/api/heartbeat-runs/${run!.id}`));
  await expect
    .poll(
      async () => {
        fullRun = await json(
          await request.get(`/api/heartbeat-runs/${run!.id}`),
        );
        return fullRun.runtimeMode;
      },
      { timeout: 15_000 },
    )
    .toBe(adapter === "process" ? "legacy" : "native");
  if (adapter === "process") {
    await expect
      .poll(
        async () => {
          fullRun = await json(
            await request.get(`/api/heartbeat-runs/${run!.id}`),
          );
          return fullRun.processPid;
        },
        { timeout: 15_000 },
      )
      .toBeTruthy();
  }
  return fullRun;
}

const processConfig = {
  command: process.execPath,
  args: ["-e", "console.log('stop fixture ready'); setInterval(() => console.log('working'), 200);"],
  // The child only runs this script; server-only fixture loaders must not follow NODE_OPTIONS.
  env: { NODE_OPTIONS: "" },
  graceSec: 1,
};

test.setTimeout(120_000);

test.describe("Typing while the message editor loads", () => {
  test.use({ serviceWorkers: "block" });

  for (const scenario of ["reference caret", "mention Enter", "Shift+Enter", "restored draft"] as const) {
    test(scenario, async ({ page, request }) => {
      const company = await json(await request.post("/api/companies", { data: { name: "Editor handoff" } }));
      const api = `/api/companies/${company.id}`;
      const agent = await json(await request.post(`${api}/agents`, { data: {
        name: "Prefix", adapterType: "process", adapterConfig: { command: "true" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
      } }));
      const chat = await json(await request.post(`${api}/chats/${agent.id}`, { data: {} }));
      const settings = "/api/instance/settings/experimental";
      const { enableLegacyComposerSubmit } = await json(await request.get(settings));
      const input = page.getByTestId("task-chat-composer-input");
      const shell = input.locator("textarea");
      const rich = input.locator('[contenteditable="true"]');
      const url = `/${company.issuePrefix}/chats/${agent.id}`;
      const posts: string[] = [];
      page.on("request", req => {
        if (req.method() === "POST" && req.url().endsWith("/comments")) posts.push(req.postDataJSON().body);
      });
      let release!: () => void;
      const hold = new Promise<void>(resolve => { release = resolve; });
      try {
        await json(await request.patch(settings, { data: { enableLegacyComposerSubmit: false } }));
        if (scenario === "restored draft") {
          await page.goto(url, { waitUntil: "domcontentloaded" });
          await rich.focus();
          await page.keyboard.type("Restored draft");
          await expect.poll(() => page.evaluate(() => Object.values(sessionStorage).includes("Restored draft"))).toBe(true);
        }
        await page.route("**/MarkdownEditor-*.js", async route => {
          await hold;
          if (scenario === "restored draft") await route.abort("failed");
          else await route.continue();
        });
        await page.goto(url, { waitUntil: "domcontentloaded" });
        await shell.focus();
        let expected: string;
        if (scenario === "reference caret") {
          const draft = "see [ABC-123](/issues/ABC-123) here";
          await page.keyboard.type(draft);
          await shell.evaluate(field => (field as HTMLTextAreaElement).setSelectionRange(8, 8));
          const downloaded = page.waitForEvent("requestfinished", req => req.url().includes("/MarkdownEditor-"));
          release();
          // Even after the editor loads and the draft is saved, an inside
          // caret must not snap to the far side of an atomic task chip.
          await downloaded;
          await expect.poll(() => page.evaluate(() => Object.values(sessionStorage))).toContain(draft);
          await expect(shell).toBeFocused();
          await page.keyboard.type("X");
          expected = "see [ABCX-123](/issues/ABC-123) here";
        } else if (scenario === "mention Enter") {
          await page.keyboard.type("@pre");
          await page.keyboard.press("Enter");
          release();
          await expect(rich.locator("a")).toHaveText("@Prefix");
          expect(posts).toEqual([]);
          return;
        } else if (scenario === "Shift+Enter") {
          await page.keyboard.type("- one");
          await page.keyboard.press("Shift+Enter");
          await page.keyboard.type("two");
          release();
          await expect(rich).toBeFocused();
          expected = "- one\ntwo";
        } else {
          await expect(shell).toHaveValue("Restored draft");
          await shell.evaluate(field => (field as HTMLTextAreaElement).setSelectionRange(13, 13));
          const documents: string[] = [];
          page.on("request", req => { if (req.isNavigationRequest()) documents.push(req.url()); });
          const failed = page.waitForEvent("requestfailed", req => req.url().includes("/MarkdownEditor-"));
          release();
          await failed;
          await expect(shell).toBeFocused();
          await page.keyboard.type("X");
          expected = "Restored drafXt";
          expect(documents).toEqual([]);
        }
        await page.keyboard.press("Enter");
        await expect.poll(async () => {
          const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
          return comments.map((comment: { body: string }) => comment.body);
        }).toEqual([expected]);
        expect(posts).toEqual([expected]);
      } finally {
        release();
        await json(await request.patch(settings, { data: { enableLegacyComposerSubmit } }));
        await request.delete(api);
      }
    });
  }
});

test.describe("Stop while the message editor loads", () => {
  test.use({ serviceWorkers: "block" });

  for (const scenario of ["repeated text", "next keystroke", "edit and blur"] as const) {
    test(scenario, async ({ page, request }) => {
      const company = await json(await request.post("/api/companies", { data: { name: "Returning drafts" } }));
      const api = `/api/companies/${company.id}`;
      const agent = await json(await request.post(`${api}/agents`, { data: {
        name: "Reader", adapterType: "process", adapterConfig: processConfig,
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
      } }));
      const chat = await json(await request.post(`${api}/chats/${agent.id}`, { data: {} }));
      // Occupy the agent's one slot. Stop returns a queued message it hasn't taken yet.
      const blocker = await task(request, company.id, { status: "todo", assigneeAgentId: agent.id });
      const live = async (id: string) => json(await request.get(`/api/issues/${id}/live-runs`));
      const input = page.getByTestId("task-chat-composer-input");
      const shell = input.locator("textarea");
      const rich = input.locator('[contenteditable="true"]');
      const repeated = scenario === "repeated text";
      const draft = repeated ? "abab" : "draft";
      const message = repeated ? "abab" : "returned";
      const queue = async () => {
        await json(await request.post(`/api/issues/${chat.id}/comments`, {
          data: { body: message, clientRequestId: crypto.randomUUID() },
        }));
        await expect.poll(async () => (await live(chat.id))[0]?.status).toBe("queued");
      };
      let upgrade!: () => void;
      const downloading = new Promise<void>(resolve => { upgrade = resolve; });
      try {
        await running(request, blocker.id, "process");
        await queue();
        await page.route("**/MarkdownEditor-*.js", async route => {
          await downloading;
          await route.continue();
        });
        await page.goto(`/${company.issuePrefix}/chats/${agent.id}`, { waitUntil: "domcontentloaded" });
        await expect(shell).toBeEditable();
        await shell.fill(draft);
        await shell.evaluate(el => (el as HTMLTextAreaElement).setSelectionRange(2, 2));
        const stop = page.getByTestId("task-chat-composer-stop");
        let prefix = "";
        const returnMessage = async () => {
          if (prefix) await queue();
          // Activate without moving the draft caret to the button.
          await expect(stop).toBeEnabled();
          await stop.evaluate(button => (button as HTMLButtonElement).click());
          prefix += `${message}\n\n`;
        };
        for (let i = 0; i < (repeated ? 2 : 1); i++) {
          await returnMessage();
          await expect(shell).toHaveValue(prefix + draft);
          expect(await shell.evaluate(el => (el as HTMLTextAreaElement).selectionStart)).toBe(prefix.length + 2);
        }
        if (!repeated) await page.keyboard.type("X");
        if (scenario === "edit and blur") await shell.blur();
        upgrade();
        await expect(rich).toBeEditable();
        await rich.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => resolve())));
        if (scenario === "edit and blur") await expect(rich).not.toBeFocused();
        else await expect(rich).toBeFocused();
        if (repeated) await page.keyboard.type("X");
        const typed = draft.slice(0, 2) + "X" + draft.slice(2);
        await expect.poll(() => rich.innerText()).toBe(prefix + typed);
        if (repeated) {
          // A return after the swap goes to the live rich editor at the same caret.
          await returnMessage();
          await expect.poll(() => rich.innerText()).toBe(prefix + typed);
          await page.keyboard.type("Y");
          await expect.poll(() => rich.innerText()).toBe(prefix + "abXYab");
        }
      } finally {
        upgrade();
        for (const issue of [chat, blocker]) {
          for (const run of await live(issue.id)) {
            await json(await request.post(`/api/heartbeat-runs/${run.id}/cancel`));
          }
        }
      }
    });
  }
});

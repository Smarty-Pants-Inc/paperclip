import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

test.describe("Classic task comments", () => {
  test.use({ serviceWorkers: "block", permissions: ["clipboard-read", "clipboard-write"] });

  for (const { name, start, end, stored } of [
    { name: "caret inside bold", start: 3, end: 3, stored: "**RepXort**: value" },
    { name: "Select All", start: 0, end: 13, stored: "**X**" },
    { name: "selection spanning bold and plain text", start: 3, end: 9, stored: "**RepX**alue" },
  ]) test(`rich paste: ${name} before and after the editor loads`, async ({ page, request }) => {
    const company = await json(await request.post("/api/companies", { data: { name: "Description paste" } }));
    const api = `/api/companies/${company.id}`;
    const preferences = `${api}/workspace-preferences/me`;
    const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
    try {
      await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled: true } }));
      for (const beforeRelease of [false, true]) {
        const issue = await json(await request.post(`${api}/issues`, {
          data: { title: beforeRelease ? "Edit before conversion" : "Edit after conversion", status: "backlog" },
        }));
        let release!: () => void;
        const hold = new Promise<void>(resolve => { release = resolve; });
        await page.route("**/MarkdownEditor-*.js", async route => {
          await hold;
          await route.continue();
        }, { times: 1 });
        try {
          await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`, { waitUntil: "domcontentloaded" });
          await page.getByRole("button", { name: "Add body", exact: true }).first().click();
          const shell = page.locator('textarea[aria-label="Task body"]');
          await shell.focus();
          await page.evaluate(() => navigator.clipboard.write([new ClipboardItem({
            "text/plain": new Blob(["Report: value"], { type: "text/plain" }),
            "text/html": new Blob(["<b>Report</b>: value"], { type: "text/html" }),
          })]));
          await page.keyboard.press("Control+v");
          await expect(shell).toHaveValue("Report: value");
          if (start === 0) await page.keyboard.press("Control+a");
          else await shell.evaluate((field, range) => {
            (field as HTMLTextAreaElement).setSelectionRange(range.start, range.end);
          }, { start, end });
          if (beforeRelease) await page.keyboard.type("X");
          release();
          // The task's message field uses the same editor module. Its live
          // root confirms the download has finished even if the body must
          // stay native to avoid splitting a formatting delimiter.
          await expect(page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]')).toBeEditable();
          await expect(shell).toBeFocused();
          if (!beforeRelease) await page.keyboard.type("X");
          await page.keyboard.press("Control+Enter");
          await expect.poll(async () => (await json(await request.get(`/api/issues/${issue.id}`))).description)
            .toBe(stored);
        } finally {
          release();
        }
      }
    } finally {
      await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled } }));
      await request.delete(api);
    }
  });

  test("selection and a submitted rich paste survive the editor handoff", async ({ page, request, context }) => {
    const company = await json(await request.post("/api/companies", { data: { name: "Comment handoff" } }));
    const preferences = `/api/companies/${company.id}/workspace-preferences/me`;
    const settings = "/api/instance/settings/experimental";
    const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
    const { enableClassicTaskInterface, enableLegacyComposerSubmit } = await json(await request.get(settings));
    let release!: () => void;
    const typing = new Promise<void>(resolve => { release = resolve; });
    try {
      await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled: false } }));
      await json(await request.patch(settings, { data: { enableClassicTaskInterface: true, enableLegacyComposerSubmit: false } }));
      const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
        data: { title: "Review the report", description: "Add a comment", status: "backlog" },
      }));
      const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
        name: "Reader", adapterType: "process", adapterConfig: { command: "true" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
      } }));
      const reply = await json(await request.post(`/api/companies/${company.id}/issues`, {
        data: { title: "Send the report", description: "Rich paste", status: "backlog", assigneeAgentId: agent.id },
      }));
      const second = await context.newPage();
      await context.route("**/MarkdownEditor-*.js", async route => {
        await typing;
        await route.continue();
      });
      await Promise.all([
        page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`, { waitUntil: "domcontentloaded" }),
        second.goto(`/${company.issuePrefix}/issues/${reply.identifier}`, { waitUntil: "domcontentloaded" }),
      ]);
      await page.bringToFront();
      const composer = page.getByTestId("issue-chat-composer");
      const shell = composer.locator("textarea");
      await expect(shell).toBeEditable();
      await shell.fill("Alpha");
      await page.keyboard.type("Bravo");
      await expect(shell).toHaveValue("AlphaBravo");
      await shell.evaluate(el => (el as HTMLTextAreaElement).setSelectionRange(5, 10, "backward"));

      // Both tabs wait for the same real chunk. Enter cannot post the
      // clipboard's plain flavor before the rich conversion is available.
      const paste = second.getByTestId("issue-chat-composer");
      await second.bringToFront();
      await paste.locator("textarea").focus();
      await second.evaluate(() => navigator.clipboard.write([new ClipboardItem({
        "text/plain": new Blob(["Report: value"], { type: "text/plain" }),
        "text/html": new Blob(["<b>Report</b>: value"], { type: "text/html" }),
      })]));
      const posts: string[] = [];
      second.on("request", req => {
        if (req.method() === "POST" && req.url().endsWith("/comments")) posts.push(req.postDataJSON().body);
      });
      await second.keyboard.press("Control+v");
      await second.keyboard.press("Enter");
      await expect(paste.getByRole("button", { name: "Posting..." })).toBeDisabled();
      expect(posts).toEqual([]);
      release();
      await expect.poll(async () => {
        const comments = await json(await request.get(`/api/issues/${reply.id}/comments`));
        return comments.map((comment: { body: string }) => comment.body);
      }).toEqual(["**Report**: value"]);
      expect(posts).toEqual(["**Report**: value"]);
      await page.bringToFront();
      const rich = composer.locator('[contenteditable="true"]');
      await expect(rich).toBeFocused();
      await expect(rich).toHaveText("AlphaBravo");
      expect(await rich.evaluate(() => {
        const range = window.getSelection();
        return [range?.anchorOffset, range?.focusOffset];
      })).toEqual([10, 5]);
      await page.keyboard.type("X");
      await expect(rich).toHaveText("AlphaX");
    } finally {
      release();
      await json(await request.patch(settings, { data: { enableClassicTaskInterface, enableLegacyComposerSubmit } }));
      await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled } }));
      await request.delete(`/api/companies/${company.id}`);
    }
  });
});

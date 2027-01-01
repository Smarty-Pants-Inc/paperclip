import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Agents read the stored Markdown, not the rendered answer. Check both.
test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

const query = "https://a.b/?x=1&y=2";
const pathUrl = "https://example.test/a~b~c";
const pathLink = `[${pathUrl.replaceAll("~", "\\~")}](${pathUrl})`;
const samples = [
  "Q&A card", "AT&T", "R&D [draft]", "5 * 3", "~5 min", "1 < 2 > 0",
  "a & b && c", "a_b_c", "x = y", query,
];
const addresses = "Try https://a.de, then https://b.de.";
const rich = "**bold** and [guide](https://a.de) with `x = y`\n\n* item\n\n> quoted";

async function createTask(request: APIRequestContext, company: { id: string; issuePrefix: string }) {
  const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
    title: "Typed answers", status: "todo", assigneeUserId: null,
  } }));
  return { api: `/api/issues/${task.id}`, route: `/${company.issuePrefix}/issues/${task.identifier}` };
}

async function submit(page: Page, request: APIRequestContext, api: string, id: string) {
  // The composer closes optimistically. Wait for the write before reading the server.
  const response = page.waitForResponse(r => r.url().endsWith(`/interactions/${id}/respond`) && r.request().method() === "POST");
  await page.getByRole("button", { name: "Submit answers", exact: true }).click();
  expect((await response).ok()).toBe(true);
  const stored = (await json(await request.get(`${api}/interactions`))).find((c: { id: string }) => c.id === id);
  expect(stored.status).toBe("answered");
  return stored.result.answers as Array<{ questionId: string; otherText: string }>;
}

for (const [device, viewport] of Object.entries({
  desktop: { width: 1440, height: 900 },
  phone: { width: 390, height: 844 },
})) {
  test.describe(device, () => {
    test.use({ viewport });

    for (const mode of ["text", "other"]) {
      test(`${mode} answers retain typed punctuation and link destinations`, async ({ page, request }) => {
        const f = await setup(request);
        try {
          const { api, route } = await createTask(request, f.company);
          const cases = samples.map(typed => ({ typed, stored: typed }));
          const revisit = "Now See " + pathUrl;
          cases.splice(1, 0, { typed: revisit, stored: "Now See " + pathLink });
          if (mode === "text") cases.push(
            { typed: "Q&A &copy; &reg; &amp; &lt; &gt; &quot; &apos; &nbsp;",
              stored: "Q&A \\&copy; \\&reg; \\&amp; \\&lt; \\&gt; \\&quot; \\&apos; \\&nbsp;" },
            { typed: addresses, stored: addresses },
            { typed: "jo@a.de", stored: "jo@a.de" },
            // The editor links www to HTTPS; a bare www would point to HTTP.
            { typed: "www.a.de", stored: "[www.a.de](https://www.a.de)" },
            { typed: "&copy; 2026", stored: "\\&copy; 2026" },
          );
          const questions = cases.map((_, i) => ({
            id: `sample${i}`, prompt: `Example ${i + 1}?`, required: true,
            ...(mode === "text" ? { answerMode: "text" } : {
              answerMode: "single_select", options: [{ id: "none", label: "None" }], customAnswer: { enabled: true },
            }),
          }));
          const card = await json(await request.post(`${api}/interactions`, { data: {
            kind: "ask_user_questions", title: "Examples", continuationPolicy: "none",
            payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions } },
          } }));
          await page.goto(route);
          const box = page.getByTestId(`question-${mode}-answer-composer`);
          const input = box.locator('[contenteditable="true"]');
          for (const [i, { typed }] of cases.entries()) {
            await expect(page.getByText(questions[i]!.prompt, { exact: true }).last()).toBeVisible({ timeout: 45_000 });
            if (mode === "other") await page.getByRole("radio", { name: "Other" }).click();
            await box.click();
            await expect(input).toBeFocused();
            const draft = i === 0 ? "First draft" : typed === revisit ? "See " + pathUrl : typed;
            await page.keyboard.type(draft);
            if (i === 0 || typed === revisit) {
              await page.getByRole("button", { name: "Next", exact: true }).click();
              await page.getByRole("button", { name: "Previous question" }).click();
              if (typed === revisit) {
                await expect(input.locator("a")).toHaveAttribute("href", pathUrl);
                await input.press("Control+Home");
                await page.keyboard.type("Now ");
              } else {
                await expect(input).toHaveText(draft);
                await input.press("Control+a");
                await page.keyboard.type(typed);
              }
            }
            await expect(input).toHaveText(typed);
            if (typed === query) await expect(input.locator("a")).toHaveAttribute("href", query);
            if (i < cases.length - 1) await page.getByRole("button", { name: "Next", exact: true }).click();
          }
          const answers = await submit(page, request, api, card.id);
          await expect(box).toHaveCount(0);
          expect(answers).toHaveLength(cases.length);
          expect.soft(Object.fromEntries(answers.map(a => [a.questionId, a.otherText])))
            .toEqual(Object.fromEntries(questions.map(({ id }, i) => [id, cases[i]!.stored])));
          for (const { typed } of cases) await expect(page.getByText(typed, { exact: true }).last()).toBeVisible();
          await expect(page.getByRole("link", { name: pathUrl, exact: true }).last()).toHaveAttribute("href", pathUrl);
          await expect(page.getByRole("link", { name: query, exact: true }).last()).toHaveAttribute("href", query);
          if (mode === "text") {
            for (const [name, href] of [
              ["jo@a.de", "mailto:jo@a.de"], ["www.a.de", "https://www.a.de"],
              ["https://a.de", "https://a.de"], ["https://b.de", "https://b.de"],
            ] as const) {
              await expect(page.getByRole("link", { name, exact: true }).last()).toHaveAttribute("href", href);
            }
          }
        } finally { await f.restore(); }
      });
    }

    test("ordinary bracketed prose does not disable cleanup across paragraphs", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const { api, route } = await createTask(request, f.company);
        const initialText = Array.from({ length: 200 }, (_, i) =>
          `Paragraph ${i} Q&A ${"ordinary words ".repeat(12)}end`).join("\n\n") + "\n\nPlan [draft]: Q&A";
        const card = await json(await request.post(`${api}/interactions`, { data: {
          kind: "ask_user_questions", title: "Long answer", continuationPolicy: "none",
          payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [
            { id: "long", prompt: "Edit the first word", required: true, answerMode: "text", initialText },
          ] } },
        } }));
        await page.goto(route);
        const input = page.getByTestId("question-text-answer-composer").locator('[contenteditable="true"]');
        await expect(input).toContainText("Plan [draft]", { timeout: 45_000 });
        await input.press("Control+Home");
        await page.keyboard.type("Now ");
        const [answer] = await submit(page, request, api, card.id);
        expect(answer!.otherText.match(/Q&A/g) ?? []).toHaveLength(201);
        expect(answer!.otherText).toBe("Now " + initialText);
      } finally { await f.restore(); }
    });

    test("editing a formatted answer keeps its structure and named link", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const { api, route } = await createTask(request, f.company);
        const card = await json(await request.post(`${api}/interactions`, { data: {
          kind: "ask_user_questions", title: "Formatting", continuationPolicy: "none",
          payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [
            { id: "format", prompt: "Edit this answer", required: true, answerMode: "text", initialText: "See " + rich },
          ] } },
        } }));
        await page.goto(route);
        const input = page.getByTestId("question-text-answer-composer").locator('[contenteditable="true"]');
        await expect(input).toContainText("bold", { timeout: 45_000 });
        await input.press("Control+Home");
        await page.keyboard.type("Q&A");
        await page.keyboard.press("Enter");
        await page.keyboard.type("Now ");
        const answers = await submit(page, request, api, card.id);
        await expect(input).toHaveCount(0);
        expect(answers[0]!.otherText).toBe("Q&A\n\nNow See " + rich);
        const answer = page.locator(".tc-question-markdown").filter({ hasText: "Now See" }).last();
        await expect(answer.locator("strong")).toHaveText("bold");
        await expect(answer.locator("li")).toHaveText("item");
        await expect(answer.locator("blockquote")).toHaveText("quoted");
        await expect(answer.getByRole("link", { name: "guide" })).toHaveAttribute("href", "https://a.de");
        await expect(answer.locator("code")).toHaveText("x = y");
      } finally { await f.restore(); }
    });

    test("two document saves clean prose but preserve code, HTML and meaningful escapes", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const { api, route } = await createTask(request, f.company);
        const url = `${api}/documents/notes`;
        const literal = "Q\\&A \\* \\[draft] \\~5";
        const suffix = " and \\&copy; with `" + literal + "` and \\_\\_init\\_\\_."
          + "\n\n```txt\n" + literal + "\n```\n\n<!-- Q\\&A -->";
        const link = "[https://a.de](https://a.de)";
        const keep = [
          pathLink + ".", '[https://a.de](https://a.de "title")', "word" + link, "[ftp://a.de](ftp://a.de)",
          "[https://a.de/\\&copy;](https://a.de/\\&copy;)", "[www.a.de](https://www.a.de)",
        ].join(" ");
        const before = `\n\n(${link}) **https://a.de** ${keep}\n\n* ${link}`;
        const after = `\n\n(https://a.de) **https://a.de** ${keep}\n\n* https://a.de`;
        await json(await request.put(url, { data: {
          title: "Notes", format: "markdown", body: "Old Q\\&A" + suffix + before, baseRevisionId: null,
        } }));
        await page.addInitScript(() => localStorage.setItem("paperclip:panel-visible", "true"));
        await page.goto(route);
        await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 45_000 });
        await page.getByRole("button", { name: "Show properties", exact: true }).click();
        const panel = device === "phone" ? page.getByTestId("mobile-task-side-panel") : page.locator("aside");
        await panel.getByRole("option", { name: "Artifacts", exact: true }).click();
        const doc = panel.locator("#document-notes");
        const editor = doc.locator('.paperclip-mdxeditor-content[contenteditable="true"]');
        for (const word of ["New", "Old"]) {
          await doc.getByRole("button", { name: "Document actions", exact: true }).click();
          await page.getByRole("menuitem", { name: "Edit document", exact: true }).click();
          await editor.press("Control+Home");
          await page.keyboard.press("Control+Shift+ArrowRight");
          const saved = page.waitForResponse(r => r.url().endsWith(url) && r.request().method() === "PUT" && r.ok());
          await page.keyboard.insertText(word);
          await saved;
          await editor.blur();
          await expect(editor).toHaveCount(0);
          expect.soft((await json(await request.get(url))).body).toBe(word + " Q&A" + suffix + after);
        }
      } finally { await f.restore(); }
    });
  });
}

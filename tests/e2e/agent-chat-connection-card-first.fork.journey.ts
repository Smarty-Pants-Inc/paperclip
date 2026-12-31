import { expect, test } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(180_000);
// The app's service worker would fetch the held file out of this test's reach.
test.use({ serviceWorkers: "block" });

// The agent's own run asks for Notion with its connection tools, as any agent does.
const ASK_FOR_NOTION = `
const post = async (url, body) => {
  const response = await fetch(url, { method: "POST", headers: { authorization: "Bearer " + process.env.PAPERCLIP_RUNTIME_TOOLS_TOKEN, "content-type": "application/json" }, body: JSON.stringify(body) });
  if (!response.ok) throw new Error(await response.text());
  return response.json();
};
await post(process.env.PAPERCLIP_RUNTIME_TOOLS_CONNECTIONS_SEARCH_URL, { query: "notion" });
const result = await post(process.env.PAPERCLIP_RUNTIME_TOOLS_CONNECTION_REQUEST_URL, { service: "notion" });
if (result.state !== "needs_user_action") throw new Error("Expected a connection card");
`;

// Text of the setup flow itself. It finds the file that holds the flow, however a build names or groups its files.
const SETUP_TEXT = "Pick the app you want your agents to use.";

// A chat with a card waits for the card's code before it shows. The connection setup flow opens later, from a button
// in the card, so its code must not be part of that wait.
test("a chat shows its connection card before the setup code, and the card's button loads and opens the setup", async ({ page, request }) => {
  const f = await setup(request);
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  try {
    await json(await request.patch(`/api/agents/${f.agent.id}`, { data: {
      adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", ASK_FOR_NOTION] }, replaceAdapterConfig: true,
    } }));
    await page.goto(f.route);
    await send(page, "Read our Notion pages.");
    const connect = page.getByRole("button", { name: /^Connect/ });
    await expect(connect).toBeVisible({ timeout: 60_000 });

    // Every script that the page asks for, in order, and the one that holds the setup flow once its content is known.
    const asked: string[] = [];
    let setupFile: string | undefined;
    await page.route(/\/assets\/[^/]+\.js$/, async route => {
      const file = new URL(route.request().url()).pathname;
      asked.push(file);
      const response = await route.fetch();
      const body = await response.text();
      if (body.includes(SETUP_TEXT)) { setupFile = file; await held; }
      await route.fulfill({ response, body });
    });
    await page.reload();
    await expect(connect).toBeVisible({ timeout: 45_000 });
    const askedBeforeClick = [...asked];

    const dialog = page.getByRole("dialog");
    await connect.click();
    await expect.poll(() => setupFile).toBeDefined();
    expect(askedBeforeClick, "the setup flow's file, before the person opens the setup").not.toContain(setupFile);
    await expect(dialog.getByText("Loading connection options…")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(dialog).toHaveCount(0);

    release();
    await connect.click();
    await expect(dialog.getByText("Loading connection options…")).toHaveCount(0);
    // A heading of the setup flow itself. The dialog's own title is there while the flow is still loading.
    await expect(dialog.getByRole("heading", { name: "Connect Notion to Paperclip", exact: true })).toBeVisible();
  } finally { release(); await f.restore(); }
});

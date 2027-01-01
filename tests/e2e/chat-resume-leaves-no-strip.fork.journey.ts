import { expect, test, type Route } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

// A person's agent is paused while they are in its chat, and they press "Resume agent". The notice goes, and so must
// the room it took: the messages are as tall as they were before, and the newest reply can still be scrolled clear of
// the message box. The page may hold on to "paused, resuming" for a while (a long resume, or an older read of the
// agents that arrives late), and the notice then draws nothing.
for (const size of [{ name: "desktop", width: 1280, height: 900 }, { name: "phone", width: 390, height: 844 }]) {
  test(`${size.name}: after Resume no empty strip stays above the message box`, async ({ page, request }) => {
    test.setTimeout(240_000);
    const f = await setup(request);
    try {
      let idleHeard = false;
      page.on("websocket", socket => socket.on("framereceived", ({ payload }) => {
        const event = JSON.parse(String(payload));
        if (event.type === "agent.status" && event.payload.agentId === f.agent.id && event.payload.status === "idle") idleHeard = true;
      }));
      await page.setViewportSize(size);
      await page.goto(f.route);
      // A chat longer than the screen, so that its end lies where the message box floats.
      const words = "Some more made-up words to fill the chat. ".repeat(6).trim();
      const replies = 6;
      for (let sent = 1; sent <= replies; sent++) {
        await send(page, `Made-up message ${sent}. ${words}`);
        await idle(request, f.chatPath, sent);
        await expect(page.getByText(`Reply generation 0: Made-up message ${sent}.`)).toBeVisible();
      }
      const messages = page.getByTestId("task-chat-scroller");
      const height = () => messages.evaluate(element => element.clientHeight);
      const before = await height();
      const newestReply = page.getByText(`Reply generation 0: Made-up message ${replies}.`);
      // Scrolled to the very end: how far the newest reply reaches under the message box.
      const hidden = async () => {
        await messages.evaluate(element => { element.scrollTop = element.scrollHeight; });
        const reply = (await newestReply.boundingBox())!;
        const composer = (await page.getByTestId("task-chat-composer-dock").boundingBox())!;
        return Math.max(0, Math.round(reply.y + reply.height - composer.y));
      };
      expect(await messages.evaluate(element => element.scrollHeight > element.clientHeight)).toBe(true);
      expect(await hidden()).toBe(0);

      const roster = `**/api/companies/${f.company.id}/agents`;
      let rosterReads = 0;
      page.on("request", sent => { if (sent.url().endsWith(`/api/companies/${f.company.id}/agents`)) rosterReads++; });
      for (const done of ["requestfinished", "requestfailed"] as const) {
        page.on(done, sent => { if (sent.url().endsWith(`/api/companies/${f.company.id}/agents`)) rosterReads--; });
      }

      await json(await request.post(`/api/agents/${f.agent.id}/pause`));
      const resume = page.getByTestId("issue-assignee-paused-resume");
      await expect(resume).toBeVisible();
      await expect.poll(async () => (await json(await request.get(`/api/agents/${f.agent.id}`))).lifecycleState).toBe("paused");
      await expect.poll(() => rosterReads).toBe(0);

      // Only the order of arrival is arranged: the page's next read of the agents comes in after the live "idle" word,
      // and says about the agent what the server itself answered to the press.
      let keep!: (route: Route) => void;
      const held = new Promise<Route>(resolve => { keep = resolve; });
      await page.route(roster, route => keep(route), { times: 1 });
      const answered = page.waitForResponse(response => response.url().includes(`/api/agents/${f.agent.id}/resume`));
      idleHeard = false;
      await resume.click();
      const route = await held;
      const said = await (await answered).json();
      const response = await route.fetch();
      const agents = await response.json();
      await expect.poll(() => idleHeard).toBe(true);
      // Neither arrival shows a sign of its own: let the page take each in and draw before going on.
      const drawn = () => page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestIdleCallback(() => requestAnimationFrame(done)))));
      await drawn();
      const late = page.waitForResponse(answer => answer.url().endsWith(`/api/companies/${f.company.id}/agents`));
      await route.fulfill({ response, json: agents.map((row: { id: string }) => row.id === f.agent.id
        ? { ...row, status: said.status, pauseReason: said.pauseReason, lifecycleState: said.lifecycleState } : row) });
      await (await late).finished();
      expect(said).toMatchObject({ status: "paused", lifecycleState: "resuming", pauseReason: null });
      await drawn();
      await expect(page.getByTestId("issue-assignee-paused-notice")).toHaveCount(0);
      // Measured once, right then: a later read of the agents would mend the page and hide the strip.
      expect(await height()).toBe(before);
      expect(await hidden()).toBe(0);
      await test.info().attach(`${size.name}-after-resume`, { body: await page.screenshot(), contentType: "image/png" });
    } finally {
      await f.restore();
    }
  });
}

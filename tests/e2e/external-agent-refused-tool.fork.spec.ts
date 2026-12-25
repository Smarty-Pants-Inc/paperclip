import { randomUUID } from "node:crypto";
import { test, expect } from "@playwright/test";
import { MuseWorker } from "./muse-worker";

const BASE = `http://127.0.0.1:${process.env.PAPERCLIP_E2E_PORT ?? 3118}`;
const ORIGIN = "https://paperclip.test";
const PROXY = { "x-forwarded-host": "paperclip.test", "x-forwarded-proto": "https" };
type Json = Record<string, any>;

test("an external agent hears that a tool request was refused, ends its turn and takes the next task", async () => {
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

  // The worker asks a question, then uses the same key for another one. The server refuses the second.
  const answers: Json[] = [];
  const question = (idempotencyKey: string, prompt: string) => ({ interactionKind: "questions", title: "Which one?", prompt, continuationPolicy: "wake_assignee", idempotencyKey,
    payload: { version: 1, questions: [{ id: "a", prompt, selectionMode: "single", required: true, options: [{ id: "x", label: "X" }, { id: "y", label: "Y" }] }] } });
  const worker = (await new MuseWorker(BASE, PROXY, pairing.bindingId, async ({ offer, tool }) => {
    if (!String(offer.text).includes("ask twice")) return;
    const key = randomUUID();
    answers.push(await tool("request_human_input", question(key, "First question?")));
    answers.push(await tool("request_human_input", question(key, "Another question?")));
  }).pair(pairing.ticket)).start();
  try {
    await expect.poll(async () => (await send("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
    const task = async (description: string) => (await send("POST", `/companies/${company.id}/issues`, { title: `Task ${randomUUID()}`, description, assigneeAgentId: agentId, status: "todo" })).id as string;
    await task("Please ask twice.");
    await expect.poll(() => answers.length, { timeout: 60_000, message: "both requests get an answer" }).toBe(2);
    expect(answers[0]).toMatchObject({ status: "completed", isError: false });
    expect(answers[1]).toMatchObject({ status: "completed", isError: true });
    expect(answers[1].result.error).toContain("idempotency_conflict");

    // The turn is over, so the agent is free for the next task.
    const next = await task("Do this.");
    await expect.poll(async () => (await send("GET", `/issues/${next}`)).status, { timeout: 60_000 }).toBe("done");
    expect(worker.errors).toEqual([]);
  } finally {
    await worker.stop();
  }
});

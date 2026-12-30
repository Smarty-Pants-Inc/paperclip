// What waiting-file-on-task.fork.journey.ts does and reads: a task whose agent is in the middle of a reply, the person's
// sends from the page, and what the box above the composer shows of each waiting message.
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { crc32 } from "node:zlib";
import { randomBytes, randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

export async function json<T = any>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.url()} ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

/** A stored ZIP with one file of made-up bytes. */
function zip(name: string, size: number) {
  const data = randomBytes(size), entry = Buffer.from("song.bin"), sum = crc32(data);
  const header = (signature: number, length: number, fields: Array<[number, number, 2 | 4]>) => {
    const at = Buffer.alloc(length);
    at.writeUInt32LE(signature, 0);
    for (const [offset, value, width] of fields) width === 2 ? at.writeUInt16LE(value, offset) : at.writeUInt32LE(value, offset);
    return at;
  };
  const local = header(0x04034b50, 30, [[4, 20, 2], [14, sum, 4], [18, size, 4], [22, size, 4], [26, entry.length, 2]]);
  const central = header(0x02014b50, 46, [[4, 20, 2], [6, 20, 2], [16, sum, 4], [20, size, 4], [24, size, 4], [28, entry.length, 2]]);
  const centralAt = local.length + entry.length + size;
  const tail = header(0x06054b50, 22, [[8, 1, 2], [10, 1, 2], [12, central.length + entry.length, 4], [16, centralAt, 4]]);
  return { name, mimeType: "application/zip", buffer: Buffer.concat([local, entry, data, central, entry, tail]) };
}

export const SONG = () => zip("song.zip", 9_500_000);
export const NOTES = () => zip("notes.zip", 20_000);
export const PICTURE = () => ({
  name: "picture.png",
  mimeType: "image/png",
  buffer: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhWpE0QAAAABJRU5ErkJggg==", "base64"),
});

export type Look = { at: number; words: string; steer: "none" | "enabled" | "disabled"; interrupt: boolean };

/** Every state each waiting row was painted in, and every complaint about a delivery, frame by frame, also after a reload. */
async function watch(page: Page) {
  await page.addInitScript(() => {
    const seen = ((window as any).__waiting ??= { rows: {} as Record<string, unknown[]>, complaints: [] as string[] });
    const load = sessionStorage.getItem("waiting-seen");
    if (load) Object.assign(seen, JSON.parse(load));
    addEventListener("pagehide", () => sessionStorage.setItem("waiting-seen", JSON.stringify(seen)));
    const look = () => {
      for (const row of document.querySelectorAll<HTMLElement>("[data-testid^='task-chat-queued-message-']")) {
        const id = row.dataset.testid!.slice("task-chat-queued-message-".length);
        const steer = row.querySelector<HTMLButtonElement>("[data-testid^='task-chat-queued-steer-']");
        const state = {
          words: row.innerText.replace(/\s+/g, " ").trim(),
          steer: !steer ? "none" : steer.disabled ? "disabled" : "enabled",
          interrupt: Boolean(row.querySelector("[data-testid^='task-chat-queued-interrupt-']")),
        };
        const states = (seen.rows[id] ??= []);
        const last = states.at(-1) as typeof state | undefined;
        if (!last || last.words !== state.words || last.steer !== state.steer || last.interrupt !== state.interrupt) {
          states.push({ at: Date.now(), ...state });
        }
      }
      for (const line of document.body?.innerText.split("\n") ?? []) {
        if (/Couldn.t steer|earlier message is waiting/i.test(line) && !seen.complaints.includes(line)) seen.complaints.push(line);
      }
      requestAnimationFrame(look);
    };
    requestAnimationFrame(look);
  });
  return () => page.evaluate(() => (window as any).__waiting as { rows: Record<string, Look[]>; complaints: string[] });
}

/** The person's own send from the composer: files, words, or both. Returns once the message is saved. */
export function sender(page: Page) {
  return async ({ files = [], text = "" }: { files?: Array<ReturnType<typeof SONG>>; text?: string }) => {
    const posted = page.waitForResponse((response) => response.request().method() === "POST"
      && /\/api\/issues\/[^/]+\/comments$/.test(response.url()), { timeout: 60_000 });
    const actions = page.getByTestId("task-chat-composer-actions");
    if (files.length) {
      await actions.locator('input[type="file"]').setInputFiles(files);
      // A picture and another file are drawn differently; both can be taken off again once they are in.
      for (const file of files) await expect(page.getByRole("button", { name: `Remove ${file.name}` })).toBeVisible({ timeout: 30_000 });
    }
    const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
    if (text) await editor.fill(text);
    const button = page.getByTestId("task-chat-composer-send");
    await expect(button).toBeEnabled({ timeout: 30_000 });
    await button.click();
    const response = await posted;
    expect(response.ok()).toBe(true);
    return (await response.json()).id as string;
  };
}

/** A task whose agent cannot take anything into its run (no Runner): it works until `release` is written. */
export async function openBusyTask(page: Page, request: APIRequestContext, release: string) {
  mkdirSync(dirname(release), { recursive: true });
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableClassicTaskInterface: false } }));
  const company = await json(await request.post("/api/companies", { data: { name: `Waiting file ${randomUUID().slice(0, 8)}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Packer", role: "engineer", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e",
      "const fs=require('fs'),p=require('path'),f=process.argv[1];const w=fs.watch(p.dirname(f),done);done();function done(){if(fs.existsSync(f))w.close()}", release] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const task = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Song list", description: "Sort the songs.", status: "todo", priority: "medium", assigneeAgentId: agent.id },
  }));
  const runs = async (): Promise<any[]> => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)))
    .filter((run: any) => run.contextSnapshot?.issueId === task.id);
  await expect.poll(async () => (await runs()).map((run) => run.status), { timeout: 60_000 }).toContain("running");
  await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
  return { task, runs, send: sender(page), row: (id: string) => page.getByTestId(`task-chat-queued-message-${id}`) };
}

export async function openTask(page: Page, request: APIRequestContext) {
  const root = process.env.PAPERCLIP_WAITING_FILE_DIR!;
  const dir = test.info().outputPath("provider");
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(root, "current"), dir);
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Waiting file ${randomUUID().slice(0, 8)}` } }));
  const newAgent = (name: string) => request.post(`/api/companies/${company.id}/agents`, { data: {
    name, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }).then((response) => json(response));
  const agent = await newAgent("Sorter");
  const steers: string[] = [];
  page.on("request", (sent) => {
    if (/\/queued-comments\/[^/]+\/steer$/.test(sent.url())) steers.push(sent.url().split("/").at(-2)!);
  });
  const seen = await watch(page);
  const task = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Song list", description: "Sort the songs.", status: "todo", priority: "medium", assigneeAgentId: agent.id },
  }));
  await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
  await expect(page.getByText("Checking the plan now.").first()).toBeVisible({ timeout: 90_000 });

  const comments = async (): Promise<any[]> => json(await request.get(`/api/issues/${task.id}/comments?order=asc`));
  const queue = async () => json(await request.get(`/api/issues/${task.id}/queued-comments`));
  const queued = async (): Promise<string[]> => (await queue()).entries.map((entry: any) => entry.comment.id);
  const runs = async (): Promise<any[]> => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)))
    .filter((run: any) => run.contextSnapshot?.issueId === task.id)
    .sort((left: any, right: any) => Date.parse(left.createdAt) - Date.parse(right.createdAt));
  const providerLog = () => readFileSync(join(dir, "provider.log"), "utf8");

  const send = sender(page);
  const row = (id: string) => page.getByTestId(`task-chat-queued-message-${id}`);
  /** Another agent's own run posts a message with a picture on this task. */
  const otherAgentSends = async () => {
    const helper = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Helper", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: [resolve("tests/e2e/fixtures/waiting-file-helper.mjs")], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    await json(await request.post(`/api/companies/${company.id}/issues`, {
      data: { title: "Draw the cover", description: task.id, status: "todo", priority: "medium", assigneeAgentId: helper.id },
    }));
    const theirs = async () => (await comments()).find((comment) => comment.authorAgentId === helper.id);
    await expect.poll(async () => Boolean(await theirs()), { timeout: 60_000 }).toBe(true);
    return (await theirs()).id as string;
  };
  /** The reply that is running ends by itself. */
  const endReply = () => writeFileSync(join(dir, "end"), "");
  const quiet = () => expect.poll(async () => (await runs()).filter((run) => ["queued", "running", "scheduled_retry"].includes(run.status)).length,
    { message: "no run is left", timeout: 90_000 }).toBe(0);
  /** The messages a run opened with. The list of runs names only the newest of them; the run itself names all. */
  const openingOf = async (runId: string): Promise<string[]> => {
    const { contextSnapshot } = await json(await request.get(`/api/heartbeat-runs/${runId}`));
    return contextSnapshot?.wakeCommentIds ?? [contextSnapshot?.wakeCommentId].filter(Boolean);
  };
  /** The runs that opened with this message. */
  const openedWith = async (id: string) => {
    const all = await runs(), openings = await Promise.all(all.map((run) => openingOf(run.id)));
    return all.filter((_, index) => openings[index].includes(id));
  };
  return { company, agent, newAgent, task, dir, steers, seen, comments, queue, queued, runs, providerLog, send, row, otherAgentSends, endReply, quiet, openingOf, openedWith };
}

export type Scene = Awaited<ReturnType<typeof openTask>>;

let pictures = 0;
/** A picture of the step, numbered in the order taken. */
export async function shot(page: Page, step: string) {
  await page.screenshot({ path: test.info().outputPath(`${String(++pictures).padStart(3, "0")}-${step}.png`), animations: "disabled" });
}

/** The waiting message with a file says what is true: it waits, Interrupt can deliver it, Steer cannot. */
export async function expectWaitsForNextRun(page: Page, scene: Pick<Scene, "row">, id: string) {
  await expect(scene.row(id)).toContainText("Queued for next run", { timeout: 30_000 });
  await expect(scene.row(id).getByRole("button", { name: "Interrupt" })).toBeEnabled();
  await expect(scene.row(id).getByRole("button", { name: /^Steer/ })).toHaveCount(0);
}

/**
 * Nothing offered a Steer that works, tried one or complained. The page tries as soon as it can steer, so there is nothing
 * to wait for: every frame it painted since the journey began, and every request it sent, tell.
 */
export async function expectNeverSteered(scene: Pick<Scene, "seen" | "steers">, id: string) {
  const { rows, complaints } = await scene.seen();
  expect(scene.steers.filter((steered) => steered === id), "Steer requests for this message").toEqual([]);
  expect((rows[id] ?? []).filter((look) => look.steer === "enabled"), "frames with a Steer that could be pressed").toEqual([]);
  expect(complaints, "red lines").toEqual([]);
}

import { randomUUID } from "node:crypto";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { storedObjectDeletions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// A store can keep every version of a task's file by a rule: it refuses to delete a version, and still lets the file be
// hidden under a delete marker. The server's clean-up of deleted files has to come to an end there, too. The real server runs
// as its own process, and a person deletes through its HTTP API. Its store is a small S3 server in here with that rule, for
// the files of tasks only. The server's queue is only read.
// Before the change, the cases marked RED fail: the queue's entry stays, with AccessDenied, and is tried again without an end.
const support = await getEmbeddedPostgresTestSupport();
type Version = { id: string; bytes?: Buffer };
/** What the store does with a request to hide a task's file, and with one for the list of versions. */
type Mood = { hiding: "done" | "refused" | "only said to be done"; listing: "done" | "out of order" };

function versionedStore() {
  const objects = new Map<string, Version[]>();
  const mood: Mood = { hiding: "done", listing: "done" };
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk)).on("end", () => {
      const url = new URL(req.url!, "http://store"), key = decodeURIComponent(url.pathname.split("/").slice(2).join("/"));
      const versions = objects.get(key) ?? [], id = randomUUID(), ruled = key.split("/")[2] === "issues";
      const answer = (status: number, body?: string | Buffer, headers: Record<string, string> = {}) => { res.writeHead(status, headers).end(req.method === "HEAD" ? undefined : body); };
      const refuse = () => answer(403, "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>", { "content-type": "application/xml" });
      if (req.method === "GET" && url.searchParams.has("versions")) {
        if (mood.listing === "out of order") return answer(503, "<Error><Code>ServiceUnavailable</Code></Error>", { "content-type": "application/xml" });
        const rows = [...objects].filter(([name]) => name.startsWith(url.searchParams.get("prefix") ?? "")).flatMap(([name, all]) => all.map((version) => {
          const tag = version.bytes ? "Version" : "DeleteMarker";
          return `<${tag}><Key>${name}</Key><VersionId>${version.id}</VersionId><IsLatest>${version === all.at(-1)}</IsLatest></${tag}>`;
        }).reverse());
        return answer(200, `<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${rows.join("")}</ListVersionsResult>`, { "content-type": "application/xml" });
      }
      if (req.method === "PUT") {
        objects.set(key, [...versions, { id, bytes: Buffer.concat(chunks) }]);
        return answer(200, undefined, { etag: `"${id}"`, "x-amz-version-id": id });
      }
      if (req.method === "DELETE") {
        const version = url.searchParams.get("versionId");
        if (version && ruled) return refuse();
        if (!version && ruled && mood.hiding === "refused") return refuse();
        if (version) objects.set(key, versions.filter((each) => each.id !== version));
        else if (!ruled || mood.hiding === "done") objects.set(key, [...versions, { id }]);
        return answer(204);
      }
      const newest = versions.at(-1);
      return newest?.bytes ? answer(200, newest.bytes, { etag: `"${newest.id}"`, "content-length": String(newest.bytes.length) }) : answer(404);
    });
  });
  /** What the store has of the one file with this text: how often its contents, and whether a delete marker lies on top. */
  const has = (text: string) => {
    const versions = [...objects.values()].find((all) => all.some((version) => version.bytes?.includes(text))) ?? [];
    return { contents: versions.filter((version) => version.bytes?.includes(text)).length, hidden: versions.length > 0 && !versions.at(-1)!.bytes };
  };
  const markers = (text: string) => [...objects.values()].find((all) => all.some((version) => version.bytes?.includes(text)))!.filter((version) => !version.bytes).length;
  return { server, mood, has, markers };
}

describe.skipIf(!support.supported)("the clean-up of deleted files in a store that keeps old versions", () => {
  const store = versionedStore();
  const there = { contents: 1, hidden: false }, hidden = { contents: 1, hidden: true }, gone = { contents: 0, hidden: false };
  let server: Server;
  let companyId: string;

  beforeAll(async () => {
    await new Promise<void>((resolve) => store.server.listen(0, "127.0.0.1", resolve));
    server = await startServer({ ...WITHOUT_PERIODIC_RECOVERY,
      PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "made-up", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_PREFIX: "main",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(store.server.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up", AWS_EC2_METADATA_DISABLED: "true" });
  }, 600_000);
  afterAll(async () => { await server?.stop(); await new Promise((resolve) => store.server.close(resolve)); }, 120_000);
  beforeEach(async () => {
    Object.assign(store.mood, { hiding: "done", listing: "done" } satisfies Mood);
    // A company for each case, so that its entries in the queue are its own.
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Deleted files" })).id;
  });

  async function upload(url: string, name: string, type: string, text: string) {
    const form = new FormData();
    form.append("file", new Blob([text], { type }), name);
    const response = await fetch(`${server.base}/api/companies/${companyId}${url}`, { method: "POST", body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    expect(store.has(text)).toEqual(there);
    return { id: (await response.json() as Json).id as string, text };
  }
  async function taskWithFile() {
    const taskId = (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title: "April figures", status: "backlog" })).id as string;
    return { taskId, ...await upload(`/issues/${taskId}/attachments`, "april.txt", "text/plain", `april ${randomUUID()}`) };
  }
  const logo = () => upload("/logo", "logo.svg", "image/svg+xml", `<svg xmlns="http://www.w3.org/2000/svg"><text>${randomUUID()}</text></svg>`);
  const queue = () => server.db.select({ attempts: storedObjectDeletions.attempts, lastError: storedObjectDeletions.lastError })
    .from(storedObjectDeletions).where(eq(storedObjectDeletions.companyId, companyId));
  // After an entry that failed, the worker rests for 30 seconds, also before another entry.
  const queueEmpty = () => until("the queue to be empty", async () => (await queue()).length === 0, 90_000);
  /** The one entry of this company, once the queue has tried it and left it. */
  const openEntry = () => until("an entry that was tried and stays", async () => (await queue()).find((entry) => entry.attempts > 0), 90_000);

  it("RED on base: a deleted task's file is hidden, its old version stays, and the queue is empty", async () => {
    const { taskId, text } = await taskWithFile();
    await server.api("delete task", "DELETE", `/issues/${taskId}`);
    await queueEmpty();
    expect(store.has(text)).toEqual(hidden);
  }, 240_000);

  it("RED on base: while hiding is refused the entry stays, and later the queue hides the file by itself", async () => {
    store.mood.hiding = "refused";
    const { taskId, text } = await taskWithFile();
    await server.api("delete task", "DELETE", `/issues/${taskId}`);
    expect((await openEntry()).lastError).toMatch(/access ?denied/i);
    expect(store.has(text)).toEqual(there);
    // The page server's own try is over. From here on only the queue is left to hide the file.
    store.mood.hiding = "done";
    await queueEmpty();
    expect([store.has(text), store.markers(text)]).toEqual([hidden, 1]);
  }, 240_000);

  it("RED on base: a store that says \"done\" but still shows the file doesn't count as hidden", async () => {
    store.mood.hiding = "only said to be done";
    const { taskId, text } = await taskWithFile();
    await server.api("delete task", "DELETE", `/issues/${taskId}`);
    expect((await openEntry()).lastError).toBe("s3_object_not_hidden");
    expect(store.has(text)).toEqual(there);
  }, 240_000);

  it("RED on base: an entry that waits after another fault is settled later, and a hidden file gets no second marker", async () => {
    store.mood.listing = "out of order";
    const { taskId, text } = await taskWithFile();
    await server.api("delete task", "DELETE", `/issues/${taskId}`);
    await openEntry();
    expect([store.has(text), store.markers(text)]).toEqual([hidden, 1]);
    store.mood.listing = "done";
    await queueEmpty();
    expect([store.has(text), store.markers(text)]).toEqual([hidden, 1]);
  }, 240_000);

  it("RED on base: a deleted company's task file is hidden, its logo, which no rule keeps, is gone with every version, and the queue is empty", async () => {
    const [file, image] = [await taskWithFile(), await logo()];
    await server.api("delete company", "DELETE", `/companies/${companyId}`);
    await queueEmpty();
    expect([store.has(file.text), store.has(image.text)]).toEqual([hidden, gone]);
  }, 240_000);

  it("control: one deleted file is hidden, and the task's other file stays readable", async () => {
    const one = await taskWithFile(), other = await upload(`/issues/${one.taskId}/attachments`, "may.txt", "text/plain", `may ${randomUUID()}`);
    await server.api("delete file", "DELETE", `/attachments/${one.id}`);
    await queueEmpty();
    expect([store.has(one.text), store.has(other.text)]).toEqual([hidden, there]);
    expect(await (await fetch(`${server.base}/api/attachments/${other.id}/content`)).text()).toBe(other.text);
  }, 240_000);
});

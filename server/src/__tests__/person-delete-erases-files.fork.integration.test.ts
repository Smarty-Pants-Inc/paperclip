import { randomUUID } from "node:crypto";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { storedObjectDeletions } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { until, type Json, type Server } from "./helpers/moved-task-server.js";
import { startWithSignIn, type Call } from "./helpers/signed-in-people.fork.js";

// What becomes of a file's contents when somebody deletes it. The real server runs with sign-in and names its people. Its store
// is a small S3 server in here that keeps every version, with the rule of the gateway in front of ours: only a request that
// says a person deleted it erases a version. To everybody else it answers "done" and keeps the version, hidden.
const support = await getEmbeddedPostgresTestSupport();
type Version = { id: string; bytes?: Buffer };

function versionedStore() {
  const objects = new Map<string, Version[]>(), state = { refusesPersons: false };
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk)).on("end", () => {
      const url = new URL(req.url!, "http://store"), key = decodeURIComponent(url.pathname.split("/").slice(2).join("/"));
      const versions = objects.get(key) ?? [], id = randomUUID(), byPerson = req.headers["x-paperclip-deleted-by"] === "person";
      const answer = (status: number, body?: string | Buffer, headers: Record<string, string> = {}) => { res.writeHead(status, headers).end(req.method === "HEAD" ? undefined : body); };
      if (byPerson && state.refusesPersons) return answer(403, "<Error><Code>AccessDenied</Code></Error>");
      if (req.method === "GET" && url.searchParams.has("versions")) {
        const rows = [...objects].filter(([name]) => name.startsWith(url.searchParams.get("prefix") ?? "")).flatMap(([name, all]) => all.map((version) => {
          const tag = version.bytes ? "Version" : "DeleteMarker";
          return `<${tag}><Key>${name}</Key><VersionId>${version.id}</VersionId></${tag}>`;
        }));
        return answer(200, `<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${rows.join("")}</ListVersionsResult>`);
      }
      if (req.method === "PUT") { objects.set(key, [...versions, { id, bytes: Buffer.concat(chunks) }]); return answer(200, undefined, { etag: `"${id}"`, "x-amz-version-id": id }); }
      if (req.method === "DELETE") {
        const version = url.searchParams.get("versionId");
        if (version && byPerson) objects.set(key, versions.filter((each) => each.id !== version));
        else if (!version) objects.set(key, [...versions, { id }]);
        return answer(204);
      }
      const newest = versions.at(-1);
      return newest?.bytes ? answer(200, newest.bytes, { etag: `"${newest.id}"`, "content-length": String(newest.bytes.length) }) : answer(404);
    });
  });
  /** How many versions with this text the store still has, and whether its newest one can be read. */
  const has = (text: string) => {
    const found = [...objects.values()].filter((versions) => versions.some((version) => version.bytes?.includes(text)));
    return { kept: found.length, readable: found.filter((versions) => versions.at(-1)?.bytes).length };
  };
  return { server, state, has };
}

describe.skipIf(!support.supported)("the contents of a deleted file", () => {
  const store = versionedStore();
  const erased = { kept: 0, readable: 0 }, hidden = { kept: 1, readable: 0 }, there = { kept: 1, readable: 1 };
  let server: Server;
  let companyId: string;
  let as: Record<string, Call>;

  beforeAll(async () => {
    await new Promise<void>((resolve) => store.server.listen(0, "127.0.0.1", resolve));
    ({ server, companyId, as } = await startWithSignIn({ named: true, env: {
      PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "made-up", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_PREFIX: "main",
      PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(store.server.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up", AWS_EC2_METADATA_DISABLED: "true",
    } }));
  }, 600_000);
  afterAll(async () => { await server?.stop(); await new Promise((resolve) => store.server.close(resolve)); }, 120_000);
  beforeEach(() => { store.state.refusesPersons = false; });

  async function done(who: string, method: string, url: string, body?: unknown) {
    const answer = await as[who]!(method, url, body);
    expect(answer.status, `${who} ${method} ${url.split("/")[1]}`).toBeLessThan(300);
    return answer.body;
  }
  const task = async () => (await done("the owner", "POST", `/companies/${companyId}/issues`, { title: `Task ${randomUUID()}`, status: "backlog" })).id as string;
  async function file(who: string, taskId: string) {
    const text = `contents ${randomUUID()}`, form = new FormData();
    form.append("file", new Blob([text], { type: "text/plain" }), "april.txt");
    const { id } = await done(who, "POST", `/companies/${companyId}/issues/${taskId}/attachments`, form);
    expect(store.has(text)).toEqual(there);
    return { id: id as string, text };
  }
  const orders = () => server.db.select({ kind: storedObjectDeletions.kind, attempts: storedObjectDeletions.attempts }).from(storedObjectDeletions);
  const noOrderLeft = () => until("every order to be done", async () => (await orders()).length === 0, 60_000);

  it("RED on base: is erased when a person deletes the file, and only that file's", async () => {
    const taskId = await task(), gone = await file("the owner", taskId), other = await file("the owner", taskId);
    await done("the owner", "DELETE", `/attachments/${gone.id}`);
    await noOrderLeft();
    expect([store.has(gone.text), store.has(other.text)]).toEqual([erased, there]);
  }, 120_000);

  it.each(["another owner", "a service account", "a service account with the owner's role", "the owner's API key"])(
    "stays in the store, hidden, when %s deletes the file", async (who) => {
      const gone = await file("the owner", await task());
      await done(who, "DELETE", `/attachments/${gone.id}`);
      await noOrderLeft();
      expect(store.has(gone.text)).toEqual(hidden);
    }, 120_000);

  it("RED on base: is erased with the person's own message, and another's file on the task stays", async () => {
    const taskId = await task(), mine = await file("the owner", taskId), others = await file("a service account", taskId);
    const message = await done("the owner", "POST", `/issues/${taskId}/comments`, { body: "With a file", attachmentIds: [mine.id] });
    await done("the owner", "DELETE", `/issues/${taskId}/comments/${message.id}`);
    await noOrderLeft();
    expect([store.has(mine.text), store.has(others.text)]).toEqual([erased, there]);
    expect((await done("the owner", "GET", `/issues/${taskId}/attachments`) as unknown as Json[]).map((each) => each.id)).toEqual([others.id]);
  }, 120_000);

  it("stays with a service account's message that the account deletes", async () => {
    const taskId = await task(), its = await file("a service account", taskId);
    const message = await done("a service account", "POST", `/issues/${taskId}/comments`, { body: "With a file", attachmentIds: [its.id] });
    await done("a service account", "DELETE", `/issues/${taskId}/comments/${message.id}`);
    expect(store.has(its.text)).toEqual(there);
  }, 120_000);

  it("RED on base: is erased with the whole task, whoever put the file there", async () => {
    const taskId = await task(), files = [await file("the owner", taskId), await file("a service account", taskId)];
    await done("the owner", "DELETE", `/issues/${taskId}`);
    await noOrderLeft();
    expect(files.map(({ text }) => store.has(text))).toEqual([erased, erased]);
  }, 120_000);

  it("RED on base: is erased later if the store refuses at first: the order stays until it's done", async () => {
    const gone = await file("the owner", await task());
    store.state.refusesPersons = true;
    await done("the owner", "DELETE", `/attachments/${gone.id}`);
    await until("a first attempt", async () => (await orders()).some((order) => order.kind === "person_file" && order.attempts > 0), 60_000);
    expect(store.has(gone.text)).toEqual(hidden);
    store.state.refusesPersons = false;
    await until("the order to be done", async () => (await orders()).length === 0, 120_000);
    expect(store.has(gone.text)).toEqual(erased);
  }, 240_000);
});

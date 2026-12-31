import { once } from "node:events";
import { createServer, request as ask } from "node:http";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

// The browser and server are real. Only the proxy between them holds back an answer or cuts the live line.
test.setTimeout(120_000);

async function frontDoor(server: URL, companyPath: string) {
  let down = false;
  let unavailable = false;
  let healthGate: Promise<void> | undefined;
  let hold: ((body: string) => Promise<void>) | null = null;
  let lineOpened = (_status: number) => {};
  const lines = new Set<Duplex>();
  const reads: string[] = [];
  const door = createServer(async (incoming, outgoing) => {
    const url = new URL(incoming.url!, server);
    if (unavailable) {
      outgoing.writeHead(502, { "content-type": "text/html" }).end("<h1>Bad Gateway</h1>");
      return;
    }
    if (url.pathname === "/api/health" && healthGate) await healthGate;
    // The first page of All tasks, not another list in the sidebar or a request for row details.
    const params = url.searchParams;
    const isList = incoming.method === "GET" && url.pathname === `${companyPath}/issues`
      && params.get("view") === "index" && params.get("offset") === "0" && params.has("sortField")
      && params.get("includeRoutineExecutions") === "true" && !params.has("touchedByUserId");
    if (isList) reads.push(incoming.url!);
    const held = isList ? hold : null;
    if (held) hold = null;
    const headers = held ? { ...incoming.headers, "accept-encoding": "identity", "if-none-match": "" } : incoming.headers;
    const passed = ask({ host: server.hostname, port: server.port, method: incoming.method, path: incoming.url, headers }, answer => {
      if (!held) {
        outgoing.writeHead(answer.statusCode!, answer.headers);
        answer.pipe(outgoing);
        return;
      }
      const chunks: Buffer[] = [];
      answer.on("data", chunk => chunks.push(chunk));
      answer.on("end", async () => {
        const body = Buffer.concat(chunks);
        await held(body.toString("utf8"));
        outgoing.writeHead(answer.statusCode!, answer.headers);
        outgoing.end(body);
      });
    });
    passed.on("error", () => outgoing.destroy());
    incoming.pipe(passed);
  });
  door.on("upgrade", (incoming, socket, head) => {
    socket.on("error", () => socket.destroy());
    if (down) { socket.end("HTTP/1.1 502 Bad Gateway\r\n\r\n"); return; }
    const live = new URL(incoming.url!, server).pathname === `${companyPath}/events/ws`;
    const upgrade = ask({ host: server.hostname, port: server.port, path: incoming.url, headers: incoming.headers });
    upgrade.on("error", () => socket.destroy());
    upgrade.on("response", answer => {
      if (live) lineOpened(answer.statusCode!);
      answer.resume();
      socket.destroy();
    });
    upgrade.on("upgrade", (answer, line, rest) => {
      const headers = answer.rawHeaders.flatMap((name, i, all) => i % 2 ? [] : [`${name}: ${all[i + 1]}`]);
      // Wait for both the parsed upgrade and the browser's first frame. The page has now handled open,
      // even if it joined an outstanding request and sent no new list GET.
      if (live) socket.once("data", () => lineOpened(answer.statusCode!));
      socket.write(`HTTP/1.1 ${answer.statusCode} ${answer.statusMessage}\r\n${headers.join("\r\n")}\r\n\r\n`);
      socket.write(rest);
      line.write(head);
      for (const end of [line, socket]) {
        lines.add(end);
        end.on("error", () => end.destroy()).on("close", () => { lines.delete(end); line.destroy(); socket.destroy(); });
      }
      line.pipe(socket).pipe(line);
    });
    upgrade.end();
  });
  door.listen(0, "127.0.0.1");
  await once(door, "listening");
  return {
    origin: `http://localhost:${(door.address() as AddressInfo).port}`,
    reads,
    holdNextRead() {
      let release = () => {};
      const released = new Promise<void>(resolve => { release = resolve; });
      const answered = new Promise<string>(resolve => { hold = body => { resolve(body); return released; }; });
      return { answered, release };
    },
    async openLine() {
      down = false;
      const status = await new Promise<number>(resolve => { lineOpened = resolve; });
      expect(status, "live socket upgrade").toBe(101);
    },
    drop(withHttp = false) {
      down = true;
      unavailable = withHttp;
      for (const line of lines) line.destroy();
    },
    restoreHttp(after?: Promise<void>) { unavailable = false; healthGate = after; },
    async close() {
      for (const line of lines) line.destroy();
      door.closeAllConnections();
      const closed = once(door, "close");
      door.close();
      await closed;
    },
  };
}

async function setup(page: Page, request: APIRequestContext, baseURL: string) {
  const create = async (path: string, data: object) => {
    const response = await request.post(path, { data });
    expect(response.ok()).toBe(true);
    return response.json();
  };
  const company = await create("/api/companies", { name: `Reconnect ${Date.now()}` });
  const companyPath = `/api/companies/${company.id}`;
  const add = (title: string) => create(`${companyPath}/issues`, { title });
  const task = await add("Title one");
  const rename = async (title: string) => {
    expect((await request.patch(`/api/issues/${task.id}`, { data: { title } })).ok()).toBe(true);
  };
  await page.addInitScript(() => localStorage.setItem("paperclip:browser-data-owner", "local-board"));
  const door = await frontDoor(new URL(baseURL), companyPath);
  const row = (title: string) => page.getByRole("main").getByText(title, { exact: true });
  const check = async (title: string, count: number) => {
    await expect(row(title)).toBeVisible({ timeout: 30_000 });
    // Let requests issued as the answer settled reach the proxy before counting identical URLs.
    await page.evaluate(() => fetch("/api/health").then(() => undefined));
    expect(door.reads, `list GETs through ${title}`).toEqual(Array(count).fill(door.reads[0]));
  };
  const open = async () => {
    const first = door.holdNextRead();
    const opened = door.openLine();
    await page.goto(`${door.origin}/${company.issuePrefix}/issues?view=all`);
    await opened;
    expect(await first.answered).toContain("Title one");
    first.release();
    await check("Title one", 1);
  };
  return { door, add, rename, open, row, check };
}

test("an open Tasks list is as the server has it after every reconnect", async ({ page, request, baseURL }) => {
  const { door, add, rename, open, row, check } = await setup(page, request, baseURL!);
  try {
    await open();
    const old = door.holdNextRead();
    await add("Another task");
    expect(await old.answered).toContain("Title one");
    door.drop();
    await rename("Title two");
    await door.openLine();
    expect(door.reads).toHaveLength(2);
    old.release();
    await expect(row("Another task")).toBeVisible();
    await check("Title two", 3);

    // Nothing is running at this reconnect: read the list just once.
    door.drop();
    await rename("Title three");
    await door.openLine();
    await check("Title three", 4);
  } finally {
    console.log("list reads:", door.reads.length);
    await door.close();
  }
});

test("a Tasks page first loaded while hidden reads its list once", async ({ page, request, baseURL }) => {
  await page.addInitScript(() => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "hidden" });
  });
  const { door, open } = await setup(page, request, baseURL!);
  try {
    await open();
  } finally {
    await door.close();
  }
});

for (const first of ["socket", "HTTP"]) {
  test(`Tasks recovers from a 502 with ${first} first`, async ({ page, request, baseURL }) => {
    const { door, rename, open, check } = await setup(page, request, baseURL!);
    try {
      await open();
      const failure = page.waitForResponse(r => new URL(r.url()).pathname === "/api/health" && r.status() === 502);
      door.drop(true);
      await failure;
      await expect(page.locator('[data-connection-status="reconnecting"]')).toBeVisible();
      await rename("Title two");
      const recovery = door.holdNextRead();
      if (first === "socket") {
        // Let the socket prove recovery before any health probe succeeds.
        const opened = door.openLine();
        door.restoreHttp(opened);
        await opened;
        expect(await recovery.answered).toContain("Title two");
        recovery.release();
        await check("Title two", 2);
      } else {
        door.restoreHttp();
        expect(await recovery.answered).toContain("Title two");
        // HTTP recovery started this read before the subscription. It can still miss a change.
        await rename("Title three");
        await door.openLine();
        recovery.release();
        await check("Title three", 3);
      }
    } finally {
      console.log("list reads:", door.reads.length);
      await door.close();
    }
  });
}

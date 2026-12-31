// The documents' process stays within its 512 MB, and everybody still gets their document and their words.
import { afterAll, beforeAll, expect, it } from "vitest";
import { Person, TestServer, until, Window } from "./helpers/smarts-server.js";

let server: TestServer, ada: Person, task = "";
beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  const company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  task = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "Large documents" })).id;
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
}, 200_000);
afterAll(() => server?.end());

it("twelve large documents opened at once by three windows each, with their history, while somebody types", async () => {
  const LARGE = 12, LINES = 6_000, WINDOWS = 3;
  const newSmart = async (title: string) => (await ada.ok("POST", `/api/issues/${task}/smarts`, { title })).id as string;
  const ids: string[] = [];
  for (let n = 0; n < LARGE; n++) {
    const id = await newSmart(`Large ${n}`);
    const w = await ada.open(id);
    // As it is typed: many small edits, each its own. Words that don't repeat, or they would take no room.
    for (let part = 0; part < 12; part++) {
      const answer = await w.type(Array.from({ length: LINES / 12 }, (_, i) => `${n}.${part}.${i} ${Array.from({ length: 40 }, () => Math.random().toString(36).slice(2, 9)).join(" ")}`).join("\n"));
      expect(answer.t).toBe("ack");
    }
    await w.leave();
    ids.push(id);
  }
  const small = await newSmart("Small");
  // Nothing is in memory any more: the process is a new one.
  process.kill(server.process()!.pid, "SIGKILL");
  await until("a new process", () => server.process());
  await server.smartsAre("ready");

  const { pid } = server.process()!;
  let looking = true;
  const typist = await ada.open(small);
  let typed = 0, slowest = 0;
  const typing = (async () => {
    while (looking) {
      const at = Date.now();
      expect((await typist.type(`Line ${typed++}`)).t).toBe("ack");
      slowest = Math.max(slowest, Date.now() - at);
      await new Promise((go) => setTimeout(go, 50));
    }
  })();
  const opened = await Promise.all(ids.flatMap((id) => [
    ...Array.from({ length: WINDOWS }, () => ada.open(id).then((w) => w.text().length)),
    ada.ok("GET", `/api/smarts/${id}/history`).then(({ versions }) => ada.ask("GET", `/api/smarts/${id}/at/${versions[0].seq}`)).then((r) => { expect(r.status).toBe(200); return 0; }),
  ]));
  looking = false;
  await typing;
  const peak = server.process()!.peakMb; // the most it ever had, as the system counted it
  console.log(`peak ${Math.round(peak)} MB, ${typed} lines typed meanwhile, the slowest saved after ${slowest} ms`);
  expect(opened.filter((n) => n > LINES * 40).length).toBe(LARGE * WINDOWS);
  expect(server.process()!.pid).toBe(pid);
  expect(peak).toBeLessThan(512);
  await Window.leaveAll();
}, 300_000);

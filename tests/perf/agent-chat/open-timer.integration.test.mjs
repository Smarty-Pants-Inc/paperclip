// Black-box CLI test: real Chrome, HTTP/WS and Postgres, no Paperclip install or login.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmodSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { basename, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { host, listen, startPostgres, temporaryFolder } from "./test-support.mjs";

const { WebSocketServer } = createRequire(new URL("../../../server/package.json", import.meta.url))("ws");
const cli = fileURLToPath(new URL("./open-timer.mjs", import.meta.url));
const fixture = { company: { id: randomUUID() }, issue: { id: randomUUID() }, agent: { id: randomUUID() } };
const live = `/api/companies/${fixture.company.id}/events/ws`;
const plan = `/api/issues/${fixture.issue.id}/documents/plan`;
const entry = "/assets/index-shared.js";
const preload = '<link rel="preload" href="/italic.woff2" as="font" crossorigin />\n';
const italicFont = readFileSync(new URL("../../../ui/public/fonts/InterVariable-Italic.woff2", import.meta.url));
const html = `<!doctype html><html><head>
<style>
  @font-face { font-family: Timer; font-style: italic; src: url(/italic.woff2); }
  em { font-family: Timer; }
</style>
<!-- PAPERCLIP_OPEN_GRAPH_START --><!-- PAPERCLIP_OPEN_GRAPH_END -->
<!-- PAPERCLIP_RUNTIME_BRANDING_START --><!-- PAPERCLIP_RUNTIME_BRANDING_END -->
<!-- PAPERCLIP_FAVICON_START --><!-- PAPERCLIP_FAVICON_END -->
${preload}<script type="module" src="${entry}"></script></head><body></body></html>`;

// Both builds serve this same module. Use the rows the CLI really wrote, not its private clocks.
const script = `
const { mode, rows } = await (await fetch('/history')).json();
fetch('${plan}');
if (mode === 'errors') { fetch('/unavailable?private=fixture-query'); fetch('/broken').catch(() => {}); }
// One open waits for a real extra network round trip before the edit, separating the paired deltas.
if (mode === 'font-first') await document.fonts.load('italic 16px Timer');
if (mode === 'rejected') new WebSocket('/other');
const socket = new WebSocket('${live}?view=fixture');
if (mode === 'closed') await new Promise(resolve => socket.onclose = resolve);
// History arrives newest first. Render the older message above the new one.
for (const [i, { body }] of (mode === 'errors' ? rows.slice(0, 1) : rows).entries()) {
  const row = document.createElement('p');
  const [start, run, end] = body.split('*');
  row.textContent = start;
  if (mode === 'older-italic' && i === 0) {
    row.textContent = body.replaceAll('*', ''); // New message lost its emphasis.
  } else if (run || mode === 'older-italic') {
    const em = document.createElement('em');
    em.textContent = run ?? 'green, drawn in italic'; // Older history can have italics even in plain mode.
    row.append(em, end ?? '');
  }
  document.body.prepend(row);
}
const wrapper = document.createElement('div');
const field = document.createElement(mode === 'rich' ? 'div' : 'textarea');
if (mode === 'rich') { field.contentEditable = 'true'; field.style.minHeight = '32px'; }
(mode === 'rich' || mode === 'blocked' ? wrapper : field).dataset.testid = 'task-chat-composer-input';
if (mode === 'inert') wrapper.inert = true;
if (mode === 'pointer') field.style.pointerEvents = 'none';
if (mode === 'blur') field.onfocus = () => field.blur();
if (mode === 'blocked') field.onbeforeinput = e => e.preventDefault();
wrapper.append(field); document.body.append(wrapper);
`;

// Check the captured streams without including the offending text in a failing assertion.
function checkRejection(code, stdout, stderr, name, value, marker) {
  assert.ok(code > 0);
  const output = stdout + stderr;
  assert.deepEqual({
    namesSetting: output.includes(`PAPERCLIP_OPEN_TIMER_${name}`),
    printsPassword: output.includes(marker),
    printsValue: output.includes(value),
  }, { namesSetting: true, printsPassword: false, printsValue: false });
}

for (const [name, scheme] of [["DATABASE_URL", "postgres"], ["ORIGIN", "http"]]) {
  for (const [reason, address] of [["malformed", `${host}:bad-port`], ["non-loopback", "outside.invalid"]]) {
    test(`open timer rejects ${reason} ${name} without echoing credentials`, () => {
      const marker = `made-up-${randomUUID()}`;
      const value = `${scheme}://fixture:${marker}@${address}/`;
      const env = { PAPERCLIP_OPEN_TIMER_ORIGIN: `http://${host}`, PAPERCLIP_OPEN_TIMER_DATABASE_URL: `postgres://${host}/test`,
        [`PAPERCLIP_OPEN_TIMER_${name}`]: value };
      const { status, stdout, stderr } = spawnSync(process.execPath, [cli], { env, encoding: "utf8" });
      checkRejection(status, stdout, stderr, name, value, marker);
    });
  }
}

test("open timer refuses a database URL whose query names another database", () => {
  const marker = `made-up-${randomUUID()}`, value = `postgres://${host}/test?database=${marker}`;
  const env = { PAPERCLIP_OPEN_TIMER_ORIGIN: `http://${host}`, PAPERCLIP_OPEN_TIMER_DATABASE_URL: value };
  const { status, stdout, stderr } = spawnSync(process.execPath, [cli], { env, encoding: "utf8" });
  checkRejection(status, stdout, stderr, "DATABASE_URL", value, marker);
});

// The tests' own process must be as quiet as the timer. Run their support module in a child and read all it prints.
function runSupport(body, env) {
  const source = `const { startPostgres, temporaryFolder } = await import(${JSON.stringify(new URL("./test-support.mjs", import.meta.url).href)});\n${body}`;
  const { status, stdout, stderr } = spawnSync(process.execPath, ["--input-type=module", "-e", source], { env: { ...process.env, ...env }, encoding: "utf8" });
  return { status, output: stdout + stderr };
}

test("the tests' own temporary folder failure names TMPDIR, not its path", () => {
  const marker = `made-up-${randomUUID()}`;
  const { status, output } = runSupport('temporaryFolder("chat-open-test-");', { TMPDIR: `/${marker}` });
  assert.ok(status > 0);
  assert.deepEqual({ namesSetting: output.includes("TMPDIR"), printsPath: output.includes(marker) }, { namesSetting: true, printsPath: false });
});

test("the tests' own database client prints no notice", () => {
  const marker = `made-up-${randomUUID()}`, dir = temporaryFolder("chat-open-test-");
  try {
    const { status, output } = runSupport(`const db = await startPostgres(process.env.DIR);
      await db.connect("postgres").unsafe("do $$ begin raise warning '" + process.env.MARKER + "'; end $$");
      await db.stop(); console.log("stopped");`, { DIR: dir, MARKER: marker });
    assert.equal(status, 0);
    assert.deepEqual({ stopped: output.includes("stopped"), printsNotice: output.includes(marker) }, { stopped: true, printsNotice: false });
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("open timer CLI", async t => {
  const dir = temporaryFolder("chat-open-test-");
  const cleanup = [];
  t.after(async () => {
    for (const close of cleanup.reverse()) await close();
    rmSync(dir, { recursive: true, force: true });
  });
  const link = join(dir, "ui-dist");
  for (const name of ["base", "head"]) {
    mkdirSync(join(dir, name));
    writeFileSync(join(dir, name, "index.html"), name === "base" ? html : html.replace(preload, ""));
  }
  writeFileSync(join(dir, "fixture.json"), JSON.stringify(fixture));
  writeFileSync(join(dir, "empty.jar"), "");
  const db = await startPostgres(dir), { password } = db;
  const url = db.url("postgres"), sql = db.connect("postgres");
  cleanup.push(db.stop);
  await sql`create table issue_comments (id serial primary key, company_id uuid, issue_id uuid,
    author_agent_id uuid, author_type text, body text, created_at timestamptz, updated_at timestamptz)`;

  let cases, mode, onPrime;
  const server = createServer(async (req, res) => {
    res.setHeader("Cache-Control", "no-store");
    if (req.url === "/chat") {
      const [{ id }] = await sql`select id from issue_comments order by id desc limit 1`;
      // Row one primes the profiles. Each subsequent insert is one measured open.
      mode = cases[id - 2] ?? "control";
      if (id === 1) { onPrime?.(); onPrime = undefined; }
      const build = mode === "stale" ? "base" : basename(realpathSync(link));
      const index = readFileSync(join(dir, build, "index.html"), "utf8");
      res.setHeader("Content-Type", "text/html");
      res.end(index.replace("<head>", `<head>\n    <meta property="csp-nonce" nonce="${randomBytes(16).toString("base64")}" />`)
        .replace("<!-- PAPERCLIP_RUNTIME_BRANDING_END", '<meta name="paperclip-build-commit" content="abcd1234" /><!-- PAPERCLIP_RUNTIME_BRANDING_END')
        .replace("<!-- PAPERCLIP_OPEN_GRAPH_END", '<meta property="og:url" content="/" /><!-- PAPERCLIP_OPEN_GRAPH_END')
        .replace("<!-- PAPERCLIP_FAVICON_END", '<link rel="icon" href="/favicon.ico" /><!-- PAPERCLIP_FAVICON_END'));
    } else if (req.url === entry) {
      res.setHeader("Content-Type", "text/javascript"); res.end(script);
    } else if (req.url === "/italic.woff2") {
      res.setHeader("Content-Type", "font/woff2"); res.end(italicFont);
    } else if (req.url === "/history") {
      const rows = await sql`select body from issue_comments order by id desc limit 2`;
      res.end(JSON.stringify({ mode, rows }));
    } else if (req.url === "/broken") res.destroy();
    else res.writeHead(req.url === plan ? 404 : req.url === "/unavailable?private=fixture-query" ? 503 : 200).end();
  });
  const sockets = new WebSocketServer({ noServer: true });
  server.on("upgrade", (req, socket, head) => {
    if (mode === "rejected" && req.url.startsWith(live)) {
      socket.end("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    sockets.handleUpgrade(req, socket, head, ws => { if (mode === "closed") ws.close(); });
  });
  const origin = `http://${host}:${await listen(server)}`;
  cleanup.push(() => { for (const ws of sockets.clients) ws.terminate(); sockets.close(); server.close(); });

  const base = `base=${join(dir, "base")}`;
  async function run(modes, variants = base, options = {}, processEnv = {}) {
    await sql`truncate issue_comments restart identity`;
    cases = modes;
    const settings = { ORIGIN: origin, DATABASE_URL: url, CHAT_PATH: "/chat", FIXTURE: join(dir, "fixture.json"),
      COOKIE_JAR: join(dir, "empty.jar"), UI_DIST_LINK: link, VARIANTS: variants, KINDS: "afterbuild",
      ROUNDS: modes.length / variants.split(",").length, CHROME: process.env.PAPERCLIP_OPEN_TIMER_CHROME ?? "google-chrome",
      ...options };
    const env = { PATH: process.env.PATH, HOME: dir, TMPDIR: dir, ...processEnv };
    for (const [name, value] of Object.entries(settings)) env[`PAPERCLIP_OPEN_TIMER_${name}`] = String(value);
    const proc = spawn(process.execPath, [cli], { env, timeout: 480_000 });
    let stdout = "", stderr = "";
    proc.stdout.on("data", chunk => { stdout += chunk; });
    proc.stderr.on("data", chunk => { stderr += chunk; });
    const [code, signal] = await once(proc, "close");
    assert.equal(signal, null);
    assert.ok(!(stdout + stderr).includes(password), "Unexpected database password in CLI output");
    const lines = text => text.split("\n").filter(line => line.startsWith("{")).map(line => {
      try { return JSON.parse(line); } catch { assert.fail("Invalid CLI JSON"); }
    });
    const samples = lines(stdout), summaries = lines(stderr);
    const summary = summaries.pop();
    t.diagnostic(JSON.stringify({ modes, code, summary, pairs: summaries, opens: samples.map((s, i) =>
      ({ mode: modes[i], variant: s.variant, ready: s.ready, artifactOk: s.artifactOk, valid: s.valid,
        invalidReasons: s.invalidReasons, italic: s.italic, italicPlatform: s.italicPlatform, italicMissing: s.italicMissing })) }));
    return { samples, code, summary, pairs: summaries, stdout, stderr };
  }

  await t.test("setting errors never forward filesystem, database or process diagnostics", async t => {
    const marker = `made-up-${randomUUID()}`;
    const missing = join(dir, marker);
    for (const [name, value] of Object.entries({
      DATABASE_URL: `${url}?target_session_attrs=${marker}`,
      FIXTURE: missing, COOKIE_JAR: missing, VARIANTS: `base=${missing}`, CHROME: missing,
      UI_DIST_LINK: join(missing, "ui-dist"), REQUEST_LOG: join(dir, "empty.jar", marker),
      KINDS: `http://fixture:${marker}@${host}`,
    })) await t.test(name, async () => {
      const { code, stdout, stderr } = await run(["control"], base, { [name]: value });
      checkRejection(code, stdout, stderr, name, value, marker);
    });
  });

  await t.test("a temporary folder failure names TMPDIR, not its path", async t => {
    const marker = `made-up-${randomUUID()}`;
    await t.test("work folder", async () => {
      const { code, stdout, stderr } = await run(["control"], base, {}, { TMPDIR: join(dir, marker) });
      assert.ok(code > 0);
      const output = stdout + stderr;
      assert.deepEqual({ namesSetting: output.includes("TMPDIR"), printsPath: output.includes(marker) }, { namesSetting: true, printsPath: false });
    });
    await t.test("cold profile", async () => {
      const cold = randomBytes(4).toString("hex"), temp = join(dir, cold); // Chrome's socket path here must stay under 108 bytes.
      mkdirSync(temp);
      // While the first page loads, make the timer's work folder read-only. The next cold profile cannot be created.
      let work;
      onPrime = () => {
        work = join(temp, readdirSync(temp).find(name => name.startsWith("open-timer-")));
        chmodSync(work, 0o500);
      };
      const { code, samples, stdout, stderr } = await run(["control"], base, {}, { TMPDIR: temp });
      chmodSync(work, 0o700);
      assert.ok(code > 0);
      assert.equal(samples.length, 0);
      const output = stdout + stderr;
      assert.deepEqual({ namesSetting: output.includes("TMPDIR"), printsPath: output.includes(cold) }, { namesSetting: true, printsPath: false });
    });
  });

  await t.test("a rejected live upgrade and an inert ancestor each invalidate an open", async t => {
    const modes = ["rejected", "inert", "control", "closed", "pointer", "blur", "blocked", "errors"];
    const log = join(dir, "requests");
    const { samples, summary, code } = await run(modes, base, { REQUEST_LOG: log });
    assert.equal(samples.length, modes.length);
    for (const [i, mode] of modes.entries()) await t.test(mode, () => {
      const open = samples[i];
      assert.equal(open.artifactOk, true);
      assert.ok(open.httpErrors.includes(`${plan}:404`));
      if (mode === "control") {
        assert.ok(open.ready > 0 && open.wsOpen != null && open.ready >= open.fresh);
        assert.equal(open.valid, true);
        assert.deepEqual(open.invalidReasons, []);
      } else {
        assert.equal(open.ready, null);
        assert.equal(open.valid, false);
        if (mode === "rejected" || mode === "closed") {
          assert.equal(open.fresh, null);
          assert.deepEqual(open.invalidReasons, ["socket"]);
        } else if (mode === "errors") {
          assert.deepEqual(open.invalidReasons.toSorted(), ["failedRequest", "httpError", "missingSeen"]);
          assert.ok(open.httpErrors.includes("/unavailable:503"));
          const requests = readFileSync(join(log, `base-afterbuild-r${i + 1}.json`), "utf8");
          assert.ok(!requests.includes("fixture-query"));
        } else assert.deepEqual(open.invalidReasons, ["composer"]);
      }
    });
    assert.equal(code, 1);
    assert.equal(summary.invalid, 7);
    assert.deepEqual(summary.invalidByReason, { socket: 2, composer: 4, failedRequest: 1, httpError: 1, missingSeen: 1 });
  });

  const both = `${base},head=${join(dir, "head")}`;
  await t.test("identical JS, one preload apart: both valid and paired", async () => {
    const { code, samples, summary, pairs } = await run(["control", "rich"], both);
    assert.equal(code, 0);
    assert.equal(samples.length, 2);
    for (const open of samples) {
      assert.equal(open.servedEntry, entry);
      assert.equal(open.artifactOk, true);
      assert.equal(open.valid, true);
      assert.ok(open.ready > 0);
    }
    assert.notEqual(samples[0].servedHtmlSha256, samples[1].servedHtmlSha256);
    assert.equal(summary.invalid, 0);
    assert.equal(pairs[0].pairs, 1);
    assert.deepEqual(pairs[0].readyDeltaMs, [samples[1].ready - samples[0].ready]);
  });

  await t.test("even pairs use the midpoint of the two middle Ready differences", async () => {
    const { code, samples, pairs } = await run(["control", "font-first", "control", "rich"], both, { LATENCY_MS: 250 });
    assert.equal(code, 0);
    const [base1, head1, head2, base2] = samples; // Order rotates in round two.
    const first = head1.ready - base1.ready, second = head2.ready - base2.ready;
    assert.notEqual(first, second);
    assert.equal(pairs[0].pairs, 2);
    assert.deepEqual(pairs[0].readyDeltaMs, [first, second]);
    assert.equal(pairs[0].medianMs, (first + second) / 2);
    assert.match(head1.italicPlatform, /InterVariableItalic\(web\)/);
    assert.equal(head1.italicMissing, false);
  });

  for (const italic of [true, false]) {
    await t.test(`a plain new message cannot borrow an older italic face (italic=${italic})`, async () => {
      const { samples, code } = await run(["older-italic"], base, { ITALIC: Number(italic) });
      assert.equal(code, 0);
      assert.equal(samples[0].italic, italic);
      assert.equal(samples[0].italicPlatform, null);
      assert.equal(samples[0].italicMissing, italic);
    });
  }

  await t.test("the wrong HTML with the right entry excludes only its pair", async () => {
    const { code, samples, pairs, summary } = await run(["control", "control", "stale", "control"], both);
    assert.equal(samples.length, 4);
    assert.equal(code, 1);
    const [baseOpen, headOpen, stale] = samples;
    assert.equal(stale.variant, "head");
    assert.equal(stale.artifactOk, false);
    assert.equal(stale.servedHtmlSha256, baseOpen.servedHtmlSha256);
    assert.equal(stale.ready, null);
    assert.deepEqual(stale.invalidReasons, ["wrongArtifact"]);
    assert.equal(summary.invalid, 1);
    assert.equal(pairs[0].pairs, 1);
    assert.deepEqual(pairs[0].readyDeltaMs, [headOpen.ready - baseOpen.ready]);
  });

  await t.test("indistinguishable documents are refused before measuring", async () => {
    const { code, samples, stderr } = await run(["control", "control"], `${base},copy=${join(dir, "base")}`);
    assert.equal(code, 1);
    assert.ok(/distinct.*index\.html|indistinguishable/.test(stderr));
    assert.equal(samples.length, 0);
  });
});

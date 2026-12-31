// Opt-in Linux play: node --import tsx scripts/sandbox-program-saves-play.mts from server/.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { agentWakeupRequests, closeRegisteredClients, createDb, sandboxPrograms, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { daemonScript, finishWriter, fixtureAccess, openProgramController, receiver, restoreSaved, startTurn } from "../src/__tests__/helpers/sandbox-program.fork.js";
import { replacementPlay } from "../src/__tests__/helpers/sandbox-program-replacement.fork.js";
import { issueService } from "../src/services/issues.js";
import { checkSandboxPrograms } from "../src/services/sandbox-program-checks.fork.js";

assert.equal(process.env.DATABASE_URL, undefined);
const root = await fs.mkdtemp(path.join(os.tmpdir(), "program-saves-"));
const database = await startEmbeddedPostgresTestDatabase("program-saves-");
Object.assign(process.env, { PAPERCLIP_HOME: root, DATABASE_URL: database.connectionString,
  PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STILL_RUNNING: "on" });
const db = createDb(database.connectionString);
const stopController = await openProgramController(db);
const access = fixtureAccess(db, root), queue = receiver(db, root);
const observe = async (minutes: number) => {
  await checkSandboxPrograms(db, access, new Date(Date.now() + minutes * 60000));
  await queue.tickIssueMonitors(new Date());
  await queue.drainActiveRunExecutions();
};
const calls = (agentId: string) => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
const log = (...args: unknown[]) => console.log(new Date().toISOString(), ...args);
try {
  // Enough small files to change during the real archive walk, not a simulated refusal.
  const turn = await startTurn(db, root);
  for (let i = 0; i < 50000; i += 100) await Promise.all(Array.from({ length: 100 }, (_, j) =>
    fs.writeFile(path.join(turn.workspaceRoot, `file${i+j}`), "keep")));
  await fs.writeFile(path.join(turn.workspaceRoot, "writer.sh"), daemonScript("write", 1));
  assert.equal((await turn.declare("writer", new Date(Date.now() + 120000).toISOString()) as { programStarted: boolean }).programStarted, true);
  log("writer started; appending every second");
  await sleep(10000);
  log("turn ending");
  await finishWriter(db, turn);
  const [writer] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, turn.box.issueId));
  const daemon = Number(await fs.readFile(path.join(root, turn.box.providerLeaseId, "scratch/writer", writer!.id, "daemon"), "utf8"));
  await assert.rejects(fs.stat(`/proc/${daemon}`), { code: "ENOENT" });
  log("one ordinary refusal, writer yielded at second refusal, double-forked writer gone");
  const saved = await restoreSaved(db, root, turn.workspaceId);
  const lines = await fs.readFile(path.join(saved.targetDir, "changes"), "utf8");
  assert.ok(lines.trim().split("\n").length >= 10);
  assert.equal((await calls(turn.box.agentId)).length, 0);
  await observe(1);
  assert.equal(await fs.readFile(path.join(turn.workspaceRoot, "changes"), "utf8"), lines);
  const notices = await calls(turn.box.agentId);
  assert.equal(notices.length, 1);
  assert.match(String(notices[0]!.payload?.monitorNotes), /task folder while it was being saved/);
  log("PASS turn saved", lines.trim().split("\n").length, "lines, writer stopped, one notice:", notices[0]!.payload?.monitorNotes);

  const t = await startTurn(db, root);
  const folder = t.workspaceRoot;
  await fs.mkdir(path.join(folder, "test"));
  await fs.mkdir(path.join(folder, "node_modules", "example"), { recursive: true });
  await fs.writeFile(path.join(folder, "node_modules/example/index.js"), 'module.exports="linked";');
  await fs.writeFile(path.join(folder, "test/smoke.test.js"), `
    const fs = require('node:fs'), assert = require('node:assert/strict');
    assert.ok(fs.lstatSync('node_modules').isSymbolicLink());
    assert.equal(require('example'), 'linked');
    fs.writeFileSync('local-only', 'scratch'); console.log('read linked dependency');`);
  const copy = 'mkdir work && find "$TASK_FOLDER" -mindepth 1 -maxdepth 1 ! -name node_modules ! -name .git -exec cp -a -t work -- {} + && ln -s "$TASK_FOLDER/node_modules" work/node_modules && cd work && node --test test/smoke.test.js';
  await fs.writeFile(path.join(folder, "smoke.sh"), `echo $$ > shell\nwhile [ ! -e go ]; do sleep .1; done\n${copy}\n`);
  assert.equal((await t.declare("smoke", new Date(Date.now() + 90000).toISOString()) as { programStarted: boolean }).programStarted, true);
  const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, t.box.issueId));
  const scratch = path.join(root, t.box.providerLeaseId, "scratch/smoke", job!.id);
  await t.finish();
  const message = await startTurn(db, root, t.box);
  await message.finish(true);
  await issueService(db).update(t.box.issueId, { status: "blocked" });
  await observe(1);
  process.kill(Number(await fs.readFile(path.join(scratch, "shell"), "utf8")), 0);
  log("failed opening, blocked, shell alive");
  await fs.writeFile(path.join(scratch, "go"), "");
  for (let i = 0; i < 100 && !await fs.stat(path.join(scratch, "exit")).catch(() => null); i++) await sleep(100);
  assert.equal(await fs.readFile(path.join(scratch, "exit"), "utf8"), "0");
  await observe(5);
  assert.equal((await calls(t.box.agentId)).length, 0);
  const restored = await restoreSaved(db, root, t.workspaceId);
  assert.match(await fs.readFile(path.join(restored.targetDir, "smoke.log"), "utf8"), /read linked dependency/);
  assert.equal(await fs.readFile(path.join(scratch, "work/local-only"), "utf8"), "scratch");
  await assert.rejects(fs.stat(path.join(restored.targetDir, "local-only")), { code: "ENOENT" });
  await issueService(db).update(t.box.issueId, { status: "in_progress" });
  await observe(7);
  assert.equal((await calls(t.box.agentId)).length, 1);
  log("PASS scratch copy + linked dependency; saved result while blocked; one call after resumption");
  assert.deepEqual(await replacementPlay(db, root, true), { evidence: { workspacePreserved: true, providerStopped: true }, preserved: true });
  log("PASS failed opening, both replacement proofs, same checkpoint selected, log restored on another computer");
} finally {
  await stopController();
  await closeRegisteredClients(database.connectionString);
  await database.cleanup();
  await fs.rm(root, { recursive: true, force: true });
}

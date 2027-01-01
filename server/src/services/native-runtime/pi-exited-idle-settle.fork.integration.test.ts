import { randomUUID } from "node:crypto";
import { appendFile, mkdir, readFile, rename, symlink, writeFile } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { expect } from "vitest";
import { realProcessIt as nativeTest } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { suite, usePiBox } from "../../__tests__/helpers/pi-remote-box.js";
import { nativeSessionFailureSourceCode } from "./native-session-executor.js";

// Fork: the first controller exits after a real turn. The next one finds
// the same box, proves the idle Runner gone and launches it only to suspend.
const realProcessIt = inParts(nativeTest, 3);

suite("a restored Boat box loses its idle Runner before suspension", () => {
  // The reaper must see the processes of this box only. A host job orphaned
  // after the last sample would otherwise look like an untracked Runner child.
  const start = usePiBox();
  const conversation = (provider = "boat", spool = false) => start({
    born: "uploaded", provider, separateController: true, privatePids: true, spool,
  });
  type Box = Awaited<ReturnType<typeof conversation>>;

  async function stopIdleRunner(box: Box) {
    const previous = await readFile(join(box.runnerState, "runner-process.identity"), "utf8");
    const pid = Number(previous.split("\n")[1]);
    expect(pid).toBeGreaterThan(2);
    const stopped = await box.runner.execute({ command: process.execPath, args: ["-e", `
      const fs = require('node:fs'), pid = Number(process.argv[1]);
      if (fs.readFileSync('/proc/1/comm', 'utf8').trim() !== 'bwrap' ||
          !fs.readFileSync('/proc/' + pid + '/cmdline', 'utf8').includes(process.argv[2])) process.exit(1);
      process.kill(-pid, 'SIGKILL');`, String(pid), box.remoteCwd] });
    expect(stopped.exitCode).toBe(0);
    return previous;
  }

  // This service lives until the box shuts down, not on the host.
  async function startService(execute: Box["runner"]["execute"]) {
    const service = await execute({ command: "sh", args: ["-c", "setsid tail -f /dev/null </dev/null >/dev/null 2>&1 & echo $!"] });
    const pid = Number(service.stdout);
    expect(pid).toBeGreaterThan(2);
    return pid;
  }

  realProcessIt.each(["spool", "linked state", "header only", "long header", "ready whitespace", "suspended whitespace", "short ready view",
    "short ready with private", "short ready with published", "short ready on box",
    "resume after refusal", "live after refusal", "missing after ready", "rewrite beyond header limit", "link inside backup"])(
    "preserves the idle conversation: %s", async mode => {
      const box = await conversation("boat", mode === "spool");
      const reply = "Remember the orchard.", state = box.runnerState;
      try {
        await box.send({ reply, pack: box.packA });
        await stopIdleRunner(box);
        if (mode === "linked state") {
          const root = join(dirname(box.remoteCwd), "state");
          await mkdir(root, { recursive: true });
          await rename(root, `${root}-target`);
          await symlink(`${root}-target`, root);
        }
        const lines = (await readFile(box.transcriptPath, "utf8")).trimEnd().split("\n");
        if (mode === "header only") lines.splice(1);
        if (mode === "long header" || mode === "rewrite beyond header limit") {
          lines[0] = JSON.stringify({ ...JSON.parse(lines[0]!), title: "x".repeat(65536) });
        }
        const full = lines.join("\n") + "\n";
        await writeFile(box.transcriptPath, full);
        const sync = box.runner.syncOut!.bind(box.runner);
        let privateCopy: string | undefined, publishedCopy: string | undefined;
        const cuts: string[] = [];
        box.runner.syncOut = async operations => {
          const archive = operations.flatMap(op => op.files).find(file => file.sourcePath === state && file.preserveSourceEntries);
          if (!archive) return sync(operations);
          const journal = join(state, "runner-state.json");
          const cut = JSON.parse(await readFile(journal, "utf8")).lifecycle;
          cuts.push(cut);
          if (cuts.length === 1 && mode.endsWith("after refusal")) throw new Error("fixture archive unavailable");
          if (mode === `${cut} whitespace`) await appendFile(journal, "\n");
          const member = relative(state, box.transcriptPath), copy = join(archive.targetPath, member);
          if (mode.startsWith("short ready ") && mode !== "short ready view" && cuts.length === 1) {
            const warm = dirname(dirname(archive.targetPath));
            privateCopy = join(warm, "current", "runner", member);
            publishedCopy = join(dirname(warm), "current", "runner", member);
            for (const prior of [privateCopy, publishedCopy]) {
              if (mode === "short ready with private" && prior === publishedCopy) continue;
              if (mode === "short ready with published" && prior === privateCopy) continue;
              await mkdir(dirname(prior), { recursive: true });
              await writeFile(prior, full);
            }
            // Only the transfer sees the short view, unless the box itself regressed.
            await writeFile(box.transcriptPath, lines[0] + "\n");
            try { return await sync(operations); }
            finally { if (mode !== "short ready on box") await writeFile(box.transcriptPath, full); }
          }
          const result = await sync(operations);
          if (cut === "ready") {
            privateCopy = join(dirname(dirname(archive.targetPath)), "current", "runner", member);
            if (mode === "short ready view") await writeFile(copy, lines[0] + "\n");
          }
          if (cut === "suspended") {
            if (mode === "missing after ready") await rename(copy, `${copy}.old`);
            if (mode === "rewrite beyond header limit") await writeFile(copy, full.replace("orchard", "pasture"));
            if (mode === "link inside backup") {
              await rename(copy, `${copy}.old`);
              await symlink(`${copy}.old`, copy);
            }
          }
          return result;
        };
        if (mode.endsWith("after refusal")) {
          const failed = await box.send({ reply: "Unavailable.", pack: box.packA, expectFailure: true });
          expect(failed.error, JSON.stringify(box.logs.slice(-5))).not.toBeNull();
          expect(cuts).toEqual(["ready"]);
          box.runner.syncOut = sync;
          if (mode === "live after refusal") {
            // Between the missing journal and its recheck the same Runner
            // instance has a live replacement PID. Never replay across it.
            const execute = box.runner.execute.bind(box.runner);
            let replacement: number | undefined, replayed = false;
            box.runner.execute = async request => {
              if (replacement && request.args?.[2] === "paperclip-runner-lineage-reap") replayed = true;
              const result = await execute(request);
              if (request.args?.[2] === "paperclip-runner-predecessor-reap" && result.stdout.includes("journal_unavailable")) {
                const path = join(state, "runner-process.identity"), marker = (await readFile(path, "utf8")).split("\n");
                replacement = await startService(execute);
                const stat = (await execute({ command: "cat", args: [`/proc/${replacement}/stat`] })).stdout;
                marker[1] = String(replacement);
                marker[4] = `linux:${(await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim()}:${stat.slice(stat.lastIndexOf(") ") + 2).split(" ")[19]}`;
                await writeFile(path, marker.join("\n"));
              }
              return result;
            };
            const stopped = await box.send({ reply: "Must not start.", pack: box.packA, expectFailure: true });
            expect(replacement).toBeGreaterThan(2);
            expect(replayed).toBe(false);
            expect(stopped.error).not.toBeNull();
            expect((await execute({ command: "cat", args: [`/proc/${replacement}/comm`] })).stdout.trim()).toBe("tail");
            expect((await box.driverLog()).filter(row => row.event === "turn/start")).toHaveLength(1);
            return;
          }
        }
        const second = await box.send({ reply: "Next answer.", pack: box.packA, expectFailure: true });
        const log = await box.driverLog();
        const proof = JSON.stringify({ cuts, error: String(second.error), logs: box.logs.filter(line => line.includes("[paperclip-runner]")).slice(-6) });
        if (mode === "short ready on box") {
          expect(cuts, proof).toEqual(["ready"]);
          expect(second.error, proof).not.toBeNull();
          for (const prior of [privateCopy!, publishedCopy!]) expect(await readFile(prior, "utf8")).toBe(full);
          expect(log.filter(row => row.event === "turn/start")).toHaveLength(1);
          return;
        }
        if (["missing after ready", "rewrite beyond header limit", "link inside backup"].includes(mode)) {
          expect(cuts, proof).toEqual(["ready", "suspended"]);
          expect(second.error, proof).not.toBeNull();
          expect(await readFile(privateCopy!, "utf8")).toBe(full);
          expect(log.filter(row => row.event === "turn/start")).toHaveLength(1);
          return;
        }
        expect(second.error, proof).toBeNull();
        expect(second.result?.exitCode).toBe(0);
        if (mode === "spool") expect(box.logs.filter(line => line.includes("No stock Pi transcript"))).toHaveLength(1);
        const thread = log.find(row => row.event === "thread/start")!.thread;
        expect(log.filter(row => row.event === "thread/resume").at(-1)).toMatchObject({ thread, replies: mode === "header only" ? [] : [reply] });
        expect(log.filter(row => row.event === "turn/start").map(row => row.thread)).toEqual([thread, thread]);
        if (mode.startsWith("short ready with")) {
          expect(cuts, proof).toEqual(["ready", "ready", "suspended"]);
          expect((await readFile(publishedCopy!, "utf8")).startsWith(full)).toBe(true);
          await box.send({ reply: "Third answer.", pack: box.packA });
          expect((await box.driverLog()).filter(row => row.event === "turn/start").map(row => row.thread)).toEqual([thread, thread, thread]);
          expect(await box.transcript()).toEqual([reply, "Next answer.", "Third answer."]);
        }
      } finally { await box.close(); }
    }, 180_000);


  realProcessIt.each(["new boot", "same boot", "marker disappeared", "same boot marker disappeared",
    "missing at first read", "linked marker", "replaced marker", "reappeared as file", "reappeared as link"])(
    "proves the predecessor boot: %s", async fault => {
      const box = await conversation();
      const marker = join(box.runnerState, "runner-process.identity");
      try {
        const first = await box.send({ reply: "The submitted turn.", pack: box.packA });
        const previous = await stopIdleRunner(box);
        // The old disk names the preceding boot. Start an unrelated service
        // of the same user, orphaned to PID 1 after the last journal sample.
        if (!fault.startsWith("same boot")) {
          const old = previous.replace(/linux:[a-f0-9-]+:/, `linux:${randomUUID()}:`);
          expect(old).not.toBe(previous);
          await writeFile(marker, old);
        }
        const execute = box.runner.execute.bind(box.runner);
        const servicePid = await startService(execute);
        if (fault === "missing at first read") await rename(marker, `${marker}.old`);
        let moved = false, reappeared = false, reaps = 0;
        let remaining: number[] = [];
        box.runner.execute = async request => {
          if (!moved && request.args?.[2] === "paperclip-runner-recovery-check" &&
              (fault.endsWith("disappeared") || fault.startsWith("reappeared") || fault === "linked marker" || fault === "replaced marker")) {
            moved = true;
            await rename(marker, `${marker}.old`);
            if (fault === "linked marker") await symlink(`${marker}.old`, marker);
            if (fault === "replaced marker") await writeFile(marker, previous.replace(/^[^\n]+/, randomUUID()));
          }
          if (moved && !reappeared && fault.startsWith("reappeared") && request.args?.[0] === "/proc/sys/kernel/random/boot_id") {
            reappeared = true;
            if (fault === "reappeared as link") await symlink(`${marker}.absent`, marker);
            else await writeFile(marker, previous);
          }
          const result = await execute(request);
          if (request.args?.[2] === "paperclip-runner-predecessor-reap") {
            reaps++;
            remaining = JSON.parse(result.stdout.trim().split("\n").at(-1)!).remaining;
          }
          return result;
        };
        const next = await box.send({ reply: "The follow-up.", pack: box.packA, expectFailure: true });
        const proof = box.logs.filter(line => line.includes("[paperclip-runner]")).slice(-6).join("\n");
        expect((await execute({ command: "cat", args: [`/proc/${servicePid}/comm`] })).stdout.trim()).toBe("tail");
        if (fault === "new boot" || fault === "marker disappeared") {
          expect(next.error, proof).toBeNull();
          expect(reaps).toBe(0);
          expect(next.profile.sessionCheckpoint.identity.sessionId).toBe(first.profile.sessionCheckpoint.identity.sessionId);
          expect(await box.transcript()).toEqual(["The submitted turn.", "The follow-up."]);
        } else {
          expect(next.error, proof).not.toBeNull();
          expect(await box.transcript()).toEqual(["The submitted turn."]);
          if (fault === "same boot") {
            expect(reaps).toBe(1);
            expect(proof).not.toContain("tail");
            expect(remaining).toEqual([servicePid]);
            expect(proof).toContain("lineage_unattributed_orphan count=1");
            expect(proof).not.toContain("/dev/null");
          }
        }
        if (fault.endsWith("disappeared")) expect(moved).toBe(true);
        if (fault.startsWith("reappeared")) expect(reappeared).toBe(true);
      } finally { await box.close(); }
    }, 180_000);

  realProcessIt.each(["hydration", "large backup", "torn history", "rewritten history", "appended history", "live runner journal", "live provider journal", "copied runner journal",
    "copied provider journal", "lost second archive", "changed turn", "changed thread", "regressed cursor",
    "other sandbox", "still running", "lost GET", "refused GET", "two lost GETs", "GET deadline", "GET changed runner", "GET changed provider",
    "before first GET runner", "before first GET provider", "unconfirmed inspection", "unconfirmed syncOut", "unconfirmed syncOut with reset", "GET at suspend"])(
    "the next turn respects the suspended cut: %s", async fault => {
      const boat = fault !== "other sandbox";
      const box = await conversation(boat ? "boat" : "test-container");
      const state = box.runnerState, reply = "First turn: remember the orchard.";
      const copied: string[] = [];
      let tars = 0, changed = false, unconfirmed = 0;
      const unknown = "Boat command result_unconfirmed, evidence=unknown (possibly ran).";
      let privateCopy: string | undefined, suspendedCopy: string | undefined;
      try {
        const first = await box.send({ reply, pack: box.packA });
        if (fault !== "still running") await stopIdleRunner(box);
        if (fault === "large backup") {
          // More than the external importer's limit, still a legal backup.
          const entry = JSON.stringify({ type: "custom", customType: "tool-output", data: "x".repeat(1 << 20) }) + "\n";
          for (let i = 0; i < 64; i++) await appendFile(box.transcriptPath, entry);
        }
        const execute = box.runner.execute.bind(box.runner), sync = box.runner.syncOut!.bind(box.runner);
        // Change a real field without invalidating the settled cursor: reach
        // the comparison of two valid journals, not the incomplete-state veto.
        async function recordReconnect() {
          const path = join(state, "runner-state.json");
          const runner = JSON.parse(await readFile(path, "utf8"));
          await writeFile(path, JSON.stringify({ ...runner, reconnectCount: (runner.reconnectCount ?? 0) + 1 }));
        }
        box.runner.execute = async request => {
          const script = request.args?.[1] ?? "";
          if (!changed && fault.startsWith("before first GET") && script.includes("base64 <") &&
              script.includes("runner-state.json") && script.includes("codex-provider-state.json")) {
            const initial = await execute(request);
            // Change state after the initial inspection, before the first transfer.
            if (fault.endsWith("runner")) await recordReconnect();
            else await appendFile(join(state, "codex-provider-state.json"), "\n");
            changed = true;
            return initial;
          }
          if (fault === "unconfirmed inspection" && !unconfirmed && script.includes("base64 <") &&
              script.includes("runner-state.json") && script.includes("codex-provider-state.json")) {
            unconfirmed++;
            throw new Error(unknown);
          }
          // Wait for the actual exit report: a Runner can still publish its
          // final acknowledgement after it first writes lifecycle=suspended.
          if (!changed && copied.length === 1 && script.includes("base64 <") && script.includes("runner-state.json")
              && box.logs.some(line => line.includes("runner_remote_process_exited lifecycle=suspended"))
              && ["changed turn", "changed thread", "regressed cursor"].includes(fault)) {
            const runnerPath = join(state, "runner-state.json");
            const runner = JSON.parse(await readFile(runnerPath, "utf8"));
            if (runner.lifecycle === "suspended") {
              changed = true;
              if (fault === "changed thread") {
                const path = join(state, "codex-provider-state.json");
                await writeFile(path, JSON.stringify({ ...JSON.parse(await readFile(path, "utf8")), threadId: randomUUID() }));
              } else await writeFile(runnerPath, JSON.stringify({ ...runner, ...(fault === "changed turn"
                ? { turnId: randomUUID() } : { nextSourceSeq: 1, ackedSourceSeq: 0 }) }));
            }
          }
          if (script.includes(".paperclip-checkpoint-") && script.includes("tar ") && script.includes(state)) {
            tars++;
            const journal = JSON.parse(await readFile(join(state, "runner-state.json"), "utf8"));
            // Inject the transport failure only at the preliminary tar of the
            // suspend-only close. The provider transfer runs a real archive.
            if (journal.lifecycle === "suspended" && fault !== "still running" && fault !== "large backup") {
              return { exitCode: 1, signal: null, timedOut: false, startedAt: new Date().toISOString(), pid: null,
                stdout: "", stderr: "tar: ./restored-file: file changed as we read it\n" };
            }
          }
          return execute(request);
        };
        box.runner.syncOut = async operations => {
          const archive = operations.flatMap(op => op.files).find(file => file.sourcePath === state && file.preserveSourceEntries);
          if (!archive) return sync(operations);
          const cut = JSON.parse(await readFile(join(state, "runner-state.json"), "utf8"));
          copied.push(cut.lifecycle);
          const reset = { cause: Object.assign(new Error("socket closed"), { code: "ECONNRESET" }) };
          if (fault.startsWith("unconfirmed syncOut")) throw new Error(unknown, fault.endsWith("reset") ? reset : undefined);
          if (fault === "GET deadline") throw new Error("Boat signed download failed: deadline reached", reset);
          if ((cut.lifecycle === "ready" && (fault === "two lost GETs" || (copied.length === 1 &&
              ["lost GET", "refused GET", "GET changed runner", "GET changed provider"].includes(fault)))) ||
              (cut.lifecycle === "suspended" && fault === "GET at suspend")) {
            if (fault === "GET changed runner") await recordReconnect();
            if (fault === "GET changed provider") await appendFile(join(state, "codex-provider-state.json"), "\n");
            if (fault === "two lost GETs" || fault === "refused GET") throw new Error("Boat signed download failed: the transfer was refused", reset);
            throw new Error("Boat signed download failed");
          }
          if (cut.lifecycle === "suspended" && fault === "lost second archive") throw new Error("fixture lost the suspended archive");
          const transcript = relative(state, box.transcriptPath);
          if (cut.lifecycle === "suspended" && fault.endsWith("history")) {
            // Only the view on the box changes during the actual transfer.
            // Neither journal nor the received archive is edited.
            suspendedCopy = join(dirname(dirname(archive.targetPath)), "current", "runner", transcript);
            const full = await readFile(box.transcriptPath, "utf8");
            expect(full).toContain(reply);
            expect(await readFile(privateCopy!, "utf8")).toBe(full);
            const visible = fault === "torn history" ? full.split("\n")[0] + "\n"
              : fault === "rewritten history" ? full.replace("orchard", "pasture")
              : full + JSON.stringify({ type: "custom", customType: "suspension" }) + "\n";
            await writeFile(box.transcriptPath, visible);
            try {
              const transferred = await sync(operations);
              expect(await readFile(join(archive.targetPath, transcript), "utf8")).toBe(visible);
              return transferred;
            } finally { await writeFile(box.transcriptPath, full); }
          }
          const result = await sync(operations);
          expect(await readFile(join(archive.targetPath, transcript), "utf8")).toContain(reply);
          if (cut.lifecycle === "ready") privateCopy = join(dirname(dirname(archive.targetPath)), "current", "runner", transcript);
          if (cut.lifecycle === "suspended" && fault.endsWith("journal")) {
            // Keep the same identity but change the state. Provider bytes
            // are exact even when only their whitespace changed.
            const root = fault.startsWith("live") ? state : archive.targetPath;
            if (fault.includes("runner")) await writeFile(join(root, "runner-state.json"), JSON.stringify({ ...cut, nextSourceSeq: 1 }));
            else await appendFile(join(root, "codex-provider-state.json"), "\n");
          }
          return result;
        };
        const second = await box.send({ reply: "Second turn.", pack: box.packA, expectFailure: true });
        const log = await box.driverLog();
        const original = log.find(row => row.event === "thread/start")!;
        const proof = JSON.stringify({ copied, tars, error: String(second.error),
          code: second.error ? nativeSessionFailureSourceCode(second.error) : null,
          diagnostics: box.logs.filter(line => line.includes("[paperclip-runner]")).slice(-5) });
        const paths = box.logs.filter(line => line.includes("Exited idle Runner save:"));
        if (fault === "still running") {
          expect(paths).toHaveLength(0);
          expect(copied, proof).toEqual([]);
          expect(second.result?.exitCode, proof).toBe(0);
        } else if (fault.startsWith("before first GET")) {
          expect(changed).toBe(true);
          expect(copied, proof).toEqual([]);
          expect(proof).toContain("runner_warm_checkpoint_state_changed");
          expect(second.error).toBeTruthy();
          expect(log.filter(row => row.event === "turn/start")).toHaveLength(1);
          expect(await box.transcript()).toEqual([reply]);
        } else if (["hydration", "large backup", "appended history", "lost GET", "refused GET", "unconfirmed inspection"].includes(fault)) {
          expect(unconfirmed).toBe(fault === "unconfirmed inspection" ? 1 : 0);
          expect(second.error, proof).toBeNull();
          expect(second.result?.exitCode).toBe(0);
          expect(second.profile.sessionCheckpoint.identity.sessionId).toBe(first.profile.sessionCheckpoint.identity.sessionId);
          expect(copied).toEqual(fault.endsWith(" GET") ? ["ready", "ready", "suspended"] : ["ready", "suspended"]);
          expect(tars).toBe(0);
          expect(paths).toEqual([expect.stringContaining("provider archive")]);
          const resumed = log.filter(row => row.event === "thread/resume").at(-1);
          expect(resumed?.thread).toBe(original.thread);
          expect(resumed?.replies).toEqual(fault === "large backup" ? [reply, ...Array(64).fill(null)] : [reply]);
          expect(log.filter(row => row.event === "turn/start").map(row => row.thread)).toEqual([original.thread, original.thread]);
          expect(await box.transcript()).toEqual([reply, "Second turn."]);
        } else {
          if (fault === "two lost GETs" || fault === "GET deadline" || fault.startsWith("GET changed") || fault.startsWith("unconfirmed syncOut")) {
            if (fault === "GET deadline") expect(proof).toContain("Boat signed download failed: deadline reached");
            expect(copied, proof).toEqual(fault === "two lost GETs" ? ["ready", "ready"] : ["ready"]);
            expect(second.error, proof).toBeTruthy();
            if (fault.startsWith("GET changed")) expect(proof).toContain("runner_warm_checkpoint_state_changed");
          } else if (fault === "other sandbox") {
            expect(copied).toEqual([]);
            expect(tars).toBeGreaterThan(0);
            expect(paths).toEqual([expect.stringContaining("tar")]);
            expect(String(second.error), proof).toContain("runner_remote_checkpoint_snapshot_failed: source_changed");
          } else if (fault.endsWith("history")) {
            expect(copied, proof).toEqual(["ready", "suspended"]);
            const full = await readFile(box.transcriptPath, "utf8");
            const published = await readFile(suspendedCopy!, "utf8").catch((err: NodeJS.ErrnoException) => {
              if (err.code !== "ENOENT") throw err;
              return undefined;
            });
            expect(published, "must not publish the torn transcript").toBeUndefined();
            expect(await readFile(privateCopy!, "utf8")).toEqual(full);
            expect(String(second.error), proof).toContain("export_session_identity_conflict");
          } else if (["changed turn", "changed thread", "regressed cursor"].includes(fault)) {
            expect(changed, proof).toBe(true);
            expect(String(second.error), proof).toContain("runner_warm_checkpoint_state_changed");
          } else {
            expect(copied, proof).toEqual(["ready", "suspended"]);
            expect(String(second.error), proof).toContain(fault.endsWith("journal")
              ? "runner_warm_checkpoint_state_changed" : fault === "GET at suspend" ? "Boat signed download failed" : "fixture lost the suspended archive");
          }
          if (boat && (copied.includes("suspended") || changed)) expect(await readFile(privateCopy!, "utf8")).toContain(reply);
          expect(log.filter(row => row.event === "turn/start")).toHaveLength(1);
          expect(await box.transcript()).toEqual([reply]);
        }
      } finally { await box.close(); }
    }, 180_000);
});

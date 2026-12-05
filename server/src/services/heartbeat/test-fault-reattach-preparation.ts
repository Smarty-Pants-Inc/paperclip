// TEST BUILD ONLY (ns-pair3, cutrefuse P9). Never merged; never on hq.
//
// Fails ONE instruction preparation that runs under a live remote re-attach
// claim, with an ordinary I/O error, before the executor is entered. It takes
// no lock, kills no process and edits no row: the run then fails by the
// server's own unchanged failure path.
//
// Armed only by a control file (default /paperclip/test-fault/reattach-preparation,
// or the path in PAPERCLIP_TEST_FAULT_REATTACH_PREPARATION). Its first word is
// the run id to fail, or "*" for the first re-attach preparation to arrive.
// The hit renames the file to <file>.fired, so it fires once, appends one JSON
// line to <file>.receipt and writes one "[test-fault] FAIL" line to stderr.
import { appendFileSync, readFileSync, renameSync } from "node:fs";

const DEFAULT_CONTROL_PATH = "/paperclip/test-fault/reattach-preparation";

export function testFaultReattachPreparation(input: { runId: string; claimKind: string | undefined }): void {
  if (input.claimKind !== "reattach_remote_runner") return;
  const controlPath = process.env.PAPERCLIP_TEST_FAULT_REATTACH_PREPARATION?.trim() || DEFAULT_CONTROL_PATH;
  let target: string;
  try { target = readFileSync(controlPath, "utf8").trim().split(/\s+/)[0] ?? ""; } catch { return; }
  if (target !== "*" && target !== input.runId) return;
  try { renameSync(controlPath, `${controlPath}.fired`); } catch { return; }
  const receipt = { fault: "reattach_preparation_failure", runId: input.runId, claimKind: input.claimKind,
    pid: process.pid, at: new Date().toISOString() };
  try { appendFileSync(`${controlPath}.receipt`, `${JSON.stringify(receipt)}\n`); } catch { /* the log line still records it */ }
  try { process.stderr.write(`[test-fault] FAIL ${JSON.stringify(receipt)}\n`); } catch { /* ignore */ }
  throw Object.assign(new Error("EIO: i/o error, read (TEST-only injected instruction preparation failure)"),
    { code: "EIO", errno: -5, syscall: "read" });
}

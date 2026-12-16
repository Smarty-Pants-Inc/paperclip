// The Hindsight Pages publisher program. The Boat add-on grants root to exactly one program
// text, pinned by sha256, so the controller must send that text unchanged. The text belongs to the add-on, not to
// this repository: the deployment supplies it as a file. Without the file (or with a file whose sha256 differs
// from the deployment's pin) Pages stay unavailable; the add-on would refuse a changed text anyway.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

export type HindsightPagesMode = "retire" | "stage" | "switch" | "recover" | "cleanup" | "readback";

export type HindsightPagesProgram = { text: string; sha256: string };

/**
 * PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE: the program text, exactly as the add-on ships it.
 * PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_SHA256: the add-on's pinned digest (required); a different file is not used.
 * Returns a short reason instead of a program when it cannot be used.
 */
// One accepted program per process: every run shares this text instead of reading its own copy of the file.
let loadedProgram: { file: string; program: HindsightPagesProgram } | null = null;

export function loadHindsightPagesProgram(env: NodeJS.ProcessEnv = process.env): HindsightPagesProgram | string {
  const file = env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE?.trim();
  if (!file) return "program_not_configured";
  const pin = env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_SHA256?.trim().toLowerCase();
  if (pin && loadedProgram?.file === file && loadedProgram.program.sha256 === pin) return loadedProgram.program;
  let text: string;
  try { text = readFileSync(file, "utf8"); } catch { return "program_unreadable"; }
  const sha256 = createHash("sha256").update(text).digest("hex");
  const pinned = env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_SHA256?.trim().toLowerCase();
  if (!pinned) return "program_digest_not_pinned";
  if (pinned !== sha256) return "program_digest_mismatch";
  loadedProgram = { file, program: { text, sha256 } };
  return loadedProgram.program;
}

/** The exact gate shape: /usr/bin/python3 -I -B -c PROGRAM mode args; no env; stdin for stage only. */
export function hindsightPagesPublisherInvocation(program: HindsightPagesProgram, mode: HindsightPagesMode, args: readonly string[]) {
  return { command: "/usr/bin/python3", args: ["-I", "-B", "-c", program.text, mode, ...args] };
}

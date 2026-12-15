import type { Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { secretOutputForms } from "./agent-identity-redaction.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";

/**
 * Reviewer-private text that a run was given in memory.
 *
 * A run may carry text that readers of its task must not see: a reviewer's
 * finding body is visible to readers of the reviewer's task, not the writer's.
 * The text is not stored on writer-side rows (they carry ordinals and digests).
 * When the run's output can repeat it, the output redactors mask it before
 * any log, excerpt, result or event is written.
 *
 * The registry holds the text in memory only. It is keyed by run id. Every
 * output redactor that a run creates attaches here, and text registered for
 * that run joins that redactor's in-memory protected values: at once while the
 * redactor is alive, and at attach while the run executes in this process.
 * They are masked in free text, output streams and
 * content references (`ref`, `*Ref`). Typed protocol fields keep their values,
 * and the values never join the secret sources that run preparation persists.
 * After a restart, the caller registers the text again from its receipt.
 *
 * Masking is by exact whole value, 8 characters or more; prose is not split
 * into lines, and a partial quote is not masked. The caller registers each unit
 * it hands over (the rendered block and each finding body). A short key or path
 * that the run echoes itself counts as the run's own output.
 */

/** `exact`: texts masked at any length (a provider's classified secret); a sink that has no floor may ignore it. */
export type ProtectedTextSink = { addProtectedValues(texts: readonly string[], options?: { exact?: boolean }): void };

const MAX_ESCAPE_DEPTH = 3;
const STORED_TEXT_READ_DEADLINE_MS = 30_000;
/**
 * Per run, in this process. `texts` is kept only while an owner of the run (its execution here) is open and the run
 * has not ended. Redactors are weak: an entry with no owner goes when its last redactor is collected.
 */
type RunProtectedText = { owners: number; ended: boolean; texts: string[]; exactTexts: string[]; sinks: Set<WeakRef<ProtectedTextSink>> };
const runs = new Map<string, RunProtectedText>();
const forget = (runId: string, run: RunProtectedText) => {
  if (run.owners === 0 && run.sinks.size === 0 && runs.get(runId) === run) runs.delete(runId);
};
const collected = new FinalizationRegistry<{ runId: string; ref: WeakRef<ProtectedTextSink> }>(({ runId, ref }) => {
  const run = runs.get(runId);
  if (!run) return;
  run.sinks.delete(ref);
  forget(runId, run);
});
const entry = (runId: string) => {
  let run = runs.get(runId);
  if (!run) runs.set(runId, run = { owners: 0, ended: false, texts: [], exactTexts: [], sinks: new Set() });
  return run;
};

/** The text at JSON escape depths 0 to 3: raw, and as it appears nested in serialized events. */
export function protectedTextForms(texts: readonly string[]): string[] {
  const out = new Set<string>();
  for (const text of texts) {
    let form = text;
    for (let depth = 0; depth <= MAX_ESCAPE_DEPTH && form; depth++) {
      out.add(form);
      form = JSON.stringify(form).slice(1, -1);
    }
  }
  return [...out];
}

/**
 * Register text the run must not write to its output. Every redactor of the run that is alive in this process takes
 * it. It is kept for the run's later redactors only while the run executes here (see holdRunProtectedText) and has
 * not ended; otherwise those redactors load the run's stored values (registerStoredRunProtectedText).
 */
export function registerRunProtectedText(runId: string, texts: readonly string[], exactTexts: readonly string[] = []): void {
  const added = protectedTextForms(texts.filter((text) => typeof text === "string" && text.length > 0));
  const exact = protectedTextForms(exactTexts.filter((text) => typeof text === "string" && text.trim().length > 0));
  const run = runs.get(runId);
  if ((added.length === 0 && exact.length === 0) || !run) return;
  for (const sink of [...run.sinks].flatMap((ref) => ref.deref() ?? [])) {
    if (added.length) sink.addProtectedValues(added);
    if (exact.length) sink.addProtectedValues(exact, { exact: true });
  }
  if (run.owners > 0 && !run.ended) {
    run.texts = [...new Set([...run.texts, ...added])];
    run.exactTexts = [...new Set([...run.exactTexts, ...exact])];
  }
}

/** Attach one of the run's output redactors. Safe to call for every run: nothing is held once the redactor is gone. */
export function attachRunOutputRedactor<T extends ProtectedTextSink>(runId: string, redactor: T): T {
  const ref = new WeakRef<ProtectedTextSink>(redactor);
  const run = entry(runId);
  run.sinks.add(ref);
  collected.register(redactor, { runId, ref });
  if (run.texts.length) redactor.addProtectedValues(run.texts);
  if (run.exactTexts.length) redactor.addProtectedValues(run.exactTexts, { exact: true });
  return redactor;
}

/**
 * Open the run's execution in this process; the returned function closes it (idempotent). Text is kept for later
 * redactors only between the two. A same-run retry opens it again and reloads the stored values.
 */
export function holdRunProtectedText(runId: string): () => void {
  const run = entry(runId);
  run.owners += 1;
  run.ended = false;
  let open = true;
  return () => {
    if (!open) return;
    open = false;
    run.owners -= 1;
    if (run.owners === 0) { run.texts = []; run.exactTexts = []; }
    forget(runId, run);
  };
}

/**
 * Give the run's redactors in this process its stored tool values, in the same forms as a live registration (lines,
 * then escape depths). Call it while holding the run, before anything of the run is written. A failed or late read
 * throws, so the dispatch fails before provider work.
 */
export async function registerStoredRunProtectedText(db: Db, companyId: string, runId: string): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("run_protected_text_read_timeout")), STORED_TEXT_READ_DEADLINE_MS);
  });
  try {
    const registry = createRunSecretRedactionRegistry(db);
    const [values, exact] = await Promise.race([Promise.all([registry.redactionValuesForRun(companyId, runId),
      registry.exactRedactionValuesForRun(companyId, runId)]), deadline]);
    registerRunProtectedText(runId, secretOutputForms(values), exact);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * The run ended (its terminal state): drop its text, and keep none registered later (a late approval) until it executes
 * again. Redactors already attached keep their masks, and a later registration still reaches them.
 */
export function releaseRunProtectedText(runId: string): void {
  const run = runs.get(runId);
  if (!run) return;
  run.texts = [];
  run.exactTexts = [];
  run.ended = true;
  forget(runId, run);
}

/**
 * Raw provider trace keeps the provider payload unredacted. A run that captures
 * it cannot carry protected text, so the caller delivers a notice without the
 * text (fail closed).
 */
export function runCapturesRawProviderTrace(run: { contextSnapshot?: unknown; runnerProfileJson?: unknown }): boolean {
  if (parseObject(parseObject(run.contextSnapshot).debug).providerTrace === "raw") return true;
  return parseObject(parseObject(run.runnerProfileJson).providerTrace).mode === "raw";
}

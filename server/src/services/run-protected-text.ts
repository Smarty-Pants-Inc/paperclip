import { parseObject } from "../adapters/utils.js";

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
 * output redactor that a run creates attaches here, and any text registered for
 * that run, before or after the redactor attaches, joins that redactor's
 * in-memory protected values. They are masked in free text, output streams and
 * content references (`ref`, `*Ref`). Typed protocol fields keep their values,
 * and the values never join the secret sources that run preparation persists.
 * After a restart, the caller registers the text again from its receipt.
 *
 * Masking is by exact whole value, 8 characters or more; prose is not split
 * into lines, and a partial quote is not masked. The caller registers each unit
 * it hands over (the rendered block and each finding body). A short key or path
 * that the run echoes itself counts as the run's own output.
 */

export type ProtectedTextSink = { addProtectedValues(texts: readonly string[]): void };

const MAX_ESCAPE_DEPTH = 3;
const forms = new Map<string, string[]>();
const sinks = new Map<string, Set<WeakRef<ProtectedTextSink>>>();
const collected = new FinalizationRegistry<{ runId: string; ref: WeakRef<ProtectedTextSink> }>(({ runId, ref }) => {
  const set = sinks.get(runId);
  if (!set) return;
  set.delete(ref);
  if (set.size > 0) return;
  // No redactor of this run is left alive, so nothing can write its output.
  sinks.delete(runId);
  forms.delete(runId);
});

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

/** Register text the run must not write to its output. Applies to redactors already attached and to later ones. */
export function registerRunProtectedText(runId: string, texts: readonly string[]): void {
  const added = protectedTextForms(texts.filter((text) => typeof text === "string" && text.length > 0));
  if (added.length === 0) return;
  forms.set(runId, [...new Set([...(forms.get(runId) ?? []), ...added])]);
  for (const ref of sinks.get(runId) ?? []) ref.deref()?.addProtectedValues(added);
}

/** Attach one of the run's output redactors. Safe to call for every run: nothing is held once the redactor is gone. */
export function attachRunOutputRedactor<T extends ProtectedTextSink>(runId: string, redactor: T): T {
  const ref = new WeakRef<ProtectedTextSink>(redactor);
  const set = sinks.get(runId) ?? new Set();
  set.add(ref);
  sinks.set(runId, set);
  collected.register(redactor, { runId, ref });
  const existing = forms.get(runId);
  if (existing?.length) redactor.addProtectedValues(existing);
  return redactor;
}

/** Drop the run's protected text once its output can no longer be written. */
export function releaseRunProtectedText(runId: string): void {
  forms.delete(runId);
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

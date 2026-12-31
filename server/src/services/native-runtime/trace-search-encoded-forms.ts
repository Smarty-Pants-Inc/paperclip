import { secretOutputForms } from "../agent-identity-redaction.js";

/**
 * The encoded forms of a registered secret value that search_traces withholds a hit for.
 *
 * The product masks a registered value as it is, trimmed, line by line, and JSON-escaped (secretOutputForms). It has no
 * base64 or percent-encoded form, so a trace passage that quotes a value encoded (an Authorization: Basic header, a
 * query string) would be served. search_traces therefore also WITHHOLDS such a hit; it never masks one in place.
 *
 * A value inside a longer base64 string starts at byte 0, 1 or 2 of a 3-byte group. For each of the three alignments only
 * the characters whose 6 bits lie wholly inside the value's bytes are kept (its stable core), so the value is found
 * wherever it sits, for example inside "user:pass". Standard and URL-safe alphabets. A core is at least
 * MIN_CORE_CHARS characters, so a short core cannot match ordinary text.
 *
 * Percent-encoding has many spellings (encodeURIComponent, form serialization with "+", every byte, either hex case), so
 * check decoded views of a field instead of listing individual spellings.
 */
export const MIN_CORE_CHARS = 8;

export type EncodedForms = {
  /** Base64 cores, matched as they are (base64 is case-sensitive). */
  exact: string[];
};

function base64Cores(form: string): string[] {
  const bytes = Buffer.from(form, "utf8");
  const cores = new Set<string>();
  for (let alignment = 0; alignment < 3; alignment++) {
    const encoded = Buffer.concat([Buffer.alloc(alignment, 0x41), bytes]).toString("base64");
    const core = encoded.slice(Math.ceil((8 * alignment) / 6), Math.floor((8 * (alignment + bytes.length)) / 6));
    cores.add(core);
    cores.add(core.replace(/\+/g, "-").replace(/\//g, "_"));
  }
  return [...cores].filter(core => core.length >= MIN_CORE_CHARS);
}

/** The encoded forms of values that are already screened as they are (each of 8 or more characters). */
export function encodedValueForms(values: readonly string[]): EncodedForms {
  const exact = new Set<string>();
  for (const value of values) {
    for (const form of secretOutputForms([value])) for (const core of base64Cores(form)) exact.add(core);
  }
  return { exact: [...exact] };
}

/** Whether the text holds any encoded form. */
export function holdsEncodedValue(text: string, forms: EncodedForms): boolean {
  return forms.exact.some(core => text.includes(core));
}

const PERCENT_RUN = /(?:%[0-9a-fA-F]{2})+/g;
const decodeRuns = (text: string) => text.replace(PERCENT_RUN, run => Buffer.from(run.replace(/%/g, ""), "hex").toString("utf8"));

const MAX_PERCENT_DEPTH = 4;

/** Check the original and each decoded layer, both as a URL and as a form.
 * Unfold real and JSON-escaped CR/LF at every layer: a line break can itself
 * be percent-encoded. We don't join values split by spaces.
 * Never serve a field that still needs decoding at the depth bound. */
export function hasUnsafeView(text: string, matches: (view: string) => boolean): boolean {
  if (!/[\r\n%+]|\\[rn]/.test(text)) return matches(text);
  let layer = new Set([text]);
  for (let depth = 0; layer.size; depth++) {
    const next = new Set<string>();
    for (const value of layer) {
      const unfolded = value.replace(/[\r\n]/g, "");
      const views = unfolded === value ? [value] : [value, unfolded];
      const joined = unfolded.replace(/\\[rn]/g, "");
      if (joined !== unfolded) views.push(joined);
      for (const view of views) {
        const form = view.replace(/\+/g, " ");
        if (matches(view) || (form !== view && matches(form))) return true;
        if (!/%[0-9a-fA-F]{2}/.test(view)) continue;
        if (depth === MAX_PERCENT_DEPTH) return true;
        next.add(decodeRuns(view));
        if (form !== view) next.add(decodeRuns(form));
      }
    }
    layer = next;
  }
  return false;
}

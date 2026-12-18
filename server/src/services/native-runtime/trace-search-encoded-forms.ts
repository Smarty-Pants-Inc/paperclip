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
 */
export const MIN_CORE_CHARS = 8;

export type EncodedForms = {
  /** Matched as they are (base64 is case-sensitive). */
  exact: string[];
  /** Lower-cased, matched against lower-cased text (percent-encoding hex digits may be either case). */
  lower: string[];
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

function percentForms(form: string): string[] {
  const component = encodeURIComponent(form);
  const everyByte = [...Buffer.from(form, "utf8")].map(byte => `%${byte.toString(16).padStart(2, "0")}`).join("");
  return [component, component.replace(/%20/g, "+"), everyByte].filter(encoded => encoded !== form);
}

/** The encoded forms of values that are already screened as they are (each of 8 or more characters). */
export function encodedValueForms(values: readonly string[]): EncodedForms {
  const exact = new Set<string>(), lower = new Set<string>();
  for (const value of values) {
    for (const form of secretOutputForms([value])) {
      for (const core of base64Cores(form)) exact.add(core);
      for (const encoded of percentForms(form)) lower.add(encoded.toLowerCase());
    }
  }
  return { exact: [...exact], lower: [...lower] };
}

/** Whether the text holds any encoded form. */
export function holdsEncodedValue(text: string, forms: EncodedForms): boolean {
  if (forms.exact.some(core => text.includes(core))) return true;
  if (!forms.lower.length) return false;
  const lowered = text.toLowerCase();
  return forms.lower.some(encoded => lowered.includes(encoded));
}

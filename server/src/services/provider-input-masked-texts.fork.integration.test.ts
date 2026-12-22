import { describe, expect, it, vi } from "vitest";
import { logger } from "../middleware/logger.js";
import { dropMaskedTexts, endMaskedTexts, keepMaskedTexts, PROVIDER_INPUT_ID_HOLDS_VALUE, providerTextMasker, type ProviderExcerpts } from "./provider-input-redaction.js";

// Fork suite. One start keeps what each text became (keepMaskedTexts). Every case compares a masker that uses the table
// with one that does not, so "the same" means the same bytes as masking anew.
const REDACTED = "***REDACTED***";
const scope = ["company", "issue", "run"] as const;
const anew = (values: string[]) => providerTextMasker(values, { scope });

/** What a masker returns, or the name of what it throws. */
function outcome<T>(mask: (value: T) => T, value: T) {
  try { return JSON.stringify(mask(value)); }
  catch (error) { return `throws ${(error as Error).message}`; }
}

/** Small deterministic generator: a failing case can be run again from its seed. */
function random(seed: number) {
  let state = seed >>> 0;
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
  };
  const below = (count: number) => Math.floor(next() * count);
  return { below, pick: <T>(items: readonly T[]) => items[below(items.length)]! };
}

const alphabets = ["ab", "abcdefgh01", "aA0-_/+=.", "a\"\\\n\t ", "é漢😀a", "*REDACT"];
function word(r: ReturnType<typeof random>, max: number) {
  const letters = [...r.pick(alphabets)];
  return Array.from({ length: 1 + r.below(max) }, () => r.pick(letters)).join("");
}
const escaped = (text: string) => JSON.stringify(text).slice(1, -1);
const encodings = [(text: string) => text, escaped, (text: string) => escaped(escaped(text)), (text: string) => escaped(escaped(escaped(text))),
  (text: string) => Buffer.from(text).toString("base64"), (text: string) => encodeURIComponent(text.replace(/[\uD800-\uDFFF]/g, "")),
  (text: string) => Buffer.from(text).toString("hex"), (text: string) => encodeURIComponent(Buffer.from(text).toString("base64"))];

/** Values inside each other, one the start or the end of another, two joined, the mask itself, several lines. */
function someValues(r: ReturnType<typeof random>) {
  const values: string[] = [];
  for (let count = 1 + r.below(5); count > 0; count -= 1) {
    const other = values.length ? r.pick(values) : word(r, 24);
    values.push(r.pick([() => word(r, 30), () => word(r, 9), () => other.slice(0, 1 + r.below(other.length)), () => other.slice(r.below(other.length)),
      () => word(r, 6) + other + word(r, 6), () => other + word(r, 12), () => other + r.pick(values.length ? values : [other]), () => REDACTED,
      () => REDACTED.slice(0, 3 + r.below(9)) + word(r, 6), () => `${word(r, 14)}\n${word(r, 14)}`, () => ` ${other} `])());
  }
  return [...new Set(values.filter(Boolean))].sort((a, b) => b.length - a.length);
}

/** Texts that hold whole values, cut ones, encoded ones, and one value split over two texts. */
function someTexts(r: ReturnType<typeof random>, values: string[]) {
  const texts: string[] = [];
  for (let count = 1 + r.below(4); count > 0; count -= 1) {
    let text = "";
    for (let parts = 1 + r.below(4); parts > 0; parts -= 1) {
      const value = r.pick(values), at = r.below(value.length + 1);
      text += r.pick([() => word(r, 20), () => value, () => r.pick(encodings)(value), () => value.slice(at), () => value.slice(0, at), () => REDACTED, () => " "])();
    }
    texts.push(text);
  }
  const split = r.pick(values), at = r.below(split.length + 1);
  return [...texts, word(r, 8) + split.slice(0, at), split.slice(at) + word(r, 8), split.slice(0, at) + split.slice(at)];
}

const shuffled = (r: ReturnType<typeof random>, values: string[]) => values.map(value => ({ value, at: r.below(1_000_000) }))
  .sort((a, b) => b.value.length - a.value.length || a.at - b.at).map(({ value }) => value);

describe("the masked texts of one start (fork)", () => {
  it("gives the same bytes as masking anew, in 100,000 random cases, also after the values change", () => {
    const cases = Number(process.env.MASKED_TEXT_CASES ?? 100_000), seed0 = Number(process.env.MASKED_TEXT_SEED ?? 1);
    let compared = 0, changed = 0, refused = 0;
    for (let seed = seed0; seed < seed0 + cases; seed += 1) {
      const r = random(seed), start: ProviderExcerpts = new WeakMap();
      let values = someValues(r);
      keepMaskedTexts(start, r.below(20) === 0 ? r.below(600) : undefined);
      const texts = someTexts(r, values);
      let input: Record<string, unknown> = { messages: texts.map((body, index) => ({ id: `m${index}`, body })), objective: r.pick(texts),
        ...(r.below(6) === 0 ? { choice: { id: r.pick(texts), kind: r.pick(texts), label: r.pick(texts) } } : {}),
        ...(r.below(6) === 0 ? { answers: { [r.pick(texts)]: r.pick(texts) } } : {}) };
      for (let step = 0; step < 4; step += 1) {
        const kept = providerTextMasker(shuffled(r, values), { scope, providerExcerpts: start }), plain = anew(values);
        for (let pass = 0; pass < 2; pass += 1) {
          const expected = outcome(plain, input), actual = outcome(kept, input);
          compared += 1;
          if (actual !== expected) expect({ seed, step, pass, values, actual }).toEqual({ seed, step, pass, values, actual: expected });
          if (expected.startsWith("throws")) refused += 1;
          else if (expected !== JSON.stringify(input)) changed += 1;
        }
        // The next step reads the masked copy, as the start does, or the same input again. One value came, went or changed.
        const masked = outcome(plain, input);
        if (r.below(2) && !masked.startsWith("throws")) input = JSON.parse(masked) as typeof input;
        const [more] = someValues(r), part = r.pick(r.pick(texts).split(/(?<=[a-z])/)) || more!;
        values = r.pick([() => values, () => [...values, more!], () => [...values, part], () => values.slice(1), () => [...values.slice(1), more!]])();
        values = [...new Set(values)].sort((a, b) => b.length - a.length);
        if (!values.length) values = [more!];
      }
    }
    process.stderr.write(`[masked texts] ${cases} cases from seed ${seed0}: ${compared} comparisons, ${changed} with a masked text, ${refused} refused\n`);
    expect(compared).toBe(cases * 8);
    expect(changed).toBeGreaterThan(cases);
    expect(refused).toBeGreaterThan(cases / 100);
  }, 600_000);

  /** How often a masker searched this text for this value. */
  function searches(text: string, value: string, work: () => void) {
    const search = String.prototype.indexOf;
    let count = 0;
    String.prototype.indexOf = function (this: string, ...args: Parameters<typeof search>) {
      if (args[0] === value && String(this) === text && !args[1]) count += 1;
      return search.apply(this, args);
    };
    try { work(); } finally { String.prototype.indexOf = search; }
    return count;
  }
  const text = "Entry 1: the ledger of March, with nothing secret in it.", value = "value-0123456789", late = "ledger of March";

  it("works through a text once for a set of values, and again after any change of the set", () => {
    const start: ProviderExcerpts = new WeakMap();
    keepMaskedTexts(start);
    const mask = (values: string[], run = "run") => providerTextMasker(values, { scope: ["company", "issue", run], providerExcerpts: start })(text);
    expect(searches(text, value, () => { mask([value]); mask([value]); })).toBe(1);
    expect(searches(text, value, () => expect(mask([value, late])).toBe(`Entry 1: the ${REDACTED}, with nothing secret in it.`)), "a value came").toBe(1);
    expect(searches(text, value, () => expect(mask([value])).toBe(text)), "a value went").toBe(1);
    expect(searches(text, value, () => mask([value], "another run")), "another run").toBe(1);
  });

  it("gives a masker of the earlier values nothing of the later ones, and the other way round", () => {
    const start: ProviderExcerpts = new WeakMap();
    keepMaskedTexts(start);
    const before = providerTextMasker([value], { scope, providerExcerpts: start });
    before(text);
    const after = providerTextMasker([value, late], { scope, providerExcerpts: start });
    for (let turn = 0; turn < 2; turn += 1) {
      expect(before(text)).toBe(text);
      expect(after(text)).toContain(REDACTED);
    }
  });

  it("refuses an id that holds a value, also when the same characters were masked as text before", () => {
    const start: ProviderExcerpts = new WeakMap();
    keepMaskedTexts(start);
    const mask = providerTextMasker([value], { scope, providerExcerpts: start }), choice = `pick-${value}`;
    expect(mask({ body: choice })).toEqual({ body: `pick-${REDACTED}` });
    for (let turn = 0; turn < 2; turn += 1) {
      expect(() => mask({ body: choice, id: choice })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      expect(() => mask({ answers: { [choice]: "yes" } })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
    }
  });

  it("keeps nothing over its limit, nothing after the start, and nothing without a start", () => {
    const start: ProviderExcerpts = new WeakMap(), mask = () => providerTextMasker([value], { scope, providerExcerpts: start });
    const twice = (work: () => (input: string) => string) => searches(text, value, () => { work()(text); work()(text); });
    expect(twice(mask), "never opened").toBe(2);
    keepMaskedTexts(start, 2 * text.length);
    expect(twice(mask), "over the limit").toBe(2);
    keepMaskedTexts(start);
    const held = mask();
    expect(twice(() => held)).toBe(1);
    dropMaskedTexts(start);
    expect(twice(() => held), "the start is over").toBe(2);
    expect(twice(mask)).toBe(2);
  });

  it("logs one line for a start: how much was masked and how long it took, and nothing of the texts or values", () => {
    const start: ProviderExcerpts = new WeakMap(), info = vi.spyOn(logger, "info").mockImplementation(() => undefined);
    try {
      keepMaskedTexts(start);
      const mask = providerTextMasker([late, value], { scope, providerExcerpts: start });
      mask({ body: text, again: text, other: `Entry 2: ${value}` });
      expect(() => mask({ id: `pick-${value}` })).toThrow(PROVIDER_INPUT_ID_HOLDS_VALUE);
      endMaskedTexts(start, "run-1");
      endMaskedTexts(start, "run-1");
      mask(text);
      expect(info.mock.calls).toEqual([[{ runId: "run-1", entries: 2, bytes: expect.any(Number), passes: 2, values: 2, maskingMs: expect.any(Number) },
        "masked the texts of a run's start"]]);
      const [line] = info.mock.calls[0] as unknown as [{ bytes: number; maskingMs: number }];
      expect(line.bytes).toBeGreaterThan(2 * text.length);
      expect(line.maskingMs).toBeGreaterThanOrEqual(0);
      for (const part of [value, late, "Entry", REDACTED, "pick"]) expect(JSON.stringify(info.mock.calls)).not.toContain(part);
      // A start without registered values masks nothing, and says nothing.
      keepMaskedTexts(start);
      endMaskedTexts(start, "run-2");
      expect(info).toHaveBeenCalledTimes(1);
    } finally { info.mockRestore(); }
  });

  it.each(["get", "set", "clear"] as const)("masks anew when the table's %s fails", method => {
    const start: ProviderExcerpts = new WeakMap(), secret = `Entry 2: ${value}`;
    keepMaskedTexts(start);
    providerTextMasker([value], { scope, providerExcerpts: start })(secret);
    const original = Map.prototype[method] as (...args: unknown[]) => unknown;
    let failed = 0;
    (Map.prototype as unknown as Record<string, unknown>)[method] = function (this: Map<unknown, unknown>, ...args: unknown[]) {
      // Only this start's table holds these texts.
      if ([...this.keys()].some(key => typeof key === "string" && key.startsWith("Entry 2:")) || (method === "set" && String(args[0]).startsWith("Entry 3:"))) {
        failed += 1;
        throw new Error("table failure");
      }
      return original.apply(this, args);
    };
    try {
      expect(providerTextMasker([value, ...(method === "clear" ? [late] : [])], { scope, providerExcerpts: start })(
        method === "set" ? `Entry 3: ${value}` : secret)).toBe(method === "set" ? `Entry 3: ${REDACTED}` : `Entry 2: ${REDACTED}`);
    } finally { (Map.prototype as unknown as Record<string, unknown>)[method] = original; }
    expect(failed).toBeGreaterThan(0);
  });
});

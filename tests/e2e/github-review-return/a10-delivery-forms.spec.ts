import {
  expect, test,
  assessment, bootStack, finding, publicBytes, publicFingerprint, returnRows, reviewCase, runnerWriterConfigured, runnerWriterEnv,
  setReturn, until, type Assessment, type Finding, type Stack,
} from "./harness";

// A10: what a complete failure delivers, by the shape of its
// findings. Each case also publishes the same public bytes as with the opt-in
// off. Only `delivered_full` counts as delivery; `partial` and `notice_only`
// are recorded as what they are.
//
// A delivered state needs a native writer and a real model through the existing
// gateway: the seal renders into the provider turn and `turn.accepted` follows.
// Set HARNESS_GATEWAY_BASE_URL, HARNESS_GATEWAY_KEY_FILE (a file holding the key) and
// HARNESS_MODEL_ID. Without them the suite fails here, by name, rather than passing
// on a process writer that has no provider turn.
const big = (key: string, severity: Finding["severity"], chars: number, fill: string): Finding =>
  finding(key, { severity, body: fill.repeat(chars) });
// Every U+0001 escapes to six bytes in the serialized command: 12,000 of them is 72,000 bytes.
const expanding = "\u0001";

type Expect = { state: string; partial?: boolean; omitted?: (ordinals: unknown[], row: any) => void; publishedInline?: number };
const cases: { name: string; assess: (head: string) => Assessment; policy?: Record<string, unknown>; expect: Expect }[] = [
  {
    name: "unpublished non-empty finding (below the publishing severity)",
    policy: { minimumCommentSeverity: "error" },
    assess: (h) => assessment(h, { score: 2, findings: [finding("w1", { severity: "warning" })] }),
    expect: { state: "delivered_full", publishedInline: 0 },
  },
  {
    name: "info-only failure",
    assess: (h) => assessment(h, { score: 2, findings: [finding("i1", { severity: "info" }), finding("i2", { severity: "info", line: 3 })] }),
    expect: { state: "delivered_full" },
  },
  {
    name: "overflow: 300 findings of 12,000 characters",
    assess: (h) => assessment(h, { score: 1, findings: Array.from({ length: 300 }, (_, i) =>
      big(`ov${String(i).padStart(3, "0")}`, i < 100 ? "error" : i < 200 ? "warning" : "info", 12_000, "x")) }),
    expect: { state: "delivered_partial", partial: true },
  },
  {
    name: "one oversized finding: later, smaller findings are kept",
    assess: (h) => assessment(h, { score: 1, findings: [
      ...Array.from({ length: 8 }, (_, i) => big(`big${i}`, "error", 12_000, expanding)),
      finding("small-last", { severity: "info", body: "a short finding after the large ones" }),
    ] }),
    expect: { state: "delivered_partial", partial: true, omitted: (ordinals, row) => {
      // Writer-side receipts carry ordinals, never reviewer-authored keys.
      // Exactly one finding is left out, and it is not the small one after it (the ordinal base is the ledger's to name).
      expect(ordinals).toHaveLength(1);
      expect(row.result.included).toBe(row.result.total - 1);
      expect(JSON.stringify(row.result)).not.toMatch(/big\d|small-last/);
    } },
  },
  {
    name: "zero findings",
    assess: (h) => assessment(h, { score: 2, findings: [] }),
    expect: { state: "notice_only" },
  },
];

test.describe.serial("A10: delivery forms", () => {
  let stack: Stack;
  test.beforeAll(async () => {
    expect(runnerWriterConfigured(), `set ${runnerWriterEnv.join(", ")}: A10 needs a native writer with a real model`).toBe(true);
    stack = await bootStack("a10");
  });

  for (const kase of cases) {
    test(kase.name, async () => {
      test.setTimeout(30 * 60_000);
      const policy = kase.policy ?? {};
      await setReturn(stack, false, { minimumCommentSeverity: "warning", ...policy });
      const off = await reviewCase(stack, { label: `${kase.name} off`, assess: kase.assess });
      const offBytes = await publicFingerprint(off);

      await setReturn(stack, true, { minimumCommentSeverity: "warning", ...policy });
      const on = await reviewCase(stack, { label: `${kase.name} on`, runnerWriter: true, assess: kase.assess });
      const row = await until("the return row ends", async () => {
        const [r] = await returnRows(stack, on.reviewId);
        return r?.result?.final === true ? r : null;
      }, 20 * 60_000, 2_000);

      expect(row.payload.disposition).toBe("deliver");
      expect(row.result.state).toBe(kase.expect.state);
      if (kase.expect.partial) {
        expect(row.result.included).toBeLessThan(row.result.total);
        expect(row.result.included).toBeGreaterThan(0);
        kase.expect.omitted?.(row.result.omittedKeys ?? [], row);
      }
      if (kase.expect.state === "delivered_full") expect(row.result.included).toBe(row.result.total);
      // Delivery is counted by the product only for delivered_full (never partial, never a notice).
      expect(JSON.stringify(row.payload), "no finding text on the ledger row").not.toContain("GRR-FINDING");
      expect(await publicFingerprint(on), "public bytes unchanged by the opt-in").toBe(offBytes);
      if (kase.expect.publishedInline !== undefined) {
        const comments = (await publicBytes(on)).comments.filter((x) => x.kind === "review");
        expect(comments).toHaveLength(kase.expect.publishedInline);
      }
    });
  }
});

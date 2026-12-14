import {
  expect, test,
  allReturnRows, assessment, bootStack, finding, publicFingerprint, returnRows, reviewCase, setReturn,
  writerActivity, type Assessment, type Stack,
} from "./harness";

// A5 and A6. A published assessment that is not a complete
// failure retires: one `retire` ledger row, born final, no wake and no run on
// the writer task, and the public check and comments are byte-for-byte what the
// same assessment publishes with the opt-in off.
test.describe("A5/A6: success, neutral, incomplete and score 0 retire", () => {
  let stack: Stack;
  test.beforeAll(async () => { stack = await bootStack("a5a6"); });

  const cases: { name: string; ratingThreshold?: number | null; assess: (head: string) => Assessment; conclusion: string }[] = [
    { name: "A5 success", assess: (h) => assessment(h, { score: 5, findings: [] }), conclusion: "success" },
    { name: "A5 neutral (no threshold)", ratingThreshold: null, assess: (h) => assessment(h, { score: 2, findings: [finding("n1")] }), conclusion: "neutral" },
    { name: "A6 incomplete", assess: (h) => assessment(h, { score: 3, complete: false, findings: [finding("i1")] }), conclusion: "action_required" },
    { name: "A6 score 0", assess: (h) => assessment(h, { score: 0, findings: [finding("z1")] }), conclusion: "action_required" },
  ];

  for (const kase of cases) {
    test(kase.name, async () => {
      const policy = { ratingThreshold: kase.ratingThreshold === undefined ? 5 : kase.ratingThreshold };
      // Control first: the same assessment with the opt-in off.
      await setReturn(stack, false, policy);
      const off = await reviewCase(stack, { label: `${kase.name} off`, assess: kase.assess });
      expect(off.conclusion).toBe(kase.conclusion);
      expect(await returnRows(stack, off.reviewId), "opt-in off stages no row").toHaveLength(0);
      const offBytes = await publicFingerprint(off);

      await setReturn(stack, true, policy);
      const on = await reviewCase(stack, { label: `${kase.name} on`, assess: kase.assess });
      expect(on.conclusion).toBe(kase.conclusion);
      const rows = await returnRows(stack, on.reviewId);
      expect(rows, "exactly one ledger row for the processed assessment").toHaveLength(1);
      const [row] = rows;
      expect(row.provider_action_id).toBe(`github_review_writer_return:${on.assessmentActionId}`);
      expect(row.payload).toMatchObject({ version: 1, disposition: "retire", reviewId: on.reviewId });
      expect(row.status).toBe("processed");
      expect(row.result).toMatchObject({ state: "recorded", final: true });
      expect(JSON.stringify(row.payload) + JSON.stringify(row.result), "ids and digests only: no finding text").not.toContain("GRR-FINDING");

      const activity = await writerActivity(stack, on);
      expect(activity.wakes, "retirement is never a wake").toHaveLength(0);
      expect(activity.runs).toHaveLength(0);
      test.info().annotations.push({ type: "independent writer activity", description: JSON.stringify(activity.independent) });
      expect(await publicFingerprint(on), "public check and comments unchanged by the opt-in").toBe(offBytes);
    });
  }

  test("no delivery row exists for these reviews", async () => {
    const rows = await allReturnRows(stack);
    expect(rows.every((r: any) => r.payload.disposition === "retire")).toBe(true);
  });
});

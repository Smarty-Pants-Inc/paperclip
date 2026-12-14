import {
  expect, test,
  OPEN_STATES, assessment, bootStack, finding, idleReport, returnRows, reviewCase, setReturn, until, type Stack,
} from "./harness";

// A11: the idle-history proof passes after the terminal states
// and blocks while a return row is pending or parked. Read through the
// instance's own idle report, check `chat_actions`, which covers every row.
test.describe("A11: idle-history proof", () => {
  let stack: Stack;
  test.beforeAll(async () => { stack = await bootStack("a11"); await setReturn(stack, true); });

  test("passes after a retire row and after a delivery row's terminal end", async () => {
    const retired = await reviewCase(stack, { label: "a11 retire", assess: (h) => assessment(h, { score: 5 }) });
    const retiredRows = await returnRows(stack, retired.reviewId);
    expect(retiredRows, "a retire row exists for the processed assessment").toHaveLength(1);
    expect(retiredRows[0].result).toMatchObject({ final: true });
    await until("chat_actions check passes", async () => (await idleReport()).chatActions === "none", 60_000);

    // A complete failure whose writer cannot be woken ends without delivery: the PR is unregistered.
    const ended = await reviewCase(stack, { label: "a11 unregistered", register: false, assess: (h) => assessment(h, { score: 2, findings: [finding("u1")] }) });
    await until("the unregistered return reaches an end state", async () => {
      const rows = await returnRows(stack, ended.reviewId);
      return rows.length === 1 && rows[0].result?.final === true ? rows[0] : null;
    }, 120_000);
    const endRows = await returnRows(stack, ended.reviewId);
    expect(endRows).toHaveLength(1);
    expect(endRows[0].result.state).toBe("owner_missing");
    await until("chat_actions check passes after the end state", async () => (await idleReport()).chatActions === "none", 60_000);
  });

  test("blocks while a row is parked behind a busy writer, then passes once it ends", async () => {
    // A native writer: a writer that is not native ends the return at once (`runtime_unsupported`) and never parks.
    const c = await reviewCase(stack, { label: "a11 parked", busyWriter: true, nativeWriter: true, assess: (h) => assessment(h, { score: 2, findings: [finding("parked")] }) });
    const open = await until("the return row is open", async () => {
      const rows = await returnRows(stack, c.reviewId);
      return rows.length === 1 && OPEN_STATES.includes(rows[0].result?.state) ? rows[0] : null;
    }, 120_000);
    expect(open.result?.final).not.toBe(true);
    // Read under the same idle hold as the passing reads; the report is complete only while that hold is quiet.
    await until("an open row holds the instance awake", async () => (await idleReport()).chatActions === "present", 60_000);
    expect((await returnRows(stack, c.reviewId))[0]?.result?.final, "the row was still open when the report said present").not.toBe(true);
    // Switching the repository's opt-in off ends the open row (`disabled`); the proof then passes.
    await c.busy?.release();
    await setReturn(stack, false);
    await until("the open row ends", async () => (await returnRows(stack, c.reviewId))[0]?.result?.final === true, 120_000);
    await until("chat_actions check passes", async () => (await idleReport()).chatActions === "none", 120_000);
  });
});

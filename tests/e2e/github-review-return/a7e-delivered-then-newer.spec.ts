// A7(e): a newer assessment on the same pull request after a return was delivered.
//
// The delivered return stays the terminal `delivered_*` row it is: nothing writes to it, and "retired by a newer
// assessment" is only a reading of it (derived from the higher publication sequence). The newer assessment is a
// success, so it stages its own `retire` row and wakes no one: no second run on the writer task, no second return.
//
// Needs a native writer with a real model through the existing gateway (HARNESS_GATEWAY_*): a delivered state needs
// an accepted provider turn. Without one the case is skipped, not faked.
import {
  assessment, bootStack, expect, finding, returnRows, reviewCase, runnerWriterConfigured, setReturn, test, until,
  type Stack,
} from "./harness";

type SharedHarness = {
  submitReview(s: unknown, o: Record<string, unknown>): Promise<{ reviewId: string; tr: string; conclusion: string }>;
};

const END = (row: any) => row?.result?.final === true;
const DELIVERED = ["delivered_full", "delivered_partial", "notice_only"];

test("A7(e): a newer success after a delivered failure leaves the delivered row unchanged and wakes no one", async () => {
  test.skip(!runnerWriterConfigured(), "needs a native writer with a real model (HARNESS_GATEWAY_*)");
  test.setTimeout(30 * 60_000);
  const stack: Stack = await bootStack("a7e");
  await setReturn(stack, true);
  // The shared harness is untyped ESM; import it by URL (the same module instance harness.ts loads).
  const lib = (await import(new URL("./fixtures/harness.mjs", import.meta.url).href)) as SharedHarness;

  const first = await reviewCase(stack, {
    label: "a7e first", runnerWriter: true, writerRepo: true, writerGitHub: true, reviewMonitor: true,
    assess: (head) => assessment(head, { score: 1, findings: [finding("a7e-div")] }),
  });
  const delivered = await until("the first return is delivered", async () => {
    const [row] = await returnRows(stack, first.reviewId);
    return END(row) && row;
  }, 900_000, 2_000);
  expect(DELIVERED).toContain(delivered.result.state);
  expect(delivered.status).toBe("processed");
  // The delivered row is not final in every field when the state ends: the ledger's own follow-up pass writes the
  // writer's acknowledgment, its follow-up state and the next attempt time after the return run ends. Wait for that
  // pass to finish (the return run, and any continuation run, terminal, and the follow-up done), by condition and
  // not by a fixed sleep, so only a later write can fail the check.
  const settled = await until("the delivered row's follow-up is done and its runs are terminal", async () => {
    const [row] = await returnRows(stack, first.reviewId);
    if (row.result?.followUp !== "done") return null;
    const runIds = [row.result.runId, row.result.continuationRunId].filter((id: unknown): id is string => typeof id === "string");
    const live = runIds.length ? await stack.db`select id from heartbeat_runs where id = any(${runIds}::uuid[])
      and status in ('queued','running','claimed')` : [];
    return live.length === 0 && row;
  }, 300_000, 1_000);
  // Every field the ledger holds on the row, except its update time.
  const snapshot = (row: any) => JSON.stringify({ status: row.status, result: row.result, payload: row.payload });
  const before = snapshot(settled);
  const keysBefore = await stack.db`select id, run_id, idempotency_key from agent_wakeup_requests where company_id=${stack.companyId}
    and idempotency_key like ${"github-review-return:%"} order by created_at`;

  // A newer assessment of the same pull request and head: a success, as a second attempt on the same reviewer task.
  const newer = await lib.submitReview(stack.shared, {
    companyId: stack.companyId, endpointId: stack.endpointId, publicId: stack.publicId, webhookSecret: stack.webhookSecret,
    planDir: stack.planDir, pr: first.pr, plan: assessment(first.head, { score: 5, findings: [] }), attempt: 2, timeoutMs: 240_000,
  });
  expect(newer.reviewId).not.toBe(first.reviewId);
  expect(newer.conclusion).toBe("success");

  // The newer review stages exactly one row, a retire row, born final.
  const retire = await until("the newer review's row is final", async () => {
    const rows = await returnRows(stack, newer.reviewId);
    return rows.length === 1 && END(rows[0]) && rows[0];
  }, 120_000);
  expect(retire.payload).toMatchObject({ disposition: "retire", reviewId: newer.reviewId });
  expect(retire.result.state).toBe("recorded");

  // The delivered row is exactly what it was: the newer assessment changed none of its fields.
  const [after] = await returnRows(stack, first.reviewId);
  expect(snapshot(after)).toBe(before);

  // No one was woken for the newer assessment: the ledger made no further return wake or run.
  const keysAfter = await stack.db`select id, run_id, idempotency_key from agent_wakeup_requests where company_id=${stack.companyId}
    and idempotency_key like ${"github-review-return:%"} order by created_at`;
  expect(keysAfter.map((r: any) => r.id)).toEqual(keysBefore.map((r: any) => r.id));
  expect(keysAfter.filter((r: any) => String(r.idempotency_key ?? "").includes(retire.id))).toHaveLength(0);
});

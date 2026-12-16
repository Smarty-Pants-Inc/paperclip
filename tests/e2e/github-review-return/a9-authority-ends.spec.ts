import { generateKeyPairSync } from "node:crypto";
import {
  expect, test,
  OPEN_STATES, api, assessment, bootStack, finding, githubLog, githubLogMark, heldReads, holdReadOnlyReads, isReadOnlyRequest, isReturnMint, publicFingerprint, releaseReads, returnRows, reviewCase, saveConfiguration, setReturn, until,
  writerActivity, type Case, type Stack,
} from "./harness";

// A9: the opt-in off stages nothing; and when the repository's
// authority changes while a return is open, the return ends with zero turns,
// zero further GitHub requests, and is never resurrected.
//
// "Open" is read from the ledger (`received`, `parked`, `admitted`, `sealed`).
// The writer is kept mid-run so the return cannot be admitted at once; the
// change lands, the writer is released, and the row must already be final.
// Every case that needs an open row uses a native writer without a model: the
// ledger ends a return for a writer that is not native at once
// (`runtime_unsupported`), so such a writer never shows an open row.
const TERMINAL = ["disabled", "connection_changed"];

test.describe("A9: opt-in and authority changes end open returns", () => {
  let stack: Stack;
  test.beforeAll(async () => { stack = await bootStack("a9"); });

  test("opt-in off: no row, and the public bytes are the control's", async () => {
    const assess = (h: string) => assessment(h, { score: 2, findings: [finding("o1")] });
    // Control: the same assessment with the opt-in on. Its PR is unregistered, so its return ends without waking anyone.
    await setReturn(stack, true);
    const control = await reviewCase(stack, { label: "a9 on control", register: false, assess });
    await until("the control's return ends", async () => (await returnRows(stack, control.reviewId))[0]?.result?.final === true, 120_000);
    const controlBytes = await publicFingerprint(control);

    await setReturn(stack, false);
    const c = await reviewCase(stack, { label: "a9 off", assess });
    expect(await returnRows(stack, c.reviewId)).toHaveLength(0);
    const activity = await writerActivity(stack, c);
    expect(activity.wakes).toHaveLength(0);
    expect(activity.runs).toHaveLength(0);
    expect(await publicFingerprint(c), "public check and comments are the opt-in-on control's").toBe(controlBytes);
  });

  const changes: { name: string; apply: (s: Stack) => Promise<void> }[] = [
    { name: "opt-in turned off", apply: (s) => setReturn(s, false) },
    { name: "configuration saved", apply: async (s) => { await saveConfiguration(s, { policy: { instructions: `changed ${Date.now()}` } }); } },
    { name: "bot tools removed", apply: async (s) => { await saveConfiguration(s, { toolsEnabled: false }); } },
    { name: "repository disabled", apply: async (s) => {
      const resources = await api(`/chat-endpoints/${s.endpointId}/resources`);
      await api(`/chat-endpoints/${s.endpointId}/resources`, { resources: resources.map((r: any) => ({ id: r.id, enabled: false })) }, "PUT");
    } },
    { name: "repository disabled and re-enabled", apply: async (s) => {
      const resources = await api(`/chat-endpoints/${s.endpointId}/resources`);
      await api(`/chat-endpoints/${s.endpointId}/resources`, { resources: resources.map((r: any) => ({ id: r.id, enabled: false })) }, "PUT");
      await api(`/chat-endpoints/${s.endpointId}/resources`, { resources: resources.map((r: any) => ({ id: r.id, enabled: true })) }, "PUT");
    } },
    { name: "reconnected with a rotated key", apply: async (s) => {
      // A configured connection repairs its credentials through the reconnect flow; configure refuses it.
      const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
      await api(`/chat-endpoints/${s.endpointId}/setup`, { action: "reconnect", credentials: { appId: String(s.k.APP_ID), privateKey } });
    } },
    { name: "requester's access revoked", apply: async (s) => { await api(`/chat-endpoints/${s.endpointId}/principals/${s.principalId}/link`, undefined, "DELETE"); } },
  ];

  async function restore(s: Stack) {
    // Put the stack back to a working, opted-in state for the next case. Rows already ended stay ended.
    const resources = await api(`/chat-endpoints/${s.endpointId}/resources`);
    await api(`/chat-endpoints/${s.endpointId}/resources`, { resources: resources.map((r: any) => ({ id: r.id, enabled: true })) }, "PUT");
    await saveConfiguration(s, { toolsEnabled: true });
    await s.db`update chat_endpoints set status='active' where id=${s.endpointId}`;
    // Revoking through the product clears the link's Paperclip user, so a revoked link is linked again the way a
    // person does it: a link intent for the GitHub person, confirmed by the Paperclip user. A link with only its
    // status put back would leave the next mention filtered as an unlinked person.
    const [link] = await s.db`select status from chat_identity_links where endpoint_id=${s.endpointId} and principal_id=${s.principalId}`;
    if (link?.status !== "linked") {
      const intent = await api(`/chat-endpoints/${s.endpointId}/principals/${s.principalId}/link-intent`, { expiresInSeconds: 300 });
      const token = new URL(intent.confirmationUrl, "https://paperclip.invalid").searchParams.get("token");
      if (!token) throw new Error("link intent returned no confirmation token");
      await api("/chat-identity-links/confirm", { token });
    }
    const [relinked] = await s.db`select status, paperclip_user_id from chat_identity_links
      where endpoint_id=${s.endpointId} and principal_id=${s.principalId}`;
    if (relinked?.status !== "linked" || relinked.paperclip_user_id !== s.linkedUserId)
      throw new Error(`restore: the requester's link is ${relinked?.status} for ${relinked?.paperclip_user_id}, not the seeded user`);
    await setReturn(s, true);
  }

  for (const change of changes) {
    test(`while parked: ${change.name}`, async () => {
      await restore(stack);
      const c = await reviewCase(stack, { label: `a9 ${change.name}`, busyWriter: true, nativeWriter: true, assess: (h) => assessment(h, { score: 2, findings: [finding("a9")] }) });
      const open = await until("the return row is open", async () => {
        const rows = await returnRows(stack, c.reviewId);
        return rows.length === 1 && OPEN_STATES.includes(rows[0].result?.state) ? rows[0] : null;
      }, 120_000);
      expect(open.payload.disposition).toBe("deliver");
      const mark = await githubLogMark();
      const before = new Date();

      await change.apply(stack);
      await c.busy?.release();
      const ended = await until("the row ends", async () => {
        const [row] = await returnRows(stack, c.reviewId);
        return row?.result?.final === true ? row : null;
      }, 120_000);
      expect(TERMINAL, `ended as ${ended.result.state}`).toContain(ended.result.state);
      expect(ended.status).not.toBe("processed");
      await expectNoTurnAndNoReads(stack, c, mark, before);
    });
  }

  // The pull read is held after the read path's own fence has passed, so a change now is caught by the later gate.
  // This is the gate's proof, not the fence's (the fence is proved by holding the check-run read).
  test("a change while the pull read is held ends at the next gate", async () => {
    await restore(stack);
    // Hold the read-only pull read. It is the return's own request: the publication's reads use the write token.
    const hold = await holdReadOnlyReads();
    const submitted = reviewCase(stack, { label: "a9 between reads", settle: false, nativeWriter: true, assess: (h) => assessment(h, { score: 2, findings: [finding("g1")] }) });
    await until("the read-only read is held", async () => (await heldReads(hold)) > 0, 180_000, 300);
    const c = await submitted;
    const mark = await githubLogMark();
    const before = new Date();
    await saveConfiguration(stack, { policy: { instructions: `between reads ${Date.now()}` } });
    await releaseReads(hold);
    const ended = await until("the row ends", async () => {
      const [row] = await returnRows(stack, c.reviewId);
      return row?.result?.final === true ? row : null;
    }, 120_000);
    expect(TERMINAL).toContain(ended.result.state);
    await expectNoTurnAndNoReads(stack, c, mark, before, { allowHeldRequest: true });
  });

  test("an ended return is not resurrected by restoring the authority", async () => {
    // Self-contained: it creates and ends its own return, so it reads a real row however it is selected.
    await restore(stack);
    const c = await reviewCase(stack, { label: "a9 resurrection", busyWriter: true, nativeWriter: true, assess: (h) => assessment(h, { score: 2, findings: [finding("rz")] }) });
    await until("the return row is open", async () => {
      const rows = await returnRows(stack, c.reviewId);
      return rows.length === 1 && OPEN_STATES.includes(rows[0].result?.state) ? rows[0] : null;
    }, 120_000);
    await setReturn(stack, false);
    await c.busy?.release();
    const ended = await until("the row ends", async () => {
      const [row] = await returnRows(stack, c.reviewId);
      return row?.result?.final === true ? row : null;
    }, 120_000);
    expect(TERMINAL).toContain(ended.result.state);
    const snapshot = JSON.stringify(await returnRows(stack, c.reviewId));
    await restore(stack);
    await new Promise((resolve) => setTimeout(resolve, 5_000)); // test-budget:allow-sleep: a negative reading (no resurrection) needs the drain to have had time to act
    const after = await returnRows(stack, c.reviewId);
    expect(after, "the ended return is still the one row").toHaveLength(1);
    expect(JSON.stringify(after)).toBe(snapshot);
    expect(after[0].id).toBe(ended.id);
  });
});

/** Zero turns, and no GitHub request the return made after the change. */
async function expectNoTurnAndNoReads(stack: Stack, c: Case, mark: number, since: Date, o: { allowHeldRequest?: boolean } = {}) {
  const runs = await stack.db`select id from heartbeat_runs where company_id=${stack.companyId} and agent_id=${stack.writer}
    and created_at > ${since}`;
  expect(runs, "the writer task takes no new run after the change").toHaveLength(0);
  const later = (await githubLog(mark)).filter((r) => (isReadOnlyRequest(r) && !(o.allowHeldRequest && r.held)) || isReturnMint(r));
  expect(later, "no read-only token mint and no read-only GitHub request after the change").toHaveLength(0);
  const accepted = await stack.db`select 1 from heartbeat_runs where company_id=${stack.companyId} and agent_id=${stack.writer}
    and context_snapshot::text like ${"%" + (await returnRows(stack, c.reviewId))[0].id + "%"}`;
  expect(accepted, "no run carries this return").toHaveLength(0);
}

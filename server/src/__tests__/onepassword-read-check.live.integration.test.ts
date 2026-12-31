/**
 * The read check for 1Password pointers against a real 1Password account, through the server's real HTTP routes, a
 * real database and real runs. It runs only with `PAPERCLIP_ONEPASSWORD_LIVE=1`.
 * `PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN` (the service account token) must already be in the environment, put there by a
 * secret store; it is never typed into a command. From the repository root:
 *
 *   PAPERCLIP_ONEPASSWORD_LIVE=1 \
 *   pnpm --filter @paperclipai/server exec vitest run src/__tests__/onepassword-read-check.live.integration.test.ts
 *
 * What it settles, that the fixture file cannot: a 1Password connection made through the connect route, which checks
 * the token with 1Password and stores it as the connection's credential, is one the read check counts, because its
 * credential is the provider's token; and with that connection, the policy binds a pointer onto an agent it serves,
 * gives a person's card for one it does not, and a run of an agent it then blocks starts without the variable.
 *
 * It creates, changes and archives no 1Password item: connecting lists the vaults once, and the read check never reads
 * a field. The pointer names a synthetic field by ids. Everything else it writes goes to a throwaway database. It prints
 * nothing but the codes it has checked, never a value, the token or any text from 1Password.
 */
import { describe, expect, it, vi } from "vitest";
import { expectWithheld, readCheckCompany, useReadCheckServer } from "./helpers/onepassword-read-check-company.js";

const live = process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1";
// Read before the imports above run: the server's modules move the token out of the environment while they load.
const environmentToken = vi.hoisted(() => process.env.PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN);
const token = environmentToken?.trim() ?? "";

describe.skipIf(!live)("the read check LIVE, with a connection made through the connect route", () => {
  const state = useReadCheckServer(() => token);

  it("counts the connection made with the provider's own token, binds and withholds by it", async () => {
    expect(token, "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN is not set").not.toBe("");
    const f = await readCheckCompany(state.server, { quiet: true });
    const report = await f.hire("Report");
    const reviewer = await f.hire("Reviewer");
    const connection = await f.connectThroughRoute(token, [f.lead.id, report.id]);
    const secret = await f.pointer();

    const bound = await f.ask(f.lead, secret.id, report.id);
    expect(f.applied(bound), `binding ${bound.status}`).toBe(true);
    expect(await f.records()).toEqual([expect.objectContaining({ agentId: report.id, configPath: "env.DEPLOY_KEY", proposalId: bound.id })]);
    const card = await f.ask(f.lead, secret.id, reviewer.id);
    expect(f.isCard(card), `binding ${card.status}`).toBe(true);

    await f.toolPolicy({ name: "No vault for the report", policyType: "block", selectors: { connectionId: connection.connectionId, agentId: report.id } });
    const started = await f.runOnTask(report.id);
    expectWithheld(started, "connection_withholds");
    const events = (await f.accessEvents(secret.id)).filter((event) => event.heartbeatRunId === started.run.id);
    expect(events.map((event) => event.errorCode)).toEqual(["connection_withholds"]);
    console.info("read check live: policy binding applied; person's card for an agent the connection does not serve; "
      + "run start withheld with connection_withholds");
  }, 300_000);
});

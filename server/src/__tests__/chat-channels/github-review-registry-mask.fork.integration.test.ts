import { createHash } from "node:crypto";
import { beforeAll, expect, it } from "vitest";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../../services/run-secret-redaction.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

const REGISTERED = "synthetic-granted-secret-4f8d";
const SHORT = "k9Qz2"; // under 8 characters
// An environment secret bound to the run: run preparation puts it in the output secret store, not the registry.
const ENV_BOUND = "synthetic-bound-env-secret-91c3";
const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");
/** Copies of `value` in `text`, counted by hash: every window of its length whose hash is the value's. */
const copiesByHash = (text: string, value: string) => {
  let copies = 0;
  for (let index = 0; index + value.length <= text.length; index++) {
    if (sha256(text.slice(index, index + value.length)) === sha256(value)) copies++;
  }
  return copies;
};

// A review the run writes is published on GitHub: its summary and findings hold none of the run's registered values,
// as a secret the agent read mid-run is registered in the run's registry only.
describeEmbeddedPostgres("chat channels: a GitHub review masked by the run's registry", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  it("publishes the review summary and its finding with no registered value", async () => {
    const f = await rev.publicationRetryFixture();
    for (const value of [REGISTERED, SHORT]) await createRunSecretRedactionRegistry(db).register(f.companyId, f.run.id, value);
    await createRunOutputSecretStore(db).registerAll(f.companyId, f.run.id, [ENV_BOUND]);
    const result = await f.service.execute(f.session, "submit_review", {
      ...f.assessment,
      summary: `Advisory review; the client used ${REGISTERED}.`,
      rationale: `Checked the file with pin ${SHORT}.`,
      findings: [{ key: "note", path: "src/math.ts", line: 1, side: "RIGHT", severity: "error", category: "correctness",
        body: `The test prints ${REGISTERED} and ${SHORT} with ${ENV_BOUND}.` }],
    }, "registry-mask");
    expect(result).toMatchObject({ status: "processed" });
    const published = [...[...f.responseComments.values()].map(comment => comment.body), ...f.inline.map(comment => comment.body)];
    expect(published).toHaveLength(2);
    for (const body of published) {
      for (const value of [REGISTERED, SHORT, ENV_BOUND]) expect(copiesByHash(body, value)).toBe(0);
    }
    expect(published.join("\n")).toContain("The test prints ***REDACTED*** and ***REDACTED*** with ***REDACTED***.");
  }, 30_000);
});

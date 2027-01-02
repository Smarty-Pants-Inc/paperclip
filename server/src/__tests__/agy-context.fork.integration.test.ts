import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "vitest";
import { disposableAgyAccount, startAgyOperatorRun } from "./helpers/agy-operator-run.fork.js";

// Operator account, PostgreSQL, Runner and sidecar: only the external executable is a stand-in.
const cases = ["refresh", "both", "skill", "connection", "instructions", "person", "account", "model", "environment", "none"] as const;
it.skipIf(!disposableAgyAccount).each(cases)("agy across a change: %s", async change => {
  const stack = await startAgyOperatorRun({ instructions: change === "refresh" ? "ENTRY-v1 HOLD-FOR-EDIT" : "ENTRY-v1", comments: ["What word did you choose?"], change });
  try {
    console.log(change, JSON.stringify(stack.runs));
    expect(stack.runs.map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    const requests = (await readFile(join(stack.home, ".gemini/requests"), "utf8")).trim().split("\n").map(line => JSON.parse(line));
    console.log(JSON.stringify(requests));
    expect(requests).toHaveLength(2);
    const [one, two] = requests;
    expect(one).toMatchObject({ prior: [], first: true, skill: "SKILL-v1", note: "NOTE-v1", entry: "ENTRY-v1" });
    expect(two).toMatchObject({ skill: change === "skill" || change === "both" ? "SKILL-v2" : "SKILL-v1",
      note: change === "connection" || change === "both" || change === "refresh" ? "NOTE-v2" : "NOTE-v1", entry: change === "instructions" ? "ENTRY-v2" : "ENTRY-v1" });
    expect(stack.runs.map(row => row.after)).toEqual([one.sessionId, two.sessionId]);
    expect(two.pid).not.toBe(one.pid);
    if (["person", "account", "model", "environment"].includes(change) || process.env.AGY_EXPECT_VERSION_FALLBACK === "1") {
      expect(two.sessionId).not.toBe(one.sessionId);
      expect(two.prior).toEqual([]);
      expect(two.word).not.toBe(one.word);
    } else {
      expect(two.original).toBe("NOTE-v1");
      expect(two.sessionId).toBe(one.sessionId);
      expect(two.prior).toEqual([{ first: true, word: one.word }]);
      expect(two.word).toBe(one.word);
    }
  } finally {
    await stack.close();
  }
}, 270_000);

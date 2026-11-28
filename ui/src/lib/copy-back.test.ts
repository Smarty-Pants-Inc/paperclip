import { describe, expect, it } from "vitest";
import { readCopyBack } from "./copy-back";

// The pure boundary must tolerate unknown server payloads.
describe("readCopyBack", () => {
  const pending = { state: "pending", runId: "run", startedAt: "2026-11-28T10:00:00Z" };
  const saved = { ...pending, state: "saved", finishedAt: "2026-11-28T10:01:00Z" };
  const incomplete = { ...pending, state: "incomplete", lastWholeCopyAt: "2026-11-28T09:00:00Z", reason: "Copy interrupted" };
  const workspace = { metadata: { copyBack: incomplete } };

  it("prefers confirmed workspace metadata, retaining context then result as fallbacks", () => {
    expect(readCopyBack({ runId: "run", contextSnapshot: { copyBack: pending }, resultJson: { copyBack: saved } }, workspace))
      .toEqual({ ...incomplete, startedAt: "2026-11-28T10:00:00.000Z", lastWholeCopyAt: "2026-11-28T09:00:00.000Z" });
    expect(readCopyBack({ contextSnapshot: { copyBack: pending }, resultJson: { copyBack: saved } })?.state).toBe("pending");
    expect(readCopyBack({ resultJson: { copyBack: saved } })?.state).toBe("saved");
    expect(readCopyBack(undefined, workspace)).toEqual({ ...incomplete, startedAt: "2026-11-28T10:00:00.000Z", lastWholeCopyAt: "2026-11-28T09:00:00.000Z" });
    expect(readCopyBack({ contextSnapshot: { copyBack: [] }, resultJson: { copyBack: saved } })?.state).toBe("saved");
  });

  it.each([undefined, null, [], "pending", {}, { state: "pending" },
    { ...pending, state: "unknown" }, { ...pending, runId: "" }, { ...pending, startedAt: "invalid" },
    { ...pending, finishedAt: "invalid" }, { ...pending, lastWholeCopyAt: {} }, { ...pending, reason: 42 },
  ])("ignores a missing or malformed receipt: %j", value => {
    expect(readCopyBack({ contextSnapshot: { copyBack: value } })).toBeNull();
  });

  it("does not attribute another run's shared workspace receipt to this run", () => {
    expect(readCopyBack({ id: "another-run" }, workspace)).toBeNull();
    expect(readCopyBack({ runId: "run" }, workspace)?.state).toBe("incomplete");
  });
});

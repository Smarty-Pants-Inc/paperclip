import { expect, it } from "vitest";

import { attachRoundTripSpans } from "./durable-prp-control-plane.js";

it("puts the run.attach tool-catalog digest and whether the tool set changed on the span the Runner's reply takes", () => {
  const timing = { commandId: "c1", queuedAt: 100, sentAt: 110, firstFrameAt: 4_200, resultAt: 4_210, flushes: [] };
  const spans = attachRoundTripSpans(timing, 4_220, { catalogDigest: "abc123def456", toolsUnchanged: false });
  expect(spans.find(span => span.name === "runner.attach.runner_reply")?.attributes).toEqual({ catalogDigest: "abc123def456", toolsUnchanged: false });
  expect(spans.filter(span => span.attributes)).toHaveLength(1);
  expect(attachRoundTripSpans(timing, 4_220).some(span => "attributes" in span)).toBe(false);
});

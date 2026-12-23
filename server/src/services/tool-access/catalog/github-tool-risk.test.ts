import { describe, expect, it } from "vitest";
import { classifyRisk } from "./descriptors.js";

describe("GitHub connector tool risk", () => {
  it("fails closed on a write tool the provider does not annotate", () => {
    expect(classifyRisk({ name: "push_files" }, "github")).toBe("write");
  });

  it("keeps a provider read-only tool classified as read", () => {
    expect(
      classifyRisk(
        { name: "get_file_contents", annotations: { readOnlyHint: true } },
        "github",
      ),
    ).toBe("read");
  });

  it("keeps named write verbs classified as write", () => {
    expect(classifyRisk({ name: "create_pull_request" }, "github")).toBe(
      "write",
    );
  });

  it("leaves PostHog's conservative fallback unchanged", () => {
    expect(classifyRisk({ name: "brand_new_tool" }, "posthog")).toBe("write");
    expect(
      classifyRisk(
        { name: "query_insight", annotations: { readOnlyHint: true } },
        "posthog",
      ),
    ).toBe("read");
  });
});

import { expect, it } from "vitest";

it("release suite catches an injected failure", () => {
  expect(false).toBe(true);
});

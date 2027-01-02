import { expect } from "vitest";
import { realProcessIt } from "./helpers/native-restart.js";

// Trial of the check for new integration tests. It needs the Runner and is on neither list, so the check has to refuse it.
realProcessIt("is skipped without a word", () => {
  expect(1).toBe(1);
});

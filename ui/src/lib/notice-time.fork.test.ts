import { describe, expect, it } from "vitest";
import { formatNoticeTimes } from "./notice-time.fork";

// The zone is the machine's own, as in a browser: the expected words are made from local times.
const answered = new Date(2026, 11, 23, 15, 40, 10), words = (when: string) => `Your agent goes on without its answer from ${when}: it couldn’t be saved.`;

describe("a moment that the server names in a notice", () => {
  it("is today's time in the reader's zone", () => {
    expect(formatNoticeTimes(words(answered.toISOString()), new Date(2026, 11, 23, 23, 59))).toBe(words("3:40 PM"));
  });
  it("names the day when it is not today", () => {
    expect(formatNoticeTimes(words(answered.toISOString()), new Date(2026, 11, 24, 0, 1))).toBe(words("Dec 23, 3:40 PM"));
  });
  it("is so for a saved copy and for the hours of a missing turn", () => {
    const lost = (saved: string, from: string, to: string) => `Your agent goes on with its memory from ${saved}. The last turn (from ${from} to ${to}) is missing from it.`;
    const began = new Date(2026, 11, 23, 16, 5), ended = new Date(2026, 11, 23, 16, 20);
    expect(formatNoticeTimes(lost(answered.toISOString(), began.toISOString(), ended.toISOString()), new Date(2026, 11, 23, 23, 59))).toBe(lost("3:40 PM", "4:05 PM", "4:20 PM"));
  });
  it("is so for a line that names a saved copy", () => {
    const goes = (when: string) => `Paperclip goes on by itself from the copy of ${when}. It goes on from the saved copy of ${when}.`;
    expect(formatNoticeTimes(goes(answered.toISOString()), new Date(2026, 11, 23, 23, 59))).toBe(goes("3:40 PM"));
  });
  it("leaves every other text as it is", () => {
    for (const text of ["It no longer remembers its last answer above.", words("2026-99-99T00:00:00Z"), `Reopened at ${answered.toISOString()}.`]) expect(formatNoticeTimes(text)).toBe(text);
  });
});

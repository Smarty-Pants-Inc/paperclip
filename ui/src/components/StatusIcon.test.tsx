// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { StatusIcon } from "./StatusIcon";

<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
/**
 * StatusIcon renders the unified {@link StatusGlyph} (one shape per status) at
 * every standalone status surface. These tests lock the glyph rendering, the
 * covered-blocked → "in queue" mapping, the accessible blocked labels, and the
 * size prop.
 */
describe("StatusIcon", () => {
  it("renders the unified glyph (24-unit viewBox), not a bespoke ring", () => {
    const html = renderToStaticMarkup(<StatusIcon status="in_progress" />);
    expect(html).toContain('viewBox="0 0 24 24"');
    expect(html).not.toContain("rounded-full border-2");
  });

  it("drives the glyph colour from the status icon var", () => {
    const html = renderToStaticMarkup(<StatusIcon status="todo" />);
    expect(html).toContain("var(--status-task-icon-todo)");
  });

  it("maps known non-person covered-blocked → In queue (blue, no cyan markers)", () => {
    const html = renderToStaticMarkup(
      <StatusIcon
        status="blocked"
        unblockDescriptor={null}
        blockerAttention={{
          state: "covered",
          reason: "active_child",
          unresolvedBlockerCount: 1,
          coveredBlockerCount: 1,
          attentionBlockerCount: 0,
          stalledBlockerCount: 0,
          sampleBlockerIdentifier: "PAP-9",
          sampleStalledBlockerIdentifier: null,
        }}
      />,
    );
    expect(html).toContain("var(--status-task-icon-in_queue)");
    expect(html).not.toContain("bg-cyan");
    expect(html).not.toContain("border-cyan");
    // The known wait still rides on the accessible label.
    expect(html).toContain("Blocked · waiting on sub-task PAP-9");
  });

  it("does not turn known non-person attention into a red task", () => {
    const html = renderToStaticMarkup(
      <StatusIcon
        status="blocked"
        unblockDescriptor={null}
        blockerAttention={{
          state: "needs_attention",
          reason: "attention_required",
          unresolvedBlockerCount: 3,
          coveredBlockerCount: 2,
          stalledBlockerCount: 0,
          attentionBlockerCount: 3,
          sampleBlockerIdentifier: "PAP-3541",
          sampleStalledBlockerIdentifier: null,
        }}
      />,
    );
    expect(html).toContain("Blocked · waiting on PAP-3541");
    // needs_attention alone is not proof of a human action.
    expect(html).not.toContain("var(--status-task-icon-blocked)");
    expect(html).toContain("var(--status-task-icon-in_queue)");
  });

  it("surfaces stalled-review blocked copy on the accessible label", () => {
    const html = renderToStaticMarkup(
      <StatusIcon
        status="blocked"
        unblockDescriptor={null}
        blockerAttention={{
          state: "stalled",
          reason: "stalled_review",
          unresolvedBlockerCount: 1,
          coveredBlockerCount: 0,
          stalledBlockerCount: 1,
          attentionBlockerCount: 0,
          sampleBlockerIdentifier: "PAP-2279",
          sampleStalledBlockerIdentifier: "PAP-2279",
        }}
      />,
    );
    expect(html).toContain("Blocked · waiting on review");
  });

  it("uses an accessible native button for the icon-only picker trigger", () => {
    const html = renderToStaticMarkup(<StatusIcon status="todo" onChange={() => {}} />);
    expect(html).toContain('viewBox="0 0 24 24"');
    expect(html).toContain('<button type="button"');
    expect(html).toContain('aria-label="Change status (current: Todo)"');
  });
=======
it.each(["in_review", "in_progress"])("animates only the current in-progress glyph when picking a status from %s", async (status) => {
  const host = document.body.appendChild(document.createElement("div"));
  const root = createRoot(host);
  try {
    await act(async () => root.render(<StatusIcon status={status} onChange={vi.fn()} />));
    const trigger = host.querySelector("button")!;
    await act(async () => trigger.click());
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5

    const option = document.querySelector('[role="dialog"] svg[aria-label="In Progress"]');
    expect(option).toBeTruthy();
    const isInProgress = status === "in_progress";
    expect(option!.classList.contains("motion-safe:animate-spin")).toBe(isInProgress);
    expect(trigger.querySelector("svg")!.classList.contains("motion-safe:animate-spin")).toBe(isInProgress);
  } finally {
    await act(async () => root.unmount());
    host.remove();
  }
});

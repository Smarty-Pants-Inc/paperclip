// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { CompanyEmergencyStopCard } from "./CompanyEmergencyStopCard";

it.each([
  [1, "One computer hasn't confirmed it stopped."],
  [3, "3 computers haven't confirmed they stopped."],
] as const)("explains %i missing confirmations without claiming all work stopped", (count, sentence) => {
  const host = document.createElement("div");
  const root = createRoot(host);
  const resume = vi.fn();
  try {
    act(() => root.render(<CompanyEmergencyStopCard companyName="Team" onResume={resume} status={{
      companyId: "team", companyStatus: "paused", emergencyStopped: true, pauseReason: "emergency_stop",
      admissionBlocked: true, verifiedStopped: false, stopReason: null, stoppedAt: new Date(), checkedAt: new Date(),
      activeRuns: 0, queuedRuns: 0, scheduledRetryRuns: 0, activeBrowserSessions: 0, activeControllerLeases: 0,
      liveProviderSandboxes: 0, terminationReceipts: 0, unconfirmedLeaseCount: count, unconfirmedLeases: [],
    }} />));
    const alert = host.querySelector('[role="alert"]');
    expect(alert?.textContent).toContain(`New work is stopped. ${sentence} You can still resume.`);
    expect(host.textContent).not.toContain("Verified stopped");
    act(() => alert!.querySelector("button")!.click());
    expect(resume).toHaveBeenCalledOnce();
  } finally {
    act(() => root.unmount());
  }
});

// @vitest-environment jsdom
// Fork: a card for a blocked task that waits for a person says what that person has to do, also when no other task blocks it.
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { AttentionItem } from "@paperclipai/shared";
import { MemoryRouter } from "@/lib/router";
import { coordinatorCardDetail } from "@/lib/coordinator-attention";
import { BlockedTaskCardBody } from "./NeedsYouCardBodies";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

vi.mock("@/context/CompanyContext", () => {
  const company = () => ({ selectedCompanyId: "company", selectedCompany: { id: "company", issuePrefix: "PAP", name: "Paperclip" } });
  return { useCompany: company, useOptionalCompany: company };
});

const ASK = "Confirm the new bank details.";
const card = (dedupKey: string, whyNow: string, blockingIssue: object | null = null) => ({
  id: "card", companyId: "company", sourceKind: "blocker_attention", dedupKey, whyNow, relatedIssue: null,
  subject: { kind: "issue", id: "task", companyId: "company", identifier: "PAP-1", title: "Pay the invoice", status: "blocked", href: "/PAP/issues/PAP-1", metadata: {} },
  detail: { kind: "blocker", blockingIssue, images: [] },
}) as unknown as AttentionItem;

describe("the card of a blocked task", () => {
  let container: HTMLDivElement, root: Root;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(() => { act(() => root.unmount()); container.remove(); });
  const text = (item: AttentionItem) => {
    act(() => root.render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><BlockedTaskCardBody item={item} companyId="company" /></MemoryRouter></QueryClientProvider>));
    return container.textContent ?? "";
  };

  it("shows what the person has to do when nothing blocks it, once beside a blocker, and not for a stalled chain", () => {
    const own = text(card("blocked-owner:task:2026-12-24T07:00:00.000Z", ASK));
    expect(own).toContain("Blocked");
    expect(own).toContain(ASK);
    expect(text(card("blocked-owner:task:2026-12-24T07:00:00.000Z", ASK, { id: "other", identifier: "PAP-2", title: "Open the account" })).split(ASK)).toHaveLength(2);
    // That line is the server's general one there, and tells nobody anything.
    expect(text(card("blocker:task", "Choose the next owner or action."))).not.toContain("Choose the next owner or action.");
  });

  it("doesn't say under its heading that no one is working on it when it waits for a person", () => {
    expect(coordinatorCardDetail(card("blocked-owner:task:2026-12-24T07:00:00.000Z", ASK), null)).toBeNull();
    expect(coordinatorCardDetail(card("blocker:task", "Choose the next owner or action."), null)).toBe("No one is working on it. Unblock it, reassign it, or nudge its owner.");
  });
});

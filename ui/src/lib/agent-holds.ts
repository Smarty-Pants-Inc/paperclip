import { useCallback } from "react";
import type { Agent } from "@paperclipai/shared";
import { useOptionalCompany } from "@/context/CompanyContext";

// The holds a "Resume" leaves in place (see the server's agent lifecycle), and
// "setup", which has its own way in.
const NOT_A_PAUSE_OF_ITS_OWN = new Set(["budget", "company_archived", "company_paused", "setup"]);

type Holds = Pick<Agent, "companyId" | "lifecycleHolds"> | null | undefined;

/**
 * Everybody is stopped: the company is paused. While it is, no page offers a
 * resume. It would lift the agent's own pause with nothing to see, and the agent
 * would work again as soon as the others go on.
 *
 * The company's own status says so first. An agent's holds follow a start a
 * little later, and no event tells an open page when they have.
 */
export function useStoppedWithEverybody(): (agent: Holds) => boolean {
  const companies = useOptionalCompany()?.companies;
  return useCallback((agent: Holds) => {
    // An agent from a server that sends no holds reads as it always did.
    if (!agent?.lifecycleHolds) return false;
    const status = companies?.find((company) => company.id === agent.companyId)?.status;
    return status ? status === "paused" : agent.lifecycleHolds.includes("company_paused");
  }, [companies]);
}

/** Paused by more than the stop: it stays paused when the others go on. */
export function pausedOnItsOwn(agent: Holds): boolean {
  return Boolean(agent?.lifecycleHolds?.some((hold) => !NOT_A_PAUSE_OF_ITS_OWN.has(hold)));
}

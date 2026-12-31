import type {
  AiBillingPolicy,
  CompanyStatus,
  IssueThreadInteractionKind,
  IssueThreadInteractionResolverPolicy,
  PauseReason,
} from "../constants.js";

export interface InteractionResolverKindGovernance {
  defaultPolicy?: IssueThreadInteractionResolverPolicy;
  cap?: IssueThreadInteractionResolverPolicy;
}

export type InteractionResolverGovernance = Partial<
  Record<IssueThreadInteractionKind, InteractionResolverKindGovernance>
>;

export interface Company {
  id: string;
  name: string;
  description: string | null;
  status: CompanyStatus;
  pauseReason: PauseReason | null;
  pausedAt: Date | null;
  stopReason?: string | null;
  stoppedAt?: Date | null;
  aiBillingPolicy?: AiBillingPolicy;
  issuePrefix: string;
  issueCounter: number;
  budgetMonthlyCents: number;
  spentMonthlyCents: number;
  defaultResponsibleUserId: string | null;
  /**
   * PAP-749 task 1d-lite: the company's default decision owner. When set,
   * ownerless attention cards route to this user's "For you" list; when null
   * they stay in the claimable Unassigned pool. Placement only — it never
   * grants authority, which the resolver policy still gates. Distinct from
   * {@link defaultResponsibleUserId}, which is attribution and is never used
   * to route cards.
   */
  defaultDecisionOwnerUserId: string | null;
  /**
   * PAP-749 task 1d: the budget owner. A budget hard stop also goes to this
   * user's "For you" list, with Raise limit / Keep paused, while the Company
   * view still shows it. `null` leaves the hard stop in Company only.
   * Placement only, like {@link defaultDecisionOwnerUserId}.
   */
  budgetOwnerUserId: string | null;
  /**
   * Member user accounts that are not people, such as the account an automation
   * files tasks through. Card routing never sends a card to one of these through
   * the creator, responsible-member or decision-owner steps. Explicit addressees
   * are unchanged. Empty by default. Present when one company is read (detail,
   * create, update); the directory list leaves it out.
   */
  serviceAccountUserIds?: string[];
  requireBoardApprovalForNewAgents: boolean;
  /**
   * Board-owned text that Paperclip puts first in each new agent's entry
   * instructions file (hires and creates, supplied or default text) before it
   * can run. `null` or empty turns it off. An entry that already starts with it
   * is unchanged; a leading older copy, marked by this text's own first and
   * last lines, is replaced rather than repeated.
   */
  instructionsPrefix?: string | null;
  interactionResolverGovernance: InteractionResolverGovernance;
  feedbackDataSharingEnabled: boolean;
  feedbackDataSharingConsentAt: Date | null;
  feedbackDataSharingConsentByUserId: string | null;
  feedbackDataSharingTermsVersion: string | null;
  /**
   * Whether each person's primary agent in this company may message that
   * person's primary agents in their other companies. On by default for every
   * company. Only a signed-in owner of the company or a signed-in instance
   * admin changes it, through its own route; the general update never does.
   * The server always sends it; a copy saved before it existed reads as on.
   */
  primaryAgentsCrossCompanyEnabled?: boolean;
  logoAssetId: string | null;
  logoUrl: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface CompanyStopUnconfirmedLease {
  leaseId: string;
  provider: string | null;
  providerLeaseId: string | null;
  status: string;
  cleanupStatus: string | null;
  failureReason: string | null;
}

export interface CompanyStopStatus {
  companyId: string;
  companyStatus: CompanyStatus;
  emergencyStopped: boolean;
  pauseReason: PauseReason | null;
  stopReason: string | null;
  stoppedAt: Date | null;
  admissionBlocked: boolean;
  queuedRuns: number;
  scheduledRetryRuns: number;
  activeRuns: number;
  activeBrowserSessions: number;
  activeControllerLeases: number;
  liveProviderSandboxes: number;
  terminationReceipts: number;
  /** Unanswered requests past the grace period with no unfinished run. These do not block verification. */
  olderPendingCreationCount?: number;
  unconfirmedLeaseCount?: number;
  unconfirmedLeases: CompanyStopUnconfirmedLease[];
  verifiedStopped: boolean;
  checkedAt: Date;
}

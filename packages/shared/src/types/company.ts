import type {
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
  requireBoardApprovalForNewAgents: boolean;
  /**
   * When true, an agent's secret binding proposal is accepted at once if the
   * proposing agent holds the direct agents:configure grant on the target
   * agent; without the grant it waits for the board as before. Off by default.
   * Proposals for a new secret value are never accepted this way.
   */
  autoAcceptAgentSecretBindings: boolean;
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
  logoAssetId: string | null;
  logoUrl: string | null;
  createdAt: Date;
  updatedAt: Date;
}

import type { ApprovalStatus, ApprovalType } from "../constants.js";

export interface Approval {
  id: string;
  companyId: string;
  type: ApprovalType;
  requestedByAgentId: string | null;
  requestedByUserId: string | null;
  status: ApprovalStatus;
  payload: Record<string, unknown>;
  decisionNote: string | null;
  decidedByUserId: string | null;
  /** A person's main agent that decided it for them (decidedForUserId), with its run. decidedByUserId stays empty then. */
  decidedByAgentId?: string | null;
  decidedByRunId?: string | null;
  decidedForUserId?: string | null;
  /** Only the person's own click decides it. */
  ownClickRequired?: boolean;
  /** What approving this touches, by the requester. Null: no mark, so it is reserved for the person's own words. */
  touches?: string[] | null;
  decidedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface ApprovalComment {
  id: string;
  companyId: string;
  approvalId: string;
  authorAgentId: string | null;
  authorUserId: string | null;
  body: string;
  createdAt: Date;
  updatedAt: Date;
}

import { HttpError } from "../errors.js";

export const PROJECT_ACCESS_DENIED = "project_access_denied";
export const REFUSED_ASSIGNMENT_POLICY = "refused_assignment_maker";
export const ASSIGNMENT_REFUSALS = ["low_trust_boundary_mismatch", PROJECT_ACCESS_DENIED] as const;
export type AssignmentRefusal = (typeof ASSIGNMENT_REFUSALS)[number];

/** The workspace project check can refuse the same assignment before containment runs. */
export function isAssignmentRefusal(code: unknown): code is AssignmentRefusal {
  return code === PROJECT_ACCESS_DENIED || code === "low_trust_boundary_mismatch";
}

export type ProjectAccessDeniedReason = "low_trust_boundary" | "private_project";

/** Carries a safe, typed setup failure without changing the authorization decision. */
export class ProjectAccessDeniedError extends HttpError {
  constructor(
    readonly projectId: string,
    message = "Project is outside this low-trust boundary.",
    readonly reason: ProjectAccessDeniedReason = "low_trust_boundary",
  ) {
    super(403, message);
  }
}

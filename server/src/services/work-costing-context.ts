/** Fork: what a run's claim and its preparation save in its context for work costing (work-costing.ts). Only the stored row
 * says it: a context that was read earlier can lack it, and one that comes from another run can carry that run's. */
export const WORK_COSTING_CONTEXT_KEYS = ["workCostingTurn", "workCostingMarked"] as const;

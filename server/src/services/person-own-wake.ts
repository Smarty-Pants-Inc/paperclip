// continuous-unanswered: is the failed run's unanswered-input handback (native-continuous-unanswered.ts).
const rewrittenReceiptPrefixes = ["interaction-retained:", "person-stop-postpress:", "continuous-unanswered:"] as const;
export function isPersonOwnWake(wake: Wake): boolean {

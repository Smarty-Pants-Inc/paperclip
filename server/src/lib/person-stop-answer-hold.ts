/** The hold on a person's answer that Pi handed back unread at a Stop: it waits for that person's next Send or
 * Continue on the task (services/person-stop-before-turn.ts sets it; the wake queue keeps and lifts it). */
export const PERSON_STOP_ANSWER_HOLD = "person_stop_answer";

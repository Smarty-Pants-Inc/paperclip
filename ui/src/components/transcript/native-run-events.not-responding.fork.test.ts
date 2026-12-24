// Fork: a start waits up to ten minutes for the computer that holds the only copy of the last answer. The person reads that, from the
// run's startup stage while the files are prepared and from its own events later, and not only "Waking up".
import { expect, it } from "vitest";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { runStartupStageLabel } from "../task-chat/run-startup-stage";
import { nativeRunActivityLabel } from "./native-run-events";

const event = (seq: number, eventType: string, payload: Record<string, unknown>) =>
  ({ id: seq, seq, runId: "run-1", eventType, payload, createdAt: new Date(0) }) as unknown as HeartbeatRunEvent;
const SILENT = "The agent’s computer isn’t responding. Waiting up to 10 minutes for it to come back, then your agent continues on a new one.";

it("says that the computer doesn't respond, that it is back, and nothing of it once the conversation is open", () => {
  const silent = event(1, "native.runner_connection", { state: "not_responding", waitMinutes: 10, thenElsewhere: true });
  const back = event(2, "native.runner_connection", { state: "back" });
  const open = event(3, "session.resumed", { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId: "run-1", eventType: "session.resumed", sourceEventId: "s", payload: {} } });
  expect(nativeRunActivityLabel([silent])).toBe(SILENT);
  expect(nativeRunActivityLabel([silent, back])).toBe("The agent’s computer is back. Your agent is continuing where it left off.");
  expect(nativeRunActivityLabel([silent, back, open])).toBe("Conversation ready");
});

it("uses the same words while the files are still prepared", () => {
  expect(runStartupStageLabel("computer_not_responding" as never)).toBe(SILENT);
});

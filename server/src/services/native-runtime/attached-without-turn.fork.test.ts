// Fork: which journal shows that a Runner opened the saved session and then got no order but to end.
import { describe, expect, it } from "vitest";
import { runnerdStateAttachedWithoutTurn } from "./native-bootstrap-proof.js";

const attach = { type: "run.attach", status: "completed", result: { result: { status: "resumed", activeProviderTurnId: null } } };
const events = (...types: string[]) => types.map((eventType, index) => ({ sourceSeq: index + 1, eventType, envelope: { payload: { eventType, payload: {} } } }));
const state = (commands: object[], said: string[] = [], more: object = {}) => ({ schema: "paperclip.runner.durable.control-plane-state.v2",
  connectionCount: 1, ackedSourceSeq: said.length, commands, committedEvents: events(...said), ...more });

describe("a journal of an attach without a turn", () => {
  it.each([
    ["only the attach, and no event arrived", state([attach])],
    ["the orders to end, which nobody answered", state([attach, { type: "runner.drain", status: "pending" }, { type: "runner.suspend", status: "pending" }])],
    ["what a Runner says when it opens a session", state([attach], ["harness.diagnostic", "session.resumed", "session.capabilities.updated", "session.goal.snapshot", "run.attached"])],
  ])("proves it: %s", (_what, journal) => { expect(runnerdStateAttachedWithoutTurn(journal)).toBe(true); });

  it.each([
    ["no order at all", state([])],
    ["an attach without an answer", state([{ ...attach, status: "pending", result: null }])],
    ["an attach that failed", state([{ ...attach, status: "failed" }])],
    ["a turn that was under way at the attach", state([{ ...attach, result: { result: { status: "resumed", activeProviderTurnId: "turn" } } }])],
    ["an answer that says nothing of a turn", state([{ ...attach, result: { result: { status: "resumed" } } }])],
    ["an order for a turn, not yet answered", state([attach, { type: "turn.start", status: "pending" }])],
    ["another order that is work", state([attach, { type: "session.compact", status: "pending" }])],
    ["a word of a turn", state([attach], ["session.resumed", "turn.started"])],
    ["a finished item", state([attach], ["item.completed"])],
    ["an event that is missing", state([attach], [], { ackedSourceSeq: 2 })],
    ["orders that were cut away", state([attach], [], { compactedThroughControllerSeq: 3 })],
    ["a session taken over from a living Runner", state([attach], [], { stagedRunAttachment: {} })],
  ])("proves nothing: %s", (_what, journal) => { expect(runnerdStateAttachedWithoutTurn(journal)).toBe(false); });
});

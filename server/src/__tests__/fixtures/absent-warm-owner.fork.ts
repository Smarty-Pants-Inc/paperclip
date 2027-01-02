// Fork: a server of its own process that holds no warm session, with its own boot id and a clock that is behind. It answers for a run
// whenever the test passes it the question that a waiting server asks.
const now = Date.now, late = () => now() - Number(process.env.CLOCK_BEHIND_MS);
globalThis.Date = new Proxy(Date, { construct: (date, input, as) => Reflect.construct(date, input.length ? input : [late()], as),
  get: (date, key) => key === "now" ? late : Reflect.get(date, key) });
const { createDb } = await import("@paperclipai/db");
const { currentControllerBootId } = await import("../../services/controller-process-identity.js");
const { answerAbsentWarmOwner } = await import("../../services/unsaved-session-box.fork.js");

const db = createDb(process.env.DATABASE_URL!, { maxConnections: 1 });
process.on("message", (owner: { companyId: string; runId: string }) => {
  void answerAbsentWarmOwner(db, owner, () => true).then(() => process.send!({ answered: true }));
});
process.on("disconnect", () => process.exit(0));
process.send!({ bootId: currentControllerBootId() });

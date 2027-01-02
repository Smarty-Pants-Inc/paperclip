import { randomUUID } from "node:crypto";

/**
 * Stands in for the program on a person's own computer. It only connects out,
 * holds the one key it got, and finishes every piece of work it is offered.
 * No model runs: a test reads from `offered` which runs reached the computer.
 */
export class OwnComputerWorker {
  readonly offered = new Set<string>();
  /** What the server says about each offer beside the text: which task, who started the turn, and whether messages are missing. */
  readonly facts: Array<{ taskId: unknown; startedByUserId: unknown; messagesLeftOut: unknown }> = [];
  /** Whether the person allowed paid extra usage, as each offer said it. */
  readonly paidUsage: unknown[] = [];
  readonly errors: string[] = [];
  /** What it does in the middle of a piece of work, after it took it and before it finishes it. */
  during: ((assignmentId: string, offer: any) => Promise<void>) | undefined;
  #cursor = 0;
  #stopped = false;
  #loop: Promise<void> | undefined;

  constructor(readonly base: string, readonly headers: Record<string, string>, readonly key: string, readonly bindingId: string) {}

  async #call(path: string, init: { method?: string; body?: unknown; auth?: boolean } = {}) {
    const response = await fetch(`${this.base}/api/muse/v1/${path}`, {
      method: init.method ?? "GET",
      headers: { ...this.headers, "x-paperclip-muse-binding": this.bindingId,
        ...(init.body === undefined ? {} : { "content-type": "application/json" }),
        ...(init.auth === false ? {} : { authorization: `Bearer ${this.key}` }) },
      body: init.body === undefined ? undefined : JSON.stringify(init.body),
    });
    const text = await response.text();
    if (!response.ok) throw Object.assign(new Error(`${path} ${response.status} ${/"(?:code|error)":"([^"]{0,200})/.exec(text)?.[1] ?? ""}`), { status: response.status });
    return JSON.parse(text);
  }

  /** A command as it is, without waiting for what becomes of it. */
  command(body: Record<string, unknown>) { return this.#call("commands", { method: "POST", body: { version: 1, requestId: randomUUID(), ...body } }); }

  query(body: Record<string, unknown>) { return this.#call("queries", { method: "POST", body: { version: 1, ...body } }); }

  /** A command and its durable receipt. The same request id is asked for until the server has decided. */
  async settle(assignmentId: string, body: Record<string, unknown>) {
    const requestId = randomUUID();
    let result = await this.#call("commands", { method: "POST", body: { version: 1, requestId, assignmentId, ...body } });
    while (!this.#stopped && ["pending", "reserved", "dispatched", "admitted"].includes(result?.status)) {
      await new Promise(resolve => setTimeout(resolve, 100));
      result = await this.query({ query: "operation.receipt", assignmentId, requestId });
    }
    return result;
  }

  async #work(assignmentId: string) {
    const offer = await this.query({ query: "assignment.read", assignmentId });
    this.offered.add(offer.binding.runId);
    this.facts.push({ taskId: offer.taskId, startedByUserId: offer.startedByUserId, messagesLeftOut: offer.messagesLeftOut });
    this.paidUsage.push(offer.paidUsageAllowed);
    if ((await this.settle(assignmentId, { command: "accept" }))?.status !== "accepted") return;
    await this.during?.(assignmentId, offer);
    const contract = offer.completionContract ?? {};
    const criteria: string[] = contract.criterionIds ?? ["objective"];
    const finish = await this.settle(assignmentId, { command: "tool", name: "paperclip_finish", arguments: {
      reportedWorkDisposition: "completed", summary: "Done on the owner's computer.",
      completionClaim: { contractRevision: String(contract.revision ?? "1"), objectiveSatisfied: true, remainingWork: [],
        criteria: criteria.map(criterionId => ({ criterionId, status: "passed", evidenceRefs: [] })) },
      evidence: [], verification: [{ commandOrCheck: "worker", status: "pass" }],
    } });
    await this.settle(assignmentId, { command: "finish", result: finish.result.completionReport });
  }

  start() {
    this.#loop = (async () => {
      while (!this.#stopped) {
        try {
          const { signal } = await this.#call("signal", { auth: false });
          if (signal) {
            const mail = await this.query({ query: "mailbox", after: this.#cursor });
            for (const item of mail.items ?? []) {
              if (item.kind === "readiness_challenge") {
                await this.#call("commands", { method: "POST", body: { version: 1, requestId: randomUUID(), command: "challenge.confirm", nonce: item.references.nonce } });
              } else if (item.kind === "assignment") {
                await this.#work(item.references.assignmentId);
              }
            }
            this.#cursor = mail.nextCursor;
            if (mail.items?.length) await this.query({ query: "mailbox", after: this.#cursor });
          }
        } catch (error) {
          this.errors.push(String(error));
        }
        // The protocol is a poll: the worker asks, the server never calls it.
        await new Promise(resolve => setTimeout(resolve, 500));
      }
    })();
    return this;
  }

  async stop() { this.#stopped = true; await this.#loop; }
}

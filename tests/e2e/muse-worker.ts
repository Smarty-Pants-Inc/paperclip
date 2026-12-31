import { createHash, randomBytes, randomUUID } from "node:crypto";

type Json = Record<string, any>;
const REDIRECT = "http://127.0.0.1:45999/callback";

/**
 * Stands in for a Muse worker. It pairs over OAuth, only connects out, and
 * hands every piece of work it is offered to the test. No model runs.
 */
export class MuseWorker {
  readonly errors: string[] = [];
  #token = "";
  #cursor = 0;
  #stopped = false;
  #loop: Promise<void> | undefined;

  constructor(readonly base: string, readonly headers: Record<string, string>, readonly bindingId: string,
    readonly onWork: (work: { offer: Json; receipt: (requestId: string) => Promise<Json>; tool: (name: string, args: Json, afterSubmit?: (requestId: string) => Promise<void>) => Promise<Json> }) => Promise<void>) {}

  async #fetch(path: string, init: { method?: string; json?: unknown; form?: Record<string, string>; token?: boolean } = {}) {
    const response = await fetch(`${this.base}/api/muse/v1/${path}`, {
      method: init.method ?? "GET", redirect: "manual",
      headers: { ...this.headers, "x-paperclip-muse-binding": this.bindingId,
        ...(init.json === undefined ? {} : { "content-type": "application/json" }),
        ...(init.token ? { authorization: `Bearer ${this.#token}` } : {}) },
      body: init.form ? new URLSearchParams(init.form) : init.json === undefined ? undefined : JSON.stringify(init.json),
    });
    const text = await response.text();
    if (response.status >= 400) throw new Error(`${path} ${response.status} ${text.slice(0, 300)}`);
    return { response, json: (text.startsWith("{") ? JSON.parse(text) : {}) as Json };
  }

  /** The pairing ticket comes from the person's page; the code goes straight back to this worker. */
  async pair(ticket: string) {
    const client = (await this.#fetch("oauth/register", { method: "POST", json: { client_name: "worker", redirect_uris: [REDIRECT],
      token_endpoint_auth_method: "none", grant_types: ["authorization_code", "refresh_token"] } })).json.client_id as string;
    const verifier = randomBytes(32).toString("base64url");
    const { response } = await this.#fetch(`oauth/authorize?${new URLSearchParams({ client_id: client, redirect_uri: REDIRECT, response_type: "code",
      scope: "paperclip:agent offline_access", state: randomUUID(), code_challenge: createHash("sha256").update(verifier).digest("base64url"),
      code_challenge_method: "S256", pairing_ticket: ticket })}`);
    const code = new URL(response.headers.get("location")!).searchParams.get("code")!;
    this.#token = (await this.#fetch("oauth/token", { method: "POST", form: { grant_type: "authorization_code", client_id: client,
      redirect_uri: REDIRECT, code, code_verifier: verifier } })).json.access_token;
    return this;
  }

  async #query(body: Json) { return (await this.#fetch("queries", { method: "POST", token: true, json: { version: 1, ...body } })).json; }

  /** A command and its durable receipt. The same request id is asked for until the server has decided. */
  async #settle(assignmentId: string, body: Json, afterSubmit?: (requestId: string) => Promise<void>) {
    const requestId = randomUUID();
    let result = (await this.#fetch("commands", { method: "POST", token: true, json: { version: 1, requestId, assignmentId, ...body } })).json;
    await afterSubmit?.(requestId);
    while (!this.#stopped && ["pending", "reserved", "dispatched", "admitted"].includes(result.status)) {
      await new Promise(resolve => setTimeout(resolve, 100));
      result = await this.#query({ query: "operation.receipt", assignmentId, requestId });
    }
    return result;
  }

  async #work(assignmentId: string) {
    const offer = await this.#query({ query: "assignment.read", assignmentId });
    if ((await this.#settle(assignmentId, { command: "accept" })).status !== "accepted") return;
    const tool = (name: string, args: Json, afterSubmit?: (requestId: string) => Promise<void>) =>
      this.#settle(assignmentId, { command: "tool", name, arguments: args }, afterSubmit);
    const receipt = (requestId: string) => this.#query({ query: "operation.receipt", assignmentId, requestId });
    await this.onWork({ offer, tool, receipt });
    if (this.#stopped) return;
    const contract = offer.completionContract ?? {}, criteria: string[] = contract.criterionIds ?? ["objective"];
    const finish = await tool("paperclip_finish", { reportedWorkDisposition: "completed", summary: "Done by the worker.",
      completionClaim: { contractRevision: String(contract.revision ?? "1"), objectiveSatisfied: true, remainingWork: [],
        criteria: criteria.map(criterionId => ({ criterionId, status: "passed", evidenceRefs: [] })) },
      evidence: [], verification: [{ commandOrCheck: "worker", status: "pass" }] });
    await this.#settle(assignmentId, { command: "finish", result: finish.result.completionReport });
  }

  start() {
    this.#loop = (async () => {
      while (!this.#stopped) {
        try {
          const { signal } = (await this.#fetch("signal")).json;
          if (signal) {
            const mail = await this.#query({ query: "mailbox", after: this.#cursor });
            this.#cursor = mail.nextCursor;
            for (const item of mail.items ?? []) {
              if (item.kind === "readiness_challenge") {
                await this.#fetch("commands", { method: "POST", token: true, json: { version: 1, requestId: randomUUID(), command: "challenge.confirm", nonce: item.references.nonce } });
              } else if (item.kind === "assignment") {
                await this.#work(item.references.assignmentId);
              }
            }
            if (mail.items?.length) await this.#query({ query: "mailbox", after: this.#cursor });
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

// Who may do what with a document. Paperclip decides, on a route of its own
// (GET /api/smarts/:id/may), asked with the person's own sign-in; this service
// keeps no rule of its own and remembers no answer longer than access.ts says.
import type { May } from "./words.ts";

/** Paperclip has this long to answer. */
const PATIENCE_MS = 10_000;

/** What the browser sent that says who somebody is. It is passed on as it came, and never written down. */
export type SignIn = Record<string, string>;

export type Answer =
  /** `until`: when the sign-in runs out, if it isn't used before. */
  | { is: "yes"; may: May; until: number; you: { id: string; name: string } }
  /** Paperclip said no: not signed in, or no access. "deleted" is told apart from that by the service itself (main.ts). */
  | { is: "no"; why: "signed-out" | "no-access" | "deleted" | "off" }
  /** It didn't answer, or not in a way that can be understood. That is never a yes, and never a no. */
  | { is: "unknown" };

export class Door {
  private readonly paperclipUrl: string;

  constructor(paperclipUrl: string) {
    this.paperclipUrl = paperclipUrl;
  }

  /** Never throws. */
  async ask(documentId: string, signIn: SignIn): Promise<Answer> {
    try {
      const res = await fetch(new URL(`/api/smarts/${encodeURIComponent(documentId)}/may`, this.paperclipUrl), {
        headers: { ...signIn, accept: "application/json" },
        redirect: "error",
        signal: AbortSignal.timeout(PATIENCE_MS),
      });
      const body = (await res.json().catch(() => null)) as { read?: unknown; write?: unknown; why?: { code?: unknown; say?: unknown }; until?: unknown; you?: { id?: unknown; name?: unknown }; code?: unknown } | null;
      const until = Date.parse(String(body?.until));
      if (res.status === 200 && body?.read === true && typeof body.write === "boolean" && typeof body.you?.id === "string" && body.you.id && !Number.isNaN(until)) {
        const you = { id: body.you.id, name: String(body.you.name ?? "") || "Someone" };
        if (body.write) return { is: "yes", you, until, may: { read: true, write: true } };
        const { code, say } = body.why ?? {};
        return { is: "yes", you, until, may: { read: true, write: false, ...(typeof code === "string" && typeof say === "string" ? { why: { code, say } } : {}) } };
      }
      if (res.status === 401) return { is: "no", why: "signed-out" };
      if (res.status === 409 && body?.code === "smarts-off") return { is: "no", why: "off" };
      if (res.status === 403 || res.status === 404) return { is: "no", why: "no-access" };
      return { is: "unknown" };
    } catch {
      return { is: "unknown" };
    }
  }
}

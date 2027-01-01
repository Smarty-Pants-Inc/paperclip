// What Paperclip's server and the documents' process say to each other over
// their own channel (IPC), and the name of the header that proves that a request
// came from this server. No other program has the secret.
export const SECRET_HEADER = "x-smarts-secret";

/** All the process is told. Of the server's own settings it gets nothing else. */
export type ToService =
  /** `listenUrl`: the database without a pooler in between, for the one connection that hears its messages. */
  | { t: "start"; databaseUrl: string; listenUrl: string; paperclipUrl: string; secret: string }
  /** Make a finished version of this document now, and say when that is done. */
  | { t: "finish"; id: number; documentId: string }
  /** From "finish" on, nothing more of that document was saved. Now it may be. */
  | { t: "go-on"; id: number }
  | { t: "switched-off" }
  | { t: "stop" };

export type FromService =
  /** It answers on this port of 127.0.0.1. */
  | { t: "listening"; port: number }
  /** It has held the right to write, and opened a saved document if there is one. */
  | { t: "ready" }
  /** There is a finished version to save (smart_versions). */
  | { t: "version" }
  /** There is one that an agent has made. The server which that agent runs in saves it, and this one only if that has died. */
  | { t: "agent-version" }
  /** The answer to "finish". `never`: this page can't be made into a text, however often it is tried. */
  | { t: "finished"; id: number; never: boolean }
  | { t: "failed"; why: string };

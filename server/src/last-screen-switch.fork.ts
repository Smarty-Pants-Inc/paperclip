/**
 * Ours. Browsers save a chat's last screen as text (`routes/chat-facts.fork.ts`) only once an operator has turned that on for
 * this server. Until then no browser gets a yes, and every page says so: with either a browser deletes all that it holds.
 */
const word = (env: NodeJS.ProcessEnv) => env.PAPERCLIP_CHAT_LAST_SCREEN?.trim().toLowerCase() ?? "";
export const isLastScreenOff = (env: NodeJS.ProcessEnv = process.env) => word(env) !== "on";

/** Whoever set a word meant something by it, and only one word turns the last screen on. */
export function warnIfLastScreenWordUnknown(warn: (message: string) => void, env: NodeJS.ProcessEnv = process.env) {
  if (!["", "on", "off", "false", "no", "0"].includes(word(env))) {
    warn("PAPERCLIP_CHAT_LAST_SCREEN has a value this server does not know, so chats' last screens stay off and browsers save none. Set it to on to turn them on.");
  }
}

export const renderLastScreenMeta = (env: NodeJS.ProcessEnv) => isLastScreenOff(env) ? '<meta name="paperclip-last-screen" content="off" />' : "";

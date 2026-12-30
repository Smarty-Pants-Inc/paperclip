/**
 * Ours. Browsers may save a chat's last screen as text (`routes/chat-facts.fork.ts`), unless an operator turns that off for
 * this server. Then no browser gets a yes, and every page says so: with either a browser deletes all that it holds.
 */
const word = (env: NodeJS.ProcessEnv) => env.PAPERCLIP_CHAT_LAST_SCREEN?.trim().toLowerCase() ?? "";
export const isLastScreenOff = (env: NodeJS.ProcessEnv = process.env) => ["off", "false", "no", "0"].includes(word(env));

/** Whoever set a word meant something by it, and only the words above turn the last screen off. */
export function warnIfLastScreenWordUnknown(warn: (message: string) => void, env: NodeJS.ProcessEnv = process.env) {
  if (!isLastScreenOff(env) && !["", "on", "true", "yes", "1"].includes(word(env))) {
    warn("PAPERCLIP_CHAT_LAST_SCREEN has a value this server does not know, so chats' last screens are still saved in browsers. Set it to off to turn that off.");
  }
}

export const renderLastScreenMeta = (env: NodeJS.ProcessEnv) => isLastScreenOff(env) ? '<meta name="paperclip-last-screen" content="off" />' : "";

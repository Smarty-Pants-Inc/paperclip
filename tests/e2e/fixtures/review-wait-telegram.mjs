// Upstream Telegram simulation only, for a throwaway test server. Paperclip's connection setup, long polling,
// identity linking, wake-ups and publication all remain real. The test drops made-up updates into
// $PAPERCLIP_FAKE_TELEGRAM_DIR as `<update_id>.json`; what the bot sends is appended to `sent.jsonl` there.
import { appendFileSync, existsSync, mkdirSync, readdirSync, readFileSync, watch } from "node:fs";
import { join } from "node:path";

const dir = process.env.PAPERCLIP_FAKE_TELEGRAM_DIR;
if (process.env.NODE_ENV === "test" && dir) {
  mkdirSync(dir, { recursive: true });
  const realFetch = globalThis.fetch;
  const ok = (result) => Response.json({ ok: true, result });
  let sent = 1_000;
  const updates = (offset) => readdirSync(dir).filter((name) => /^\d+\.json$/.test(name))
    .map((name) => Number.parseInt(name, 10)).filter((id) => id >= offset).sort((a, b) => a - b)
    .map((id) => JSON.parse(readFileSync(join(dir, `${id}.json`), "utf8")));
  // Like Telegram's long poll: answer when there is an update, or empty after a short while.
  const poll = (offset, signal) => new Promise((resolve, reject) => {
    const found = updates(offset);
    if (found.length) return resolve(ok(found));
    const done = (value) => { watcher.close(); clearTimeout(timer); signal?.removeEventListener("abort", abort); value(); };
    const abort = () => done(() => reject(signal.reason));
    const watcher = watch(dir, () => { const now = updates(offset); if (now.length) done(() => resolve(ok(now))); });
    const timer = setTimeout(() => done(() => resolve(ok([]))), 2_000);
    signal?.addEventListener("abort", abort, { once: true });
  });
  globalThis.fetch = async (input, init) => {
    const url = new URL(typeof input === "string" || input instanceof URL ? input : input.url);
    if (url.hostname !== "api.telegram.org") return realFetch(input, init);
    const method = url.pathname.split("/").at(-1);
    const body = typeof init?.body === "string" ? JSON.parse(init.body)
      : init?.body instanceof FormData ? Object.fromEntries(init.body) : Object.fromEntries(url.searchParams);
    if (method === "getMe") return ok({ id: 4242, is_bot: true, first_name: "Ledger bot", username: "ledger_test_bot",
      can_join_groups: false, can_read_all_group_messages: false });
    if (method === "getWebhookInfo") return ok({ url: "" });
    if (method === "getUpdates") return poll(Number(body.offset ?? 0), init?.signal);
    if (method === "getChat") return ok({ id: Number(body.chat_id), type: "private", first_name: "Uma" });
    appendFileSync(join(dir, "sent.jsonl"), `${JSON.stringify({ method, body })}\n`);
    if (method.startsWith("send") && method !== "sendChatAction") {
      sent += 1;
      return ok({ message_id: sent, date: Math.floor(Date.now() / 1000), text: body.text ?? "",
        chat: { id: Number(body.chat_id), type: "private", first_name: "Uma" },
        from: { id: 4242, is_bot: true, first_name: "Ledger bot", username: "ledger_test_bot" } });
    }
    return ok(true);
  };
  if (!existsSync(join(dir, "sent.jsonl"))) appendFileSync(join(dir, "sent.jsonl"), "");
}

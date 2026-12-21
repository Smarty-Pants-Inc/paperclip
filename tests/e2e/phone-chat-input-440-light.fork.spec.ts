import { test } from "@playwright/test";
import { phoneChatInputCases } from "./phone-chat-input.cases";

// Split from phone-chat-input.spec.ts: one viewport/theme slice, same cases and
// assertions. Opt in where Playwright's ffmpeg is provisioned; screenshots are unconditional.
test.use({ video: process.env.PAPERCLIP_PHONE_CHAT_INPUT_VIDEO === "1" ? "on" : "off", actionTimeout: 10_000 });
phoneChatInputCases({ width: 440, height: 956 }, "light");

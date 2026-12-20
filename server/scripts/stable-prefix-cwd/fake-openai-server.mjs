#!/usr/bin/env node
// Fake OpenAI-compatible (chat completions) server that records every request
// body verbatim. For each run it first asks Pi's `read` tool to read a relative
// sentinel path (proving file tools resolve inside the task workspace), then
// returns a scripted `paperclip_finish` tool call, then a short text completion.
import { createServer } from "node:http";
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

function arg(name, fallback) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] !== undefined ? process.argv[i + 1] : fallback;
}

const host = arg("host", "127.0.0.1");
const port = Number(arg("port", "0"));
const recordingsDir = arg("recordings", join(process.cwd(), "recordings"));
const readyFile = arg("ready-file", join(recordingsDir, "server-ready.json"));
const controlFile = arg("control-file", join(recordingsDir, "control.json"));
mkdirSync(recordingsDir, { recursive: true });

let sequence = 0;
const runs = new Map();
let activeTag = null;

function readControl() {
  try {
    if (!existsSync(controlFile)) return null;
    return JSON.parse(readFileSync(controlFile, "utf8"));
  } catch {
    return null;
  }
}

function selectRun(control) {
  if (!control || typeof control.tag !== "string") return { tag: activeTag, state: runs.get(activeTag) ?? null };
  if (control.tag !== activeTag || !runs.has(control.tag)) {
    activeTag = control.tag;
    runs.set(activeTag, {
      tag: activeTag,
      finishArguments: control.finishArguments ?? null,
      readPath: control.readPath ?? "TASK_SENTINEL.txt",
      requests: 0,
      firstSeq: null,
      sentFinish: false,
    });
  }
  const state = runs.get(activeTag);
  if (control.finishArguments !== undefined) state.finishArguments = control.finishArguments;
  if (control.readPath !== undefined) state.readPath = control.readPath;
  return { tag: activeTag, state };
}

function writeReady(address) {
  const ready = {
    host,
    port: address.port,
    baseUrl: `http://${host}:${address.port}/v1`,
    pid: process.pid,
    recordingsDir,
    controlFile,
  };
  writeFileSync(readyFile, JSON.stringify(ready, null, 2));
  writeFileSync(join(recordingsDir, "server-ready.json"), JSON.stringify(ready, null, 2));
  console.log(JSON.stringify(ready));
}

function sse(res, chunks) {
  res.writeHead(200, {
    "content-type": "text/event-stream; charset=utf-8",
    "cache-control": "no-cache",
    connection: "keep-alive",
  });
  for (const chunk of chunks) res.write(`data: ${JSON.stringify(chunk)}\n\n`);
  res.write("data: [DONE]\n\n");
  res.end();
}

function toolCallChunks(id, created, model, toolName, toolArguments, toolCallId) {
  return [
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [
        {
          index: 0,
          delta: {
            role: "assistant",
            content: null,
            reasoning_content: "",
            tool_calls: [
              {
                index: 0,
                id: toolCallId,
                type: "function",
                function: {
                  name: toolName,
                  arguments: JSON.stringify(toolArguments),
                },
              },
            ],
          },
          logprobs: null,
          finish_reason: null,
        },
      ],
    },
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [{ index: 0, delta: {}, logprobs: null, finish_reason: "tool_calls" }],
    },
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [],
      usage: {
        prompt_tokens: 100,
        completion_tokens: 10,
        total_tokens: 110,
        prompt_tokens_details: { cached_tokens: 0 },
      },
    },
  ];
}

function textChunks(id, created, model, requestIndex) {
  return [
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [
        {
          index: 0,
          delta: { role: "assistant", content: `Completed request ${requestIndex}.` },
          logprobs: null,
          finish_reason: null,
        },
      ],
    },
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [{ index: 0, delta: {}, logprobs: null, finish_reason: "stop" }],
    },
    {
      id,
      object: "chat.completion.chunk",
      created,
      model,
      choices: [],
      usage: {
        prompt_tokens: 100,
        completion_tokens: 5,
        total_tokens: 105,
        prompt_tokens_details: { cached_tokens: 0 },
      },
    },
  ];
}

const server = createServer((req, res) => {
  const url = new URL(req.url ?? "/", `http://${req.headers.host ?? `${host}:${port}`}`);
  if (req.method === "GET" && (url.pathname === "/health" || url.pathname === "/__state")) {
    const summary = [...runs.values()].map(({ finishArguments, ...rest }) => rest);
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, activeTag, runs: summary, sequence }));
    return;
  }
  if (req.method === "GET" && url.pathname.endsWith("/models")) {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        object: "list",
        data: [{ id: "deepseek-v4.1-flash-1214", object: "model", created: 0, owned_by: "fixture" }],
      }),
    );
    return;
  }
  if (req.method !== "POST" || !url.pathname.endsWith("/chat/completions")) {
    req.resume();
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: { message: `not found: ${req.method} ${url.pathname}` } }));
    return;
  }

  const rawChunks = [];
  req.on("data", (chunk) => rawChunks.push(chunk));
  req.on("end", () => {
    const rawBody = Buffer.concat(rawChunks).toString("utf8");
    let body = null;
    try {
      body = JSON.parse(rawBody);
    } catch {
      body = null;
    }
    const control = readControl();
    const { tag, state } = selectRun(control);
    sequence += 1;
    const seq = sequence;
    const isFirst = state ? state.requests === 0 : false;
    const requestIndex = state ? state.requests : 0;
    if (state) {
      state.requests += 1;
      if (isFirst) state.firstSeq = seq;
    }
    const record = {
      seq,
      tag,
      requestIndex,
      first: isFirst,
      method: req.method,
      url: req.url,
      path: url.pathname,
      receivedAt: new Date().toISOString(),
      headers: req.headers,
      body,
      rawBody,
    };
    const safeTag = String(tag ?? "untagged").replace(/[^A-Za-z0-9_-]/g, "_");
    writeFileSync(
      join(recordingsDir, `${String(seq).padStart(3, "0")}-${safeTag}-${isFirst ? "first" : "followup"}-request.json`),
      JSON.stringify(record, null, 2),
    );
    if (isFirst) writeFileSync(join(recordingsDir, `first-${safeTag}.raw.txt`), rawBody);
    appendFileSync(join(recordingsDir, "requests.jsonl"), `${JSON.stringify(record)}\n`);

    const model = typeof body?.model === "string" ? body.model : "paperclip-chat/deepseek-v4.1-flash-1214";
    const id = `chatcmpl-fixture-${seq}`;
    const created = Math.floor(Date.now() / 1000);
    const toolCallIdBase = `call_${tag ?? "untagged"}_${requestIndex}`;

    let toolCall = null;
    if (state && requestIndex === 0 && state.readPath) {
      toolCall = { name: "read", arguments: { path: state.readPath } };
    } else if (state && state.finishArguments && !state.sentFinish && requestIndex >= 1) {
      state.sentFinish = true;
      toolCall = { name: "paperclip_finish", arguments: state.finishArguments };
    }

    const chunks = toolCall
      ? toolCallChunks(id, created, model, toolCall.name, toolCall.arguments, `${toolCallIdBase}_${toolCall.name}`)
      : textChunks(id, created, model, requestIndex);

    if (body?.stream === false) {
      const message = toolCall
        ? {
            role: "assistant",
            content: null,
            tool_calls: [
              {
                id: `${toolCallIdBase}_${toolCall.name}`,
                type: "function",
                function: { name: toolCall.name, arguments: JSON.stringify(toolCall.arguments) },
              },
            ],
          }
        : { role: "assistant", content: `Completed request ${requestIndex}.` };
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id,
          object: "chat.completion",
          created,
          model,
          choices: [{ index: 0, message, finish_reason: toolCall ? "tool_calls" : "stop" }],
          usage: { prompt_tokens: 100, completion_tokens: toolCall ? 10 : 5, total_tokens: toolCall ? 110 : 105 },
        }),
      );
      return;
    }
    sse(res, chunks);
  });
});

server.listen(port, host, () => {
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("fake server address missing");
  writeReady(address);
});

for (const signal of ["SIGTERM", "SIGINT"]) {
  process.on(signal, () => server.close(() => process.exit(0)));
}

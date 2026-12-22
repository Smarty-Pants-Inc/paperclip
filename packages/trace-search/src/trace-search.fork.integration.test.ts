import { createHash, createHmac, randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { beforeAll, describe, expect, it } from "vitest";
import { createLocalEmbedder, type Embedder } from "./embedder.js";
import { ingestPassagesAllOrNothing, type Notice, type PutRecord } from "./ingest.js";
import { lineHash, passageIdHash, type Passage } from "./passage.js";
import { buildRegisteredExport, parseRegisteredExport, registeredValueRefusal, type RegisteredExport } from "./registered-values.js";
import { credentialMatches } from "./credential-check.js";
import { MIRRORED_PRODUCT_SOURCES, PRODUCT_PATTERN_NAMES } from "./product-patterns.js";
import { searchFilter } from "./search.js";
import { SCANNER_PATTERN_NAMES } from "./scanner-patterns.js";
import { loadProductSecretToolCatalog, secretToolCatalogFrom } from "./secret-tools.js";
import { executeSearchTraces, parseSearchTracesArgs, SEARCH_TRACES_DEFINITION } from "./tool.js";

const COMPANY = "0b7e2c1a-4d3f-4a8e-9c21-5f6a7b8c9d0e";
const RUN = "6f1d2e3c-8a9b-4c5d-9e0f-1a2b3c4d5e6f";
const OTHER_RUN = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
const THIRD_RUN = "2b3c4d5e-6f7a-4b8c-9d0e-1f2a3b4c5d6e";
const AGENT = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d";
const passage = (seq: number, text: string, extra: Record<string, unknown> = {}): Passage => ({
  id: `${RUN}#${seq}`, run_id: RUN, session_id: "5d0f8a52-7c1e-4b6a-9e2d-3f4a5b6c7d8e", company_id: COMPANY,
  agent_id: "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d", agent_name: "A1", seq, entry_type: "message",
  ts: new Date(Date.UTC(2026, 11, 14, 21, 29, seq % 60)).toISOString(), role: "assistant", tool: null, text,
  link: `/TST/agents/a1/runs/${RUN}`, source: `s3://bucket/prefix/${RUN}/part.json#${seq * 100}-${seq * 100 + 99}`,
  sealed: true, secret_tool: false, ...extra,
} as Passage);
const line = (value: unknown) => JSON.stringify(value);

let embedder: Embedder;
beforeAll(async () => {
  embedder = createLocalEmbedder({ threads: 2, cacheDir: process.env.PAPERCLIP_TRACE_SEARCH_MODEL_CACHE || undefined });
  await embedder.countTokens("warm up");
}, 300_000);

describe("local bge-small embedder", () => {
  it("returns 384-dim unit vectors that place a paraphrase nearer than an unrelated text", async () => {
    const [a, b, c] = await embedder.embed([
      "The sandbox lease ran out before the warm reply could reuse it.",
      "The box's rental period had already expired when the quick answer tried to use it again.",
      "Bake the bread at 220 degrees for forty minutes.",
    ]);
    const dot = (x: Float32Array, y: Float32Array) => x.reduce((sum, value, i) => sum + value * y[i]!, 0);
    expect(a!.length).toBe(384);
    expect(Math.abs(dot(a!, a!) - 1)).toBeLessThan(1e-3);
    expect(dot(a!, b!)).toBeGreaterThan(dot(a!, c!));
  });

  it("counts tokens with the pinned tokenizer, special tokens included", async () => {
    expect(await embedder.countTokens("hello")).toBe(3); // [CLS] hello [SEP]
  });
});

describe("ingest guards", () => {
  it("stores no client line and no credential, in the text or in any stored field, and logs no value", async () => {
    // Planted values are assembled at run time, so no literal credential sits in this file.
    const alnum = (n: number) => "Ab1".repeat(Math.ceil(n / 3)).slice(0, n);
    const token = (i: number) => "gh" + "p_" + alnum(34) + String(i).padStart(2, "0");
    // Varied characters, for the scanner rules that need a secret's entropy above a threshold.
    const varied = (n: number) => "aZ3kQ9xW2mP7vL5nR8tY4bC6hJ1gF0dS".repeat(Math.ceil(n / 32)).slice(0, n);
    const inText: Array<[string, string]> = [
      // The open-source scanner's rules (scanner-patterns.ts), for shapes the product's rules do not cover.
      ["scanner_private_key", ["-----BEGIN", "EC", "PRIVATE", "KEY-----"].join(" ") + "\n" + varied(70) + "\n" + ["-----END", "EC", "PRIVATE", "KEY-----"].join(" ")],
      ["scanner_npm_access_token", "registry np" + "m_" + varied(36) + " saved"],
      ["scanner_curl_auth_user", "cu" + "rl -u admin:" + varied(12) + " https://example.test/x"],
      ["scanner_generic_api_key", "client_cr" + "eds: " + varied(20)],
      ["scanner_1password_secret_key", "A3-" + ["Q7ZP3L", "M9XC2VB8NK4", "RT6YW", "1HS5J", "D0GF2"].join("-")],
      ["scanner_1password_service_account_token", "op" + "s_eyJ" + varied(260)],
      // The product's own redaction rules.
      ["product_cli_secret_option", "run --jwt " + alnum(8)],
      ["product_env_secret_assignment", "JWT=" + alnum(8)],
      ["product_authorization_bearer", "Authori" + "zation: Bearer " + alnum(12)],
      ["product_openai_key", "s" + "k-" + alnum(14)],
      ["product_underscore_secret_key", "sk" + "_live_" + alnum(18)],
      ["product_github_token", "gh" + "p_" + alnum(18)],
      ["product_slack_token", "xo" + "xb-" + alnum(10)],
      ["product_aws_key_id", "AK" + "IA" + "ABCDEFGHIJKLMNOP"],
      ["product_google_api_key", "AI" + "za" + alnum(22)],
      ["product_gitlab_pat", "gl" + "pat-" + alnum(17)],
      ["product_private_key_header", ["-----BEGIN", "RSA", "PRIVATE", "KEY-----"].join(" ")],
      ["product_json_secret_field", '{"apiKey' + 'Production": "' + alnum(10) + '"}'],
      ["product_escaped_json_secret_field", '{\\"apiKey' + 'Production\\": \\"' + alnum(10) + '\\"}'],
      ["product_authorization_scheme", "authorization" + "Header: Basic " + alnum(12)],
      ["product_standalone_bearer", "provider said Bea" + "rer " + alnum(12)],
      ["product_jwt", Buffer.from(' {"alg":"HS256","typ":"JWT"}').toString("base64url") + "." + alnum(11) + "." + alnum(12)],
      // An argv list serialized as text: the element after a secret flag (the product redacts it in structured argv).
      ["product_invitation_link", "join at https://app.example.test/in" + "vite/" + alnum(10)],
      ["product_invitation_token", "pcp_" + "invite_" + alnum(10)],
      ["product_argv_secret_flag", '["deploy", "--api' + '-key", "' + alnum(9) + '"]'],
      ["product_argv_secret_flag", '[\\"--pass' + 'word\\", \\"' + alnum(9) + '\\"]'],
      // An escaped JSON secret field whose value holds an escaped backslash: only the product's real function takes it.
      ["product_redact_diagnostic_text", '{\\"connection' + 'String\\":\\"' + alnum(6) + '\\\\\\\\' + alnum(6) + '\\"}'],
      // redaction.ts redactCredentialShapes' rules.
      ["product_secret_assignment_anywhere", "SECRET_STORAGE=" + alnum(9)],
      ["product_authorization_other_scheme", "authorizationReason = await " + alnum(9)],
      ["product_authorization_known_scheme", "authorization: Digest " + "abcdefgh"],
      ["product_url_password", "https://user:" + alnum(10) + "@example.test/x"],
      ["product_authorization_continuation", "Authorization: ***REDACTED***\n  " + alnum(12)],
      ["product_json_argv_secret_flag", '["--pass' + 'word", "' + alnum(10) + '"]'],
      ["product_nested_secret_value", '{"apiKey": {"value": "' + alnum(10) + '"}}'],
      // The product's command-text redaction, run for real.
      ["product_redact_command_text", "tool --jwt " + alnum(9)],
    ];
    expect(new Set(inText.map(([name]) => name)))
      .toEqual(new Set([...PRODUCT_PATTERN_NAMES, ...SCANNER_PATTERN_NAMES, "product_redact_diagnostic_text", "product_redact_command_text"]));
    // One planted credential per stored field, with clean text; and in fields that are never stored.
    const inField: Array<[string, Record<string, unknown>]> = [
      ["session_id", { session_id: token(1) }], ["agent_id", { agent_id: token(2) }], ["role", { role: token(3) }],
      ["tool", { tool: token(4) }], ["entry_type", { entry_type: token(5) }], ["ts", { ts: token(6) }],
      ["ts_start", { ts_start: token(7) }], ["ts_end", { ts_end: token(8) }],
      ["source", { source: `s3://bucket/prefix/${RUN}/${token(9)}.json#1-2` }], ["source", { source: { uri: token(10) } }],
    ];
    // Lines that are not a valid passage are refusals too (a blank line is not).
    const invalidLines = [line(passage(300, "clean", { id: `${RUN}#300 ${token(11)}` })), line(passage(301, "clean", { run_id: token(12) })),
      line(passage(302, "   ")), ""];
    const unstored = [line(passage(50, "clean words", { agent_name: token(13), link: token(14), entries: [{ note: token(15) }] }))];
    const lines = [
      line(passage(1, "a clean passage")),
      line({ ...passage(2, `typing ${token(16)}`), client: { kind: "browser" } }),
      ...inText.map(([, value], i) => line(passage(100 + i, `before\n${value}\nafter`))),
      ...inField.map(([, extra], i) => line(passage(200 + i, "clean words", extra))),
      ...invalidLines, ...unstored,
    ];
    const puts: PutRecord[] = [];
    const notices: Notice[] = [];
    // A dry run builds the same PutVectors batches as a write and hands each to onPut before the
    // send it skips, so the batches below are exactly what a write would store. Every write is all or
    // nothing: this input has refusals, so nothing of it is stored.
    const report = await ingestPassagesAllOrNothing(() => lines, { embedder, bucket: "example-trace-search", dryRun: true,
      onPut: put => puts.push(put), onRefused: notice => notices.push(notice), onWarning: notice => notices.push(notice) });
    expect(puts).toEqual([]);
    expect(report).toMatchObject({ stoppedBeforeWrite: true, vectors: 0, refusedSecret: inText.length + inField.length,
      refusedMetadata: 0, refusedInvalid: 3, droppedClientLines: 1, emptyLines: 1 });
    // Its clean lines alone are stored, and a passage's unstored fields never reach a vector.
    const cleanPuts: PutRecord[] = [];
    await ingestPassagesAllOrNothing(() => [lines[0]!, ...unstored], { embedder, bucket: "example-trace-search", dryRun: true,
      onPut: put => cleanPuts.push(put) });
    const stored = cleanPuts.flatMap(put => put.vectors.map(({ key, metadata }) => ({ key, metadata })));
    expect(stored.map(vector => vector.key)).toEqual([`${RUN}#1`, `${RUN}#50`]);
    expect(report.invalid).toEqual({ id: 1, run_id: 1, text_blank: 1 });
    for (const [i, reason] of ["invalid:id", "invalid:run_id", "invalid:text_blank"].entries()) {
      expect(notices).toContainEqual({ idHash: lineHash(invalidLines[i]!), reason });
    }
    const everything = JSON.stringify({ stored, notices, report });
    for (let i = 1; i <= 16; i++) expect(everything).not.toContain(token(i));
    for (const [, value] of inText) expect(everything).not.toContain(value.split("\n").at(-1)!.slice(-12));
    // Refusals name the passage by a hash of its id and the reason by field and pattern names only.
    for (const [i, [name]] of inText.entries()) {
      expect(notices).toContainEqual({ idHash: passageIdHash({ id: `${RUN}#${100 + i}` }), reason: expect.stringContaining(`text:`) });
      expect(notices.find(notice => notice.idHash === passageIdHash({ id: `${RUN}#${100 + i}` }))!.reason).toContain(name);
    }
    for (const [i, [field]] of inField.entries()) {
      const notice = notices.find(item => item.idHash === passageIdHash({ id: `${RUN}#${200 + i}` }))!;
      expect(notice.reason).toContain(`secret_pattern:${field}:product_github_token`);
    }
    expect(JSON.stringify(notices)).not.toContain(RUN);
    // The company's registered secret values (no credential shape, so the credential check cannot see them) are refused
    // from the exporter's authenticated, fresh, complete export, COMPANY-WIDE: whole, cut at an edge from 8 characters
    // (also at a body's start after its header), lying wholly inside a value, or quoted in another listed run's trace;
    // a run the export does not list, or another company's passage, is refused (fail closed); a clean passage passes.
    const registeredValue = "quiet-" + "heron-" + "lantern-" + "maple";
    const oneTime = randomBytes(32).toString("hex");
    const productForms = [registeredValue, JSON.stringify(registeredValue).slice(1, -1)];
    const exported = buildRegisteredExport({ companyId: COMPANY, runIds: [RUN, THIRD_RUN], forms: productForms, oneTimeKeyHex: oneTime });
    const registered = parseRegisteredExport(exported, oneTime, { companyId: COMPANY });
    const inRun = (run: string, p: Passage) => ({ ...p, id: `${run}#${p.seq}`, run_id: run, link: `/TST/agents/a1/runs/${run}`,
      source: `s3://bucket/prefix/${run}/receipt.json#${p.seq * 100}-${p.seq * 100 + 99}` });
    const regNotices: Notice[] = [];
    const regReport = await ingestPassagesAllOrNothing(() => [
      line(passage(400, `$ printenv SEED_MOTTO\n${registeredValue}`)),
      line(passage(401, `the motto ends with ${registeredValue.slice(0, 12)}`)),
      line(passage(402, "a clean passage")),
      line(inRun(OTHER_RUN, passage(403, "a clean passage of a run the export does not list"))),
      line(inRun(THIRD_RUN, passage(404, `${registeredValue} quoted in another run of the company`))),
      line(passage(405, `[seq 405 · user · 2026-12-14T21:29:00.000Z]\n${registeredValue.slice(-12)} begins this piece`)),
      line(passage(406, registeredValue.slice(3, 17))),
      line({ ...passage(407, "a clean passage of another company"), company_id: "7e1d2c3b-4a5f-4e6d-8c7b-9a8f7e6d5c4b" }),
    ], { embedder, bucket: "example-trace-search", dryRun: true, registered, onRefused: notice => regNotices.push(notice) });
    expect(regReport).toMatchObject({ stoppedBeforeWrite: true, refusedRegistered: 7, refusedSecret: 0, refusedMetadata: 0,
      registeredForms: { companyId: COMPANY, runs: 2 } });
    expect(regNotices.map(notice => notice.reason).sort()).toEqual(["registered_forms_company_mismatch", "registered_forms_missing_run",
      "registered_secret_value", "registered_secret_value", "registered_secret_value_edge", "registered_secret_value_edge",
      "registered_secret_value_inside"]);
    expect(JSON.stringify({ regNotices, regReport })).not.toContain(registeredValue.slice(0, 10));
    // An export that does not verify is refused, by a fixed code: another key, another company, tampered, stale.
    const expectCode = (fn: () => unknown, code: string) => expect(fn).toThrow(new RegExp(`^trace_search_registered_${code}$`));
    expectCode(() => parseRegisteredExport(exported, randomBytes(32).toString("hex"), { companyId: COMPANY }), "forms_mac");
    expectCode(() => parseRegisteredExport(exported, oneTime, { companyId: THIRD_RUN }), "forms_company");
    const tampered = JSON.parse(exported) as { content: string };
    expectCode(() => parseRegisteredExport(JSON.stringify({ ...JSON.parse(exported), content: tampered.content.replace("[", "[ ") }), oneTime,
      { companyId: COMPANY }), "forms_content");
    expectCode(() => parseRegisteredExport(exported, oneTime, { companyId: COMPANY, now: new Date(Date.now() + 2 * 3600 * 1000) }), "forms_stale");
    expectCode(() => parseRegisteredExport(exported, "not-a-key", { companyId: COMPANY }), "key_invalid");
    // A write without the export reads and writes nothing.
    await expect(ingestPassagesAllOrNothing(() => [line(passage(408, "a clean passage"))],
      { embedder, bucket: "example-trace-search", client: { send: async () => ({}) } })).rejects.toThrow(/^trace_search_registered_forms_required$/);
  });

  it("never stores a passage about a secret-store tool of the product's catalog, and logs no value", async () => {
    // The catalog is read from the product's own sources: its 1Password tools, the app, and the reference scheme.
    const catalog = await loadProductSecretToolCatalog();
    expect(catalog.toolNames).toEqual(expect.arrayContaining(["onepassword_get_item", "onepassword_list_vaults", "onepassword_resolve_secret"]));
    expect(catalog.appTerms).toContain("1password");
    expect(catalog.referencePrefixes).toEqual(["op://"]);
    // A catalog that yields no tool names fails closed.
    expect(() => secretToolCatalogFrom([], { slug: "1password" })).toThrow(/^trace_search_secret_tool_catalog_invalid$/);
    const notices: Notice[] = [];
    const puts: PutRecord[] = [];
    const vault = "Vault" + "Item" + "Name";
    const report = await ingestPassagesAllOrNothing(() => [
      line(passage(1, "a clean passage")),
      line(passage(2, `items: ${vault}`, { role: "tool_result", tool: "mcp__paperclip__onepassword_list_vaults" })),
      line(passage(3, `items: ${vault}`, { role: "tool_result", tool: "1password_helper" })),
      line(passage(4, `await tools.onepassword_get_item({ item: "${vault}" })`, { role: "tool_call", tool: "codemode" })),
      line(passage(5, `$ cat config\nkey = op://${vault}/credential`, { role: "tool_result", tool: "bash" })),
      // Prose that only mentions the product, or a word that is not a catalog tool, is not a secret-store tool.
      line(passage(6, "Connect 1Password with a service account", { role: "assistant" })),
      line(passage(8, "the list_items helper returned three rows", { role: "assistant" })),
      // Every passage carries "secret_tool": false; missing or anything else is refused.
      line(passage(9, "clean", { secret_tool: true })),
      line({ ...passage(10, "clean"), secret_tool: undefined }),
    ], { embedder, bucket: "example-trace-search", dryRun: true, onPut: put => puts.push(put), onRefused: notice => notices.push(notice) });
    expect(puts).toEqual([]);
    expect(report).toMatchObject({ stoppedBeforeWrite: true, refusedSecret: 6, vectors: 0, rules: { secretToolCatalogSha256: catalog.sha256 } });
    expect(notices.map(notice => notice.reason)).toEqual([
      "secret_tool:secret_tool_name", "secret_tool:secret_tool_name", "secret_tool:secret_tool_in_text", "secret_tool:secret_reference_in_text",
      "secret_tool:secret_tool_field", "secret_tool:secret_tool_field"]);
    expect(JSON.stringify({ notices, report })).not.toContain(vault);
    // Prose that only mentions the product, or a word that is not a catalog tool, is stored when the input is clean.
    const written: PutRecord[] = [];
    await ingestPassagesAllOrNothing(() => [line(passage(1, "a clean passage")),
      line(passage(6, "Connect 1Password with a service account", { role: "assistant" })),
      line(passage(8, "the list_items helper returned three rows", { role: "assistant" }))],
    { embedder, bucket: "example-trace-search", dryRun: true, onPut: put => written.push(put) });
    expect(written.flatMap(put => put.vectors.map(vector => vector.key))).toEqual([`${RUN}#1`, `${RUN}#6`, `${RUN}#8`]);
  });

  it("writes nothing of an input with a field out of shape or a passage over the token or field limit", async () => {
    const puts: PutRecord[] = [];
    const long = Array.from({ length: 300 }, (_, i) => `word${i} detail`).join(" ");
    const report = await ingestPassagesAllOrNothing(() => [
      line(passage(1, "clean", { role: "narrator" })),
      line(passage(2, "clean", { source: "https://example.com/a b" })),
      line(passage(3, "clean", { tool: "bash" })),
      line(passage(4, long)),
      line(passage(5, "x".repeat(100 * 1024 + 1))),
    ], { embedder, bucket: "example-trace-search", dryRun: true, onPut: put => puts.push(put) });
    expect(puts).toEqual([]);
    expect(report).toMatchObject({ stoppedBeforeWrite: true, refusedMetadata: 2, overTokenLimit: 2, vectors: 0 });
    const clean: PutRecord[] = [];
    await ingestPassagesAllOrNothing(() => [line(passage(3, "clean", { tool: "bash" }))],
      { embedder, bucket: "example-trace-search", dryRun: true, onPut: put => clean.push(put) });
    expect(clean.flatMap(put => put.vectors.map(vector => vector.key))).toEqual([`${RUN}#3`]);
  });
});

describe("search tool", () => {
  it("binds the company server-side: agents cannot pass or name one", () => {
    expect(() => parseSearchTracesArgs({ query: "x", company_id: "other" })).toThrow(/^search_traces_argument_unknown$/);
    expect(() => parseSearchTracesArgs({ query: "x", companyId: "other" })).toThrow(/^search_traces_argument_unknown$/);
    expect(JSON.stringify(SEARCH_TRACES_DEFINITION).toLowerCase()).not.toContain("company_id");
  });

  it("sends a filter only in its stored field's shape", () => {
    expect(() => parseSearchTracesArgs({ query: "x", run_id: "not-a-run" })).toThrow(/^search_traces_run_id_invalid$/);
    expect(() => parseSearchTracesArgs({ query: "x", agent_id: "gh" + "p_" + "Ab1".repeat(12) })).toThrow(/^search_traces_agent_id_invalid$/);
    expect(() => parseSearchTracesArgs({ query: "x", role: "narrator" })).toThrow(/^search_traces_role_invalid$/);
    expect(parseSearchTracesArgs({ query: "x", run_id: RUN, role: "tool_result" })).toMatchObject({ run_id: RUN, role: "tool_result" });
    // The server calls searchTraces directly, so the filter builder checks them again.
    expect(() => searchFilter({ runId: "x" })).toThrow(/^trace_search_run_id_invalid$/);
    expect(() => searchFilter({ tool: "bad tool!" })).toThrow(/^trace_search_tool_invalid$/);
    expect(searchFilter({ runId: RUN, role: "user" })).toEqual({ $and: [{ run_id: { $eq: RUN } }, { role: { $eq: "user" } }] });
  });

  it("refuses wherever the product's real redaction would change the text (parity receipt)", async () => {
    // The product's own text redaction, imported by path for this check only (the package does not depend on the
    // server). If it cannot be imported, this test fails; it is never skipped.
    const serverRedaction = fileURLToPath(new URL("../../../server/src/redaction.ts", import.meta.url));
    const { redactSensitiveText } = await import(/* @vite-ignore */ serverRedaction) as { redactSensitiveText: (text: string) => string };
    const serverInvitations = fileURLToPath(new URL("../../../server/src/middleware/invitation-token-redaction.ts", import.meta.url));
    const { redactInvitationTokens } = await import(/* @vite-ignore */ serverInvitations) as { redactInvitationTokens: (text: string) => string };
    const { redactDiagnosticText } = await import("@paperclipai/adapter-utils/command-redaction");
    const real = (text: string) => redactInvitationTokens(redactSensitiveText(redactDiagnosticText(text)));
    // Every string literal of the product's redaction test files, enumerated by code.
    const files = ["../../../server/src/__tests__/redaction.test.ts", "../../../server/src/__tests__/remote-mcp-redaction.test.ts",
      "../../adapter-utils/src/command-redaction.test.ts", "../../../server/src/__tests__/invitation-token-redaction.test.ts"];
    // The mirror is pinned to the product's redaction sources: any change to them fails here until the mirror is
    // reviewed against it and the pin moved (the parity literals alone cannot show a new shape).
    for (const [file, sha256] of MIRRORED_PRODUCT_SOURCES) {
      expect(createHash("sha256").update(readFileSync(new URL(`../../../${file}`, import.meta.url))).digest("hex"), file).toBe(sha256);
    }
    const literals = files.flatMap(file => stringLiterals(readFileSync(new URL(file, import.meta.url), "utf8")));
    expect(literals.length).toBeGreaterThan(500);
    const changed = literals.filter(text => real(text) !== text);
    expect(changed.length).toBeGreaterThan(50);
    // The mirror (credentialMatches) decides what the ingest stores, the query refusal and what the CLI prints: it must
    // flag every literal the real function changes (it may flag more, never less).
    expect(changed.filter(text => credentialMatches(text).length === 0)).toEqual([]);
    // The SERVED path refuses every one of them: search_traces withholds a hit whose stored text the product's own
    // redaction would change (server trace-search-redaction.ts, called in trace-search-tool.ts before a hit is shown),
    // so there is no mirror to fall behind the product's rules. It agrees with the real function on every literal.
    const servedModule = fileURLToPath(new URL("../../../server/src/services/native-runtime/trace-search-redaction.ts", import.meta.url));
    const { productWouldRedact } = await import(/* @vite-ignore */ servedModule) as { productWouldRedact: (text: string) => boolean };
    expect(changed.filter(text => !productWouldRedact(text))).toEqual([]);
    expect(literals.filter(text => productWouldRedact(text) !== (real(text) !== text))).toEqual([]);
    const tool = readFileSync(new URL("../../../server/src/services/native-runtime/trace-search-tool.ts", import.meta.url), "utf8");
    expect(tool).toContain("if (productWouldRedact(hit.text) || holdsRegisteredValue(hit, registered) || !search.hitIsShowable(final)) { withheld++; return; }");
    // At least one case per mirrored rule, each changed by the real function and named by the mirror.
    const alnum = (n: number) => "Ab1".repeat(Math.ceil(n / 3)).slice(0, n);
    const perRule: Array<[string, string]> = [
      ["product_cli_secret_option", "tool --jwt " + alnum(9)], ["product_env_secret_assignment", "JWT=" + alnum(9)],
      ["product_authorization_bearer", "Authori" + "zation: Bearer " + alnum(12)], ["product_openai_key", "s" + "k-" + alnum(14)],
      ["product_underscore_secret_key", "sk" + "_live_" + alnum(18)], ["product_github_token", "gh" + "p_" + alnum(18)],
      ["product_slack_token", "xo" + "xb-" + alnum(10)], ["product_aws_key_id", "AK" + "IA" + "ABCDEFGHIJKLMNOP"],
      ["product_google_api_key", "AI" + "za" + alnum(22)], ["product_gitlab_pat", "gl" + "pat-" + alnum(17)],
      ["product_json_secret_field", '{"apiKey' + 'Production": "' + alnum(10) + '"}'],
      ["product_escaped_json_secret_field", '{\\"apiKey' + 'Production\\": \\"' + alnum(10) + '\\"}'],
      ["product_authorization_scheme", "authorization" + "Header: Basic " + alnum(12)],
      ["product_standalone_bearer", "provider said Bea" + "rer " + alnum(12)],
      ["product_jwt", Buffer.from(' {"alg":"HS256","typ":"JWT"}').toString("base64url") + "." + alnum(11) + "." + alnum(12)],
      ["product_invitation_link", "Open https://app.example.test/in" + "vite/" + alnum(10) + " now"],
      ["product_invitation_token", "token pcp_" + "invite_" + alnum(10)],
    ];
    // redactCredentialShapes' rules: one case each, changed by the real function (the pinned sources have them) and
    // named by the mirror.
    const shapes: Array<[string, string]> = [
      ["product_secret_assignment_anywhere", "SECRET_STORAGE=" + alnum(9)],
      ["product_authorization_other_scheme", "authorizationReason = await " + alnum(9)],
      ["product_authorization_known_scheme", "authorization: Digest " + "abcdefgh"],
      ["product_url_password", "https://user:" + alnum(10) + "@example.test/x"],
      ["product_authorization_continuation", "Authorization: ***REDACTED***\n  " + alnum(12)],
      ["product_json_argv_secret_flag", '["--pass' + 'word", "' + alnum(10) + '"]'],
      ["product_nested_secret_value", '{"apiKey": {"value": "' + alnum(10) + '"}}'],
    ];
    const ruleNames = new Set([...perRule, ...shapes].map(([name]) => name));
    // Not text redaction: the argv rule (structured argv) and the private-key header (the product's secret-value rule).
    expect(ruleNames).toEqual(new Set(PRODUCT_PATTERN_NAMES.filter(name => name !== "product_argv_secret_flag" && name !== "product_private_key_header")));
    for (const [name, text] of perRule) {
      expect(real(text), name).not.toBe(text);
      expect(credentialMatches(text), name).toContain(name);
    }
    for (const [name, text] of shapes) {
      expect(real(text), name).not.toBe(text);
      expect(credentialMatches(text), name).toContain(name);
    }
    // The product's public values stay unflagged by the assignment rule (a $-reference, digits only).
    expect(credentialMatches("MAX_TOKENS=4096")).not.toContain("product_secret_assignment_anywhere");
    expect(credentialMatches("TOKEN_FILE=$TOKEN_PATH")).not.toContain("product_secret_assignment_anywhere");
  });

  it("fails closed: withholds a hit whose run link does not resolve, and never sends a query carrying a credential", async () => {
    // The hits come from S3 Vectors, so this guard answers the one QueryVectors call at the SDK client.
    const sent: string[] = [];
    const client = { send: async (command: object) => {
      sent.push(command.constructor.name);
      return { vectors: [
        { key: `${RUN}#1`, distance: 0.1, metadata: { run_id: RUN, text: "shown text", ts_start: 0 } },
        { key: `${OTHER_RUN}#2`, distance: 0.2, metadata: { run_id: OTHER_RUN, text: "withheld text", ts_start: 0 } },
        // A returned hit is checked again before output: a credential in it, or a field out of shape, withholds it.
        { key: `${RUN}#3`, distance: 0.3, metadata: { run_id: RUN, text: "returned pass" + "word=hunter22", ts_start: 0 } },
        { key: `${RUN}#4 extra`, distance: 0.4, metadata: { run_id: RUN, text: "bad key", ts_start: 0 } },
        // The RESOLVED link and agent name are checked too: a credential in either withholds the hit.
        { key: `${RUN}#5`, distance: 0.5, metadata: { run_id: RUN, agent_id: AGENT, text: "named text", ts_start: 0 } },
        { key: `${THIRD_RUN}#6`, distance: 0.6, metadata: { run_id: THIRD_RUN, text: "linked text", ts_start: 0 } },
      ] };
    } };
    const result = await executeSearchTraces({ companyId: COMPANY }, { query: "build", mode: "bm25" },
      { client, bucket: "example-trace-search",
        resolveLink: async hit => hit.run_id === RUN ? `/TST/runs/${RUN}` : hit.run_id === THIRD_RUN ? "https://app.example.test/in" + "vite/Ab1Ab1Ab1A" : null,
        resolveAgentName: async id => id === AGENT ? "pass" + "word=hunter33" : null });
    expect(result.results.map(hit => hit.text)).toEqual(["shown text"]);
    expect(JSON.stringify(result)).not.toMatch(/hunter33|Ab1Ab1Ab1A|named text|linked text/);
    expect(JSON.stringify(result)).not.toContain("withheld text");
    // The agent is not told that hits were withheld.
    expect(result.note).toBeUndefined();
    expect(JSON.stringify(result)).not.toContain("hunter22");
    const refused = await executeSearchTraces({ companyId: COMPANY }, { query: "pass" + "word=hunter22", mode: "bm25" },
      { client, bucket: "example-trace-search", resolveLink: async () => "/x" });
    expect(refused).toMatchObject({ results: [], note: expect.stringMatching(/credential/) });
    expect(JSON.stringify(refused)).not.toContain("hunter22");
    expect(sent).toEqual(["QueryVectorsCommand"]);
  });
});

describe("registered values check", () => {
  it("gives the same refusals as the base check on the same made-up corpus", () => {
    const corpus = makeRegisteredValuesCorpus();
    const exported = buildRegisteredExport({ companyId: corpus.companyId, runIds: corpus.runIds, forms: corpus.forms,
      oneTimeKeyHex: corpus.oneTimeKeyHex });
    const registered = parseRegisteredExport(exported, corpus.oneTimeKeyHex, { companyId: corpus.companyId });
    const reasons = (check: typeof registeredValueRefusal) => corpus.passages.map(p =>
      check(registered, { company_id: corpus.companyId, run_id: p.run_id }, p.fields));
    const baseReasons = reasons(baseRegisteredValueRefusal);
    const currentReasons = reasons(registeredValueRefusal);
    expect(currentReasons).toEqual(baseReasons);
    // The made-up corpus covers a whole form, both edge kinds (a form cut at the end and one cut at the start,
    // including a body after its header line), and clean passages as the no-hit control.
    const first = (kind: number) => corpus.passages.findIndex((_, i) => i % 20 === kind);
    expect(baseReasons[first(0)]).toBe("registered_secret_value");
    expect(baseReasons[first(10)]).toBe("registered_secret_value_edge");
    expect(baseReasons[first(11)]).toBe("registered_secret_value_edge");
    expect(baseReasons[first(12)]).toBe("registered_secret_value_edge");
    expect(baseReasons[first(1)]).toBeNull();
    const counts: Record<string, number> = {};
    for (const reason of baseReasons) counts[reason ?? "null"] = (counts[reason ?? "null"] ?? 0) + 1;
    expect(counts).toEqual({ registered_secret_value: 100, registered_secret_value_edge: 300, null: 1600 });
  });

  it("gives the same refusals as the base check for a value cut, escaped, inside, below 8 characters or non-ASCII", () => {
    let state = 26586;
    const rand = () => { state = (state * 1664525 + 1013904223) % 4294967296; return state / 4294967296; };
    const int = (n: number) => Math.floor(rand() * n);
    const from = (alphabet: string, length: number) => Array.from({ length }, () => alphabet[int(alphabet.length)]).join("");
    const secret = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=_-.:";
    const prose = "the cat sat on a mat, and it said: {\"path\": \"/tmp/x\"}\n";
    const values = Array.from({ length: 160 }, (_, i) => from(secret, i % 10 === 0 ? 8 : 9 + int(i % 7 === 0 ? 300 : 60)));
    values.push("https://gateway.example.test:8443/v1", "emoji\u{1F600}value\u{1F600}pairs\nand newline", "\ud83dlone surrogate");
    const escaped = (value: string) => JSON.stringify(value).slice(1, -1);
    const forms = [...new Set(values.flatMap(v => [v, escaped(v), escaped(escaped(v))]))];
    const companyId = "11111111-1111-4111-8111-111111111111", runId = "22222222-2222-4222-8222-222222222222";
    const oneTimeKeyHex = from("0123456789abcdef", 64);
    const registered = parseRegisteredExport(buildRegisteredExport({ companyId, runIds: [runId], forms, oneTimeKeyHex }), oneTimeKeyHex, { companyId });
    const passage = { company_id: companyId, run_id: runId };
    const seen = new Set<string>();
    for (let i = 0; i < 480; i++) {
      const form = forms[int(forms.length)]!, text = from(prose, 20 + int(300)), at = int(text.length);
      const cut = 8 + int(Math.max(1, form.length - 8));
      const field = [
        text.slice(0, at) + form + text.slice(at),                                // whole
        text + form.slice(0, cut),                                                // cut at the end
        form.slice(form.length - cut) + text,                                     // cut at the start
        `[seq ${i}] tool_result\n${form.slice(form.length - cut)}${text}`,        // cut at the start of the body
        form.slice(int(5), Math.max(9, form.length - int(5))),                    // inside
        text + form.slice(0, 7),                                                  // below the 8-character floor
        text + (int(2) ? "\ud83d" : "\ufffd") + form.slice(0, cut),               // a lone surrogate before the cut
        text,                                                                     // clean
      ][i % 8]!;
      const fields = [field, `${runId}#${i}`, "tool_result"];
      const base = baseRegisteredValueRefusal(registered, passage, fields);
      expect(registeredValueRefusal(registered, passage, fields), `case ${i}`).toBe(base);
      seen.add(String(base));
    }
    expect([...seen].sort()).toEqual(["null", "registered_secret_value", "registered_secret_value_edge", "registered_secret_value_inside"]);
  }, 120_000);

  it("never answers for one export from what it learned of another, even when they share a key object", () => {
    const companyId = "11111111-1111-4111-8111-111111111111", runId = "22222222-2222-4222-8222-222222222222";
    const oneTimeKeyHex = "ab".repeat(32), passage = { company_id: companyId, run_id: runId };
    const read = (value: string) => parseRegisteredExport(
      buildRegisteredExport({ companyId, runIds: [runId], forms: [value], oneTimeKeyHex }), oneTimeKeyHex, { companyId });
    const first = read("ordinary-made-up-value"), second = { ...read("zebra-lantern-quartz"), formKey: first.formKey };
    const fields = ["the note quotes zebra-lantern-quartz in full"];
    expect(registeredValueRefusal(first, passage, fields)).toBeNull();
    expect(registeredValueRefusal(second, passage, fields)).toBe("registered_secret_value");
  });
});

/** The base registered-values check, kept here as the identity reference for the faster implementation. */
function baseRegisteredValueRefusal(reg: RegisteredExport, passage: { company_id: string; run_id: string }, fields: readonly string[]): string | null {
  if (passage.company_id !== reg.companyId) return "registered_forms_company_mismatch";
  if (!reg.runs.has(passage.run_id)) return "registered_forms_missing_run";
  if (!reg.forms.size) return null;
  const h = (s: string) => createHmac("sha256", reg.formKey).update(s, "utf8").digest("hex");
  for (const field of fields) {
    for (let i = 0; i + 8 <= field.length; i++) {
      const lens = reg.startGrams.get(h(field.slice(i, i + 8)));
      if (lens) for (const n of lens) if (i + n <= field.length && reg.forms.get(n)?.has(h(field.slice(i, i + n)))) return "registered_secret_value";
    }
    for (const [n, set] of reg.prefixes) if (n <= field.length && set.has(h(field.slice(field.length - n)))) return "registered_secret_value_edge";
    const starts = [0];
    if (field.startsWith("[seq ") && field.includes("\n")) starts.push(field.indexOf("\n") + 1);
    for (const s of starts) {
      for (const [n, set] of reg.suffixes) if (s + n <= field.length && set.has(h(field.slice(s, s + n)))) return "registered_secret_value_edge";
      const part = field.slice(s);
      if (part.length >= 8 && reg.anyGrams.has(h(part.slice(0, 8))) && reg.anyGrams.has(h(part.slice(-8)))) return "registered_secret_value_inside";
    }
  }
  return null;
}

/** Deterministic made-up corpus: 140 forms of 8-64 characters, 58,000 run ids, 2,000 passages of about 2,000 characters. */
function makeRegisteredValuesCorpus() {
  let state = 20261221;
  const rand = () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
  const words = ("the quick brown fox jumps over a lazy dog while a runner writes a note about a lease and a trace "
    + "search service that checks every registered value in every passage of a company run before it stores it "
    + "in a vector index and reports a short summary to the operator after the check has finished").split(" ");
  const characters = (length: number) => {
    let out = "";
    for (let i = 0; i < length; i++) out += alphabet[Math.floor(rand() * alphabet.length)];
    return out;
  };
  const hex = (length: number) => {
    let out = "";
    for (let i = 0; i < length; i++) out += "0123456789abcdef"[Math.floor(rand() * 16)];
    return out;
  };
  const uuid = (variant: string) => {
    const h = hex(32);
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-${variant}${h.slice(17, 20)}-${h.slice(20, 32)}`;
  };
  const prose = (targetLength: number) => {
    const parts: string[] = [];
    let length = 0;
    while (length < targetLength) {
      const word = words[Math.floor(rand() * words.length)]!;
      parts.push(word);
      length += word.length + 1;
    }
    return parts.join(" ").slice(0, targetLength);
  };
  const companyId = uuid("8");
  const oneTimeKeyHex = hex(64);
  const forms: string[] = [];
  for (let i = 0; i < 140; i++) forms.push(characters(8 + (i % 57)));
  const runIds: string[] = [];
  for (let i = 0; i < 58000; i++) runIds.push(uuid("9"));
  const sessionId = uuid("a");
  const agentId = uuid("b");
  const passages: Array<{ run_id: string; fields: string[] }> = [];
  for (let i = 0; i < 2000; i++) {
    const runId = runIds[(i * 29) % runIds.length]!;
    const seq = i + 1;
    let text = prose(1980);
    const kind = i % 20;
    if (kind === 0) {
      const form = forms[(i * 7) % forms.length]!;
      const at = Math.floor(text.length / 3);
      text = `${text.slice(0, at)} ${form} ${text.slice(at)}`.slice(0, 2000);
    } else if (kind === 10) {
      const form = forms[(i * 11) % forms.length]!;
      if (form.length > 8) {
        const cut = Math.max(8, Math.floor(form.length * 0.6));
        text = `${text.slice(0, 2000 - cut)}${form.slice(0, cut)}`;
      }
    } else if (kind === 11) {
      const form = forms[(i * 13) % forms.length]!;
      if (form.length > 8) {
        const cut = Math.max(8, Math.floor(form.length * 0.6));
        text = `${form.slice(-cut)}${text.slice(cut)}`;
      }
    } else if (kind === 12) {
      const form = forms[(i * 17) % forms.length]!;
      if (form.length > 8) {
        const cut = Math.max(8, Math.floor(form.length * 0.6));
        text = `[seq ${seq} · user · 2026-12-14T21:29:00.000Z]\n${form.slice(-cut)}${text.slice(0, 2000 - cut - 42)}`;
      }
    }
    const ts = new Date(Date.UTC(2026, 11, 14, 21, 29, 0)).toISOString();
    const key = `${runId}#${seq}`;
    const link = `/TST/agents/a1/runs/${runId}`;
    const source = `s3://bucket/prefix/${runId}/part.json#${seq * 100}-${seq * 100 + 99}`;
    passages.push({ run_id: runId, fields: [text, key, runId, sessionId, agentId, "A1", "message", ts, "assistant", link, source] });
  }
  return { companyId, oneTimeKeyHex, forms, runIds, passages };
}

/**
 * Every string literal of a TypeScript source: quoted strings, and the static parts of template literals, with
 * their escapes evaluated. Comments and regular expression literals are skipped. An unreadable literal throws.
 */
function stringLiterals(source: string): string[] {
  const out: string[] = [];
  const cook = (raw: string, quote: string) => Function(`"use strict"; return ${quote}${raw}${quote};`)() as string;
  let i = 0, last = "";
  const scanString = (quote: string) => {
    let j = i + 1;
    while (source[j] !== quote) { if (source[j] === "\\") j++; if (j >= source.length || source[j] === "\n") throw new Error(`unterminated string at ${i}`); j++; }
    out.push(cook(source.slice(i + 1, j), quote));
    i = j + 1;
  };
  const scanTemplate = () => {
    let j = i + 1, chunk = j;
    while (source[j] !== "`") {
      if (j >= source.length) throw new Error(`unterminated template at ${i}`);
      if (source[j] === "\\") { j += 2; continue; }
      if (source[j] === "$" && source[j + 1] === "{") {
        out.push(cook(source.slice(chunk, j), "`"));
        i = j + 2; scanCode("}"); j = i; chunk = j; continue;
      }
      j++;
    }
    out.push(cook(source.slice(chunk, j), "`"));
    i = j + 1;
  };
  const scanCode = (until?: string) => {
    let depth = 0;
    while (i < source.length) {
      const c = source[i]!;
      if (until && c === "}" && depth === 0) { i++; return; }
      if (c === "{") depth++;
      if (c === "}") depth--;
      if (c === "/" && source[i + 1] === "/") { i = source.indexOf("\n", i); if (i < 0) i = source.length; continue; }
      if (c === "/" && source[i + 1] === "*") { i = source.indexOf("*/", i + 2) + 2; continue; }
      if (c === '"' || c === "'") { scanString(c); last = "x"; continue; }
      if (c === "`") { scanTemplate(); last = "x"; continue; }
      if (c === "/" && /(?:^|[(,=:[!&|?{};+\-*%~^<>]|\b(?:return|typeof|case|in|of|new|delete|void|throw))$/.test(last)) {
        let j = i + 1, inClass = false;
        while (j < source.length && (source[j] !== "/" || inClass)) {
          if (source[j] === "\\") j++; else if (source[j] === "[") inClass = true; else if (source[j] === "]") inClass = false;
          if (source[j] === "\n") throw new Error(`unterminated regular expression at ${i}`);
          j++;
        }
        i = j + 1; while (/[a-z]/.test(source[i] ?? "")) i++;
        last = "x"; continue;
      }
      if (!/\s/.test(c)) last = /[A-Za-z0-9_$]/.test(c) ? (/[A-Za-z0-9_$]$/.test(last) ? last + c : c) : c;
      i++;
    }
  };
  scanCode();
  return out;
}

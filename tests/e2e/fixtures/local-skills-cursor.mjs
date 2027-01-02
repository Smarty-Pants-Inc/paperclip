// Ours: stands in for Cursor's own program, the outside provider. It answers from the skill files it finds in its home
// folder, as Cursor would, and posts the answer with its run's own credentials. No provider call.
import fs from "node:fs";
import path from "node:path";

const say = (event) => console.log(JSON.stringify(event));
const finish = (result) => say({ type: "result", subtype: "success", session_id: "e2e", result, usage: { input_tokens: 1, output_tokens: 1 } });
if (process.argv.includes("--version")) { console.log("2026.12.01-e2e"); process.exit(0); }
if (process.argv.includes("Respond with hello.")) { finish("hello"); process.exit(0); } // The product's own check of a new agent.

for await (const _ of process.stdin); // The prompt.
const skills = path.join(process.env.HOME, ".cursor", "skills");
const names = fs.existsSync(skills) ? fs.readdirSync(skills) : [];
const rules = names.find((name) => name.startsWith("house-rules"));
const limit = rules && (fs.readFileSync(path.join(skills, rules, "references/deep/limits.md"), "utf8").trim() || "missing");
const own = names.includes("my-notes") && fs.readFileSync(path.join(skills, "my-notes", "SKILL.md"), "utf8").trim();
const body = `${rules ? `The limit is ${limit}.` : "I have no house rules."}${own ? ` Your notes say: ${own}.` : ""}`;

say({ type: "system", subtype: "init", session_id: "e2e" });
const response = await fetch(`${process.env.PAPERCLIP_API_URL}/api/issues/${process.env.PAPERCLIP_TASK_ID}/comments`, {
  method: "POST",
  headers: { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" },
  body: JSON.stringify({ body }),
});
if (!response.ok) throw new Error(`answer: ${response.status} ${await response.text()}`);
finish("");

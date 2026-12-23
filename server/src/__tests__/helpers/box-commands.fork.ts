import { createConnection } from "node:net";

// The box's own router starts commands. Entering a private PID namespace from
// outside would give the lineage verifier an invisible parent (PPID 0), so
// it would correctly report an unexplained orphan: itself.
export function boxCommandServer(commands: string) {
  return `
const { spawn } = require("node:child_process");
createServer({ allowHalfOpen: true }, call => {
  let asked = "";
  call.on("error", () => {}).setEncoding("utf8").on("data", text => { asked += text; }).on("end", () => {
    const { command, args, cwd, env, stdin, timeoutMs } = JSON.parse(asked);
    const child = spawn(command, args, { cwd, env }), done = { stdout: "", stderr: "", timedOut: false };
    for (const name of ["stdout", "stderr"]) child[name].setEncoding("utf8").on("data", text => { done[name] += text; });
    child.stdin.on("error", () => {}).end(stdin);
    const timer = setTimeout(() => { done.timedOut = true; child.kill("SIGKILL"); }, timeoutMs);
    child.on("error", error => { done.stderr += error.message; });
    child.on("close", (exitCode, signal) => { clearTimeout(timer); call.end(JSON.stringify({ ...done, exitCode, signal })); });
  });
}).listen(${JSON.stringify(commands)});
`;
}

type Result = { exitCode: number | null; signal: string | null; stdout: string; stderr: string; timedOut: boolean };
export function runBoxCommand(commands: string, request: object) {
  return new Promise<Result>((resolve, reject) => {
    let answer = "";
    createConnection(commands).once("error", reject).setEncoding("utf8").on("data", text => { answer += text; })
      .once("end", () => { if (answer) resolve(JSON.parse(answer)); else reject(new Error("The box stopped")); })
      .end(JSON.stringify(request));
  });
}

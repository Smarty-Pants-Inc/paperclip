// Supply just the fork's warning. The stock fixture owns the session protocol.
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';

const [server, ...args] = process.argv.slice(2);
const child = spawn(server, args, { stdio: ['inherit', 'pipe', 'inherit'] });
child.on('close', code => { process.exitCode = code ?? 1; });
let threadId;
for await (const line of createInterface({ input: child.stdout })) {
  const frame = JSON.parse(line);
  threadId = frame.result?.thread?.id ?? threadId;
  console.log(line);
  if (frame.method === 'turn/started') {
    console.log(JSON.stringify({ method: 'warning', params: {
      threadId, turnId: frame.params.turn.id, runId: 'run-1',
      code: 'pi_tool_call_limit_reached', limit: 450, calls: 451,
      message: 'Paperclip tool-call limit for one run reached (450).',
    } }));
  }
}

import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { eq } from 'drizzle-orm';
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from '@paperclipai/db';
import { it, expect } from 'vitest';
import { startEmbeddedPostgresTestDatabase } from '../../__tests__/helpers/embedded-postgres.js';
import { uniqueIssuePrefix } from '../../__tests__/helpers/issue-prefix.js';
import { restoreRemoteSuspendedRunnerCheckpoint } from './native-session-executor.js';

it('compares the public restore reader across a stopped follower, a missing journal and an accepted turn', async () => {
  const temp=await startEmbeddedPostgresTestDatabase('gate768-'), db=createDb(temp.connectionString);
  const scratch=mkdtempSync(join(tmpdir(),'gate768-'));
  const companyId=randomUUID(),agentId=randomUUID(),issueId=randomUUID(),runId=randomUUID(),sessionId=randomUUID(),environmentId=randomUUID(),current=randomUUID(), prior=randomUUID();
  const identity={runId, normalizedSessionId:sessionId, runnerInstanceId:randomUUID(),environmentLeaseId:randomUUID(),turnId:randomUUID(),itemId:randomUUID()};
  const execution={binding:{companyId,agentId,issueId,runId:current,executionWorkspaceId:randomUUID()},workspace:{access:'none'},provider:{kind:'pi_rpc'},session:{normalizedSessionId:sessionId,driverKind:'pi_rpc',lifecyclePolicy:{mode:'warm'}}};
  try {
    await db.insert(companies).values({id:companyId,name:'Gate',issuePrefix:uniqueIssuePrefix('GN')});
    await db.insert(agents).values({id:agentId,companyId,name:'Runner',adapterType:'paperclip_runner'});
    await db.insert(issues).values({id:issueId,companyId,title:'Task'});
    const nativeCancellation={schema:'paperclip.native-cancellation.v1',companyId,issueId,runId,scope:'run',reasonCode:'cancellation_run_only',dispatchState:'acknowledged',dispatched:true,intentAuditId:'stop',acknowledgementAuditId:'ack'};
    await db.insert(heartbeatRuns).values({id:prior,companyId,agentId,issueId,nativeIssueId:issueId,nativeSessionId:sessionId,status:'succeeded'});
    await db.insert(heartbeatRuns).values({id:runId,companyId,agentId,issueId,nativeIssueId:issueId,nativeSessionId:sessionId,status:'cancelled',runtimeMode:'native',runnerInstanceId:identity.runnerInstanceId,resultJson:{nativeCancellation,cancelledByActorType:'user',cancelledByUserId:'board'},runnerProfileJson:{inheritedProcessIdentityRunId:prior,sessionCheckpoint:{identity:{runId,sessionId,companyId,agentId,issueId},providerSessionId:'thread',activeTurnId:null,terminalTurns:[],pendingRuntimeRequests:[],terminal:null,semanticResult:null}}});
    await db.insert(nativeRunFinalizations).values({runId,companyId,issueId,attempt:1,phase:'terminal_failure',failureCode:'native_retry_cancelled',recoveryState:'blocked'});
    await db.insert(environments).values({id:environmentId,name:environmentId,driver:'plugin'});
    await db.insert(environmentLeases).values({companyId,issueId,heartbeatRunId:runId,environmentId,status:'released',cleanupStatus:'success',provider:'boat',providerLeaseId:'same-sandbox',metadata:{remoteCwd:'/workspace'}});
    for(const [event,lifecycle] of [['none','suspended'],['turn.accepted','suspended'],['turn.accepted','ready'],['turn.started','suspended']]) {
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId,runId));
      if(event!=='none') await db.insert(heartbeatRunEvents).values({companyId,agentId,runId,seq:1,eventType:event});
      const root=mkdtempSync(join(scratch,'root-')); mkdirSync(join(root,'control-plane'),{mode:0o700});
      writeFileSync(join(root,'control-plane','control-plane-state.json'),JSON.stringify({schema:'paperclip.runner.durable.control-plane-state.v2',identity,commands:[]}),{mode:0o600});
      let reads=0;
      const target={kind:'remote',transport:'sandbox',remoteCwd:'/workspace',providerKey:'boat',environmentId,leaseId:randomUUID(),sandboxLeaseAcquisition:{outcome:'resumed',providerLeaseId:'same-sandbox'},runner:{execute:async()=>{reads++;const state={...identity,schema:'paperclip.runner.durable.state.v1',lifecycle,outbox:[],processedCommands:{},lastControllerCommandSeq:0};return {exitCode:0,timedOut:false,stdout:Buffer.from(JSON.stringify(state)).toString('base64'),stderr:''};}}};
      let outcome='returned';try{await restoreRemoteSuspendedRunnerCheckpoint({db,execution:execution as never,runnerExecutionTarget:target as never},root);}catch(e){outcome=String(e);}
      const receipt=join(root,'plugin-runner-state.json');const receiptLifecycle=existsSync(receipt)?JSON.parse(readFileSync(receipt,'utf8')).lifecycle:null;
      console.log('GATE768 '+JSON.stringify({event,lifecycle,journalParts:0,outcome,reads,receiptLifecycle}));
      expect(outcome==='returned'||outcome.includes('retained_sandbox_binding')||outcome.includes('runner_not_settled')).toBe(true);
      if(event==='turn.started') expect(reads).toBe(0);
    }
  } finally {rmSync(scratch,{recursive:true,force:true});await db.$client.end({timeout:1});await temp.cleanup();}
},120000);

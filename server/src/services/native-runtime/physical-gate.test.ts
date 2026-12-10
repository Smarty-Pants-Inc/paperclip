import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { eq } from 'drizzle-orm';
import { agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from '@paperclipai/db';
import { it, expect } from 'vitest';
import { startEmbeddedPostgresTestDatabase } from '../../__tests__/helpers/embedded-postgres.js';
import { uniqueIssuePrefix } from '../../__tests__/helpers/issue-prefix.js';
import { buildNativeHarnessBackupManifest, restoreRemoteSuspendedRunnerCheckpoint, verifyPriorRunnerdStateForSessionScope } from './native-session-executor.js';
import { DurablePrpControlPlane, type DurablePrpCheckpoint } from '../../vendor/paperclip-runner/index.js';
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint } from './native-runner-checkpoint.js';

it('checks physical Runner evidence against a maintenance-only journal and an older verified suspended backup', async () => {
  const temp=await startEmbeddedPostgresTestDatabase('gate768-'), db=createDb(temp.connectionString);
  const scratch=mkdtempSync(join(tmpdir(),'gate768-'));
  const companyId=randomUUID(),agentId=randomUUID(),issueId=randomUUID(),runId=randomUUID(),sessionId=randomUUID(),environmentId=randomUUID(),current=randomUUID(), prior=randomUUID();
  const identity={runId, normalizedSessionId:sessionId, runnerInstanceId:randomUUID(),environmentLeaseId:randomUUID(),turnId:randomUUID(),itemId:randomUUID()};
  const execution={schema:'paperclip.native-execution-input.v1',binding:{companyId,agentId,issueId,runId:current,executionWorkspaceId:randomUUID()},workspace:{cwd:'/workspace',repoUrl:null,repoRef:null,branchName:null},task:{identifier:'GATE',title:'Gate',description:null,prompt:'Gate',workMode:'standard'},completionContract:{id:'contract',sha256:'sha',schemaVersion:'paperclip.completion-contract.v1',contract:{revision:'1',objective:'Verify scope',criteria:[{id:'ok',requirement:'Verify scope'}]}},interactionResponses:[],credentialBindings:[],provider:{kind:'pi_rpc',model:'fixture/model'},session:{normalizedSessionId:sessionId,driverKind:'pi_rpc',protocolVersion:1,lifecyclePolicy:{mode:'warm',idleTimeoutMs:300000}}};
  const prev={...execution,binding:{...execution.binding,runId}};
  try {
    await db.insert(companies).values({id:companyId,name:'Gate',issuePrefix:uniqueIssuePrefix('GN')});
    await db.insert(agents).values({id:agentId,companyId,name:'Runner',adapterType:'paperclip_runner'});
    await db.insert(issues).values({id:issueId,companyId,title:'Task'});
    const nativeCancellation={schema:'paperclip.native-cancellation.v1',companyId,issueId,runId,scope:'run',reasonCode:'cancellation_run_only',dispatchState:'acknowledged',dispatched:true,intentAuditId:'stop',acknowledgementAuditId:'ack'};
    await db.insert(heartbeatRuns).values({id:prior,companyId,agentId,issueId,nativeIssueId:issueId,nativeSessionId:sessionId,status:'succeeded'});
    await db.insert(heartbeatRuns).values({id:runId,companyId,agentId,issueId,nativeIssueId:issueId,nativeSessionId:sessionId,status:'cancelled',runtimeMode:'native',runnerInstanceId:identity.runnerInstanceId,resultJson:{nativeCancellation,cancelledByActorType:'user',cancelledByUserId:'board'},runnerProfileJson:{nativeExecutionInput:prev,inheritedProcessIdentityRunId:prior,sessionCheckpoint:{identity:{runId,sessionId,companyId,agentId,issueId},providerSessionId:'thread',activeTurnId:null,terminalTurns:[],pendingRuntimeRequests:[],terminal:null,semanticResult:null}}});
    await db.insert(nativeRunFinalizations).values({runId,companyId,issueId,attempt:1,phase:'terminal_failure',failureCode:'native_retry_cancelled',recoveryState:'blocked'});
    await db.insert(environments).values({id:environmentId,name:environmentId,driver:'plugin'});
    await db.insert(environmentLeases).values({companyId,issueId,heartbeatRunId:runId,environmentId,status:'released',cleanupStatus:'success',provider:'boat',providerLeaseId:'same-sandbox',metadata:{remoteCwd:'/workspace'}});
    const core=new DurablePrpControlPlane({stateDirectory:join(scratch,'core'),identity,expectedRunnerVersion:'fixture',expectedRunnerDigest:`sha256:${'a'.repeat(64)}`});
    let captured: DurablePrpCheckpoint;
    try {core.queueCommand('runner.drain',{});core.queueCommand('runner.suspend',{});core.setCheckpointPersistence(async snapshot=>{captured=snapshot;}); await core.flushCheckpoint();
      await db.transaction(tx=>insertMigratedNativeRunnerCheckpoint(tx,{companyId,issueId,runId},captured));
    } finally {await core.stop();}
    const journal=await loadNativeRunnerCheckpoint(db,{companyId,issueId,runId}); expect(journal?.workCommandIds).toEqual([]);
    for(const [event,lifecycle] of [['none','suspended'],['none','ready'],['turn.accepted','suspended'],['turn.started','suspended']]) {
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId,runId));
      if(event!=='none') await db.insert(heartbeatRunEvents).values({companyId,agentId,runId,seq:1,eventType:event});
      const root=mkdtempSync(join(scratch,'root-')); mkdirSync(join(root,'control-plane'),{mode:0o700});
      writeFileSync(join(root,'control-plane','control-plane-state.json'),JSON.stringify({schema:'paperclip.runner.durable.control-plane-state.v2',identity,commands:[]}),{mode:0o600});
      const backup=join(root,'failover-backups','current');mkdirSync(join(backup,'runner'),{recursive:true,mode:0o700});
      writeFileSync(join(backup,'runner','runner-state.json'),JSON.stringify({schema:'paperclip.runner.durable.state.v1', ...identity,lifecycle:'suspended'}),{mode:0o600});
      const manifest=buildNativeHarnessBackupManifest({backupRoot:backup,execution:prev as never,runnerInstanceId:identity.runnerInstanceId,providerSessionIdentity:{providerSessionId:'thread',providerBackendSessionId:null,providerSessionIdentity:null},sourceProviderLeaseId:'same-sandbox'});
      writeFileSync(join(backup,'manifest.json'),JSON.stringify(manifest),{mode:0o600});
      let reads=0;
      const target={kind:'remote',transport:'sandbox',remoteCwd:'/workspace',providerKey:'boat',environmentId,leaseId:randomUUID(),sandboxLeaseAcquisition:{outcome:'resumed',providerLeaseId:'same-sandbox'},runner:{execute:async()=>{reads++;const state={...identity,schema:'paperclip.runner.durable.state.v1',lifecycle,outbox:[],processedCommands:{},lastControllerCommandSeq:0};return {exitCode:0,timedOut:false,stdout:Buffer.from(JSON.stringify(state)).toString('base64'),stderr:''};}}};
      let outcome='returned';try{await restoreRemoteSuspendedRunnerCheckpoint({db,execution:execution as never,runnerExecutionTarget:target as never},root);}catch(e){outcome=String(e);}
      const receipt=join(root,'plugin-runner-state.json');const receiptLifecycle=existsSync(receipt)?JSON.parse(readFileSync(receipt,'utf8')).lifecycle:null;
      const verify=outcome==='returned'?await verifyPriorRunnerdStateForSessionScope({db,root,execution:execution as never,identity,allowVerifiedBackup:true}):'not reached';
      console.log('GATE768 '+JSON.stringify({event,lifecycle,journalParts:journal!.records.size,workCommands:journal!.workCommandIds.length,outcome,reads,receiptLifecycle,verify}));
      expect(outcome==='returned'||outcome.includes('retained_sandbox_binding')||outcome.includes('runner_not_settled')).toBe(true);
      if(event==='turn.started') expect(reads).toBe(0);
    }
  } finally {rmSync(scratch,{recursive:true,force:true});await db.$client.end({timeout:1});await temp.cleanup();}
},120000);

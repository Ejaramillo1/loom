// Optional real SDK integration smoke. Installs nothing and uses no real user
// sessions or model credentials. DSH_RUNTIME_MODULE_DIR is an isolated npm dir
// containing the pinned packages (see README).
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import {validateConfig,createBridge} from './index.mjs';
const require=createRequire(join(process.env.DSH_RUNTIME_MODULE_DIR,'package.json'));
const load=name=>import(pathToFileURL(require.resolve(name)).href);
const {Context}=await load('@deepseek-ai/cordis');
const {SessionStore}=await load('@deepseek-ai/dsh-session');
const persistence=await load('@deepseek-ai/dsh-session-persistence-jsonl');
const dir=await mkdtemp(join(tmpdir(),'loom-dsh-runtime-'));
const workspace=join(dir,'workspace'), root=join(dir,'sessions'), profile=join(dir,'profile.yml');
await mkdir(workspace);await mkdir(root);await writeFile(profile,'# isolated synthetic profile\n');
const ctx=new Context();
const sessions=ctx.plugin(SessionStore);await sessions.await();
const storage=ctx.plugin(persistence,{root,compression:'none'});await storage.await();
const config=await validateConfig({enabled:true,profile_path:profile,persistence_root:root,workspace_root:workspace,project:'loom',gateway_url:process.env.DSH_RUNTIME_GATEWAY,token_env:'DSH_RUNTIME_TOKEN',source_instance_id:'be6de982-17da-40d8-aedc-fc205b97eb8a',retention:'keep_until_manual_deletion'},ctx.sessionPersistence.root);
try {
 const a=ctx.sessions.create('runtime-root',{meta:{cwd:workspace}});
 const ah=await ctx.sessionPersistence.create(a.header);
 const b=ctx.sessions.create('runtime-child',{meta:{cwd:workspace,parentSession:a.id,origin:'subagent',delegationDepth:1}});
 const bh=await ctx.sessionPersistence.create(b.header);
 a.append('turn/start',{turn:1});
 a.append('step/start',{turn:1,step:1});
 a.append('assistant/message',{turn:1,step:1,message:{id:'assistant-1',role:'assistant',source:{kind:'model',provider:'synthetic',model:'synthetic'},content:[{type:'tool-call',id:'demo-call',name:'synthetic_read',arguments:'{"marker":"input-marker"}'}]},stream:[{type:'tool-call-chunks',time0:Date.now(),index:0,dt:[0],id:'demo-call',name:'synthetic_read',args:['{"marker":"input-marker"}']}]},{surfaceOp:'append'});
 a.append('tool/call',{turn:1,step:1,callId:'demo-call',name:'synthetic_read',arguments:'{"marker":"input-marker"}'});
 b.append('turn/start',{turn:1});
 b.append('turn/end',{turn:1,reason:'completed'});
 a.append('tool/result',{turn:1,step:1,message:{id:'tool-result-1',role:'tool',toolCallId:'demo-call',content:[{type:'text',text:'output-marker'}],source:{kind:'tool',callId:'demo-call'}}},{surfaceOp:'append'});
 a.append('step/end',{turn:1,step:1});
 a.append('turn/end',{turn:1,reason:'completed'});
 const first=createBridge(ctx,config);
 await first.reconcile();
 assert.equal(first.health.get(a.id)?.error,null,JSON.stringify(first.health.get(a.id)));
 assert.equal(first.health.get(b.id)?.error,null,JSON.stringify(first.health.get(b.id)));
 const second=createBridge(ctx,config);
 await second.reconcile();
 assert.equal(second.health.get(a.id)?.acknowledged,a.snapshotEvents().length);
 assert.equal(second.health.get(b.id)?.acknowledged,b.snapshotEvents().length);
 await ah.close();await bh.close();
 console.log('real DSH v4 persistence: root and child captured and reconciled after bridge restart');
} finally {await storage.dispose();await sessions.dispose();await rm(dir,{recursive:true,force:true});}

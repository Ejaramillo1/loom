import {test} from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,writeFile,rm,mkdir} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {serialize,validateConfig,createBridge} from './index.mjs';
test('serializer preserves tool arguments and stable keys',()=>{
 assert.equal(serialize({z:' { broken ',a:[{b:2,a:1}]}),'{"a":[{"a":1,"b":2}],"z":" { broken "}');
});
test('disabled config and explicit roots',async()=>{
 assert.equal(await validateConfig({enabled:false}),null);
 const dir=await mkdtemp(join(tmpdir(),'trajectory-'));
 try{
  const profile=join(dir,'profile');await writeFile(profile,'');
  const root=join(dir,'persist');await mkdir(root);
  const c={enabled:true,profile_path:profile,persistence_root:root,workspace_root:dir,project:'loom',gateway_url:'http://127.0.0.1:9090',token_env:'TOKEN',source_instance_id:'be6de982-17da-40d8-aedc-fc205b97eb8a'};
  await assert.rejects(validateConfig(c,root,{TOKEN:'test'}),/retention|Choose/);
  c.retention='keep_until_manual_deletion';
  await assert.rejects(validateConfig(c,dir,{TOKEN:'test'}),/mismatch/);
  assert.equal((await validateConfig(c,root,{TOKEN:'test'})).project,'loom');
 }finally{await rm(dir,{recursive:true,force:true});}
});
test('pre-flush watermark, restart retry, retained logical source',async()=>{
 const dir=await mkdtemp(join(tmpdir(),'trajectory-'));
 try {
 const events=[{type:'turn/start',seq:0,time:1,data:{turn:1}}];
 const live={id:'root',snapshotEvents:()=>events.slice()};
 const config={workspace:dir,project:'loom',source_instance_id:'be6de982-17da-40d8-aedc-fc205b97eb8a',historical:[],gateway:'http://127.0.0.1:9090',token:'test'};
 const ctx={sessions:{list:async()=>[live],flush:async()=>{if(events.length===1)events.push({type:'turn/end',seq:1,time:2,data:{turn:1}});return true;}},sessionPersistence:{open:async()=>({header:{id:'root',version:4,createdAt:1,isSeeded:false,cwd:dir},inheritedEventCount:0,read:async(o,n)=>({events:events.slice(o,o+n)}),close:async()=>{}})}};
 const saved=[];
 const fetcher=async(_,req)=>{for(const {eventJson} of JSON.parse(req.body).events){const seq=JSON.parse(eventJson).seq;if(seq<saved.length)assert.equal(saved[seq],eventJson);else{assert.equal(seq,saved.length);saved.push(eventJson);}}return {ok:true,json:async()=>({metadata:{nextSeq:String(saved.length)}})};};
 await createBridge(ctx,config,fetcher).reconcile();assert.equal(saved.length,1);
 const b=createBridge(ctx,config,fetcher);await b.reconcile();assert.equal(saved.length,2);assert.equal(b.health.get('root').acknowledged,2);
 await b.reconcile();assert.equal(saved.length,2);
 }finally{await rm(dir,{recursive:true,force:true});}
});

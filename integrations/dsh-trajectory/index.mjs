import { realpath, stat } from 'node:fs/promises';
import { isAbsolute, relative, sep } from 'node:path';

const MAX_BYTES = 8 * 1024 * 1024;
export const name = 'loom-dsh-trajectory';
export const inject = ['sessions', 'sessionPersistence'];
// Stable serializer v1: sort keys, never normalize embedded strings.
export function serialize(value) {
  if (value === null || typeof value !== 'object') {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new Error('non-finite source number');
    const encoded = JSON.stringify(value);
    if (encoded === undefined) throw new Error('non-JSON source value');
    return encoded;
  }
  if (Array.isArray(value)) return '[' + value.map(serialize).join(',') + ']';
  return '{' + Object.keys(value).sort().map(k => JSON.stringify(k) + ':' + serialize(value[k])).join(',') + '}';
}
async function canonical(path) {
  if (typeof path !== 'string' || !isAbsolute(path)) throw new Error('absolute configured path required');
  return realpath(path);
}
export async function validateConfig(config, effectiveRoot, env = process.env) {
  if (!config.enabled) return null;
  const profile = await canonical(config.profile_path);
  if (!(await stat(profile)).isFile()) throw new Error('profile must be a file');
  const persistence = await canonical(config.persistence_root);
  const workspace = await canonical(config.workspace_root);
  if (!(await stat(workspace)).isDirectory() || !(await stat(persistence)).isDirectory()) throw new Error('roots must be directories');
  if (persistence !== await canonical(effectiveRoot)) throw new Error('persistence root mismatch');
  if (config.retention !== 'keep_until_manual_deletion') throw new Error('Choose whether to keep imported history until you delete it; automatic expiry is not available in this version.');
  if (!/^[A-Za-z0-9._-]{1,256}$/.test(config.project ?? '') || !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(config.source_instance_id ?? '')) throw new Error('invalid project or persistent source UUID');
  const gateway = new URL(config.gateway_url);
  if (!['http:', 'https:'].includes(gateway.protocol) || !['127.0.0.1','[::1]','localhost'].includes(gateway.hostname) || gateway.username || gateway.password || gateway.search || gateway.hash || gateway.pathname !== '/') throw new Error('loopback gateway URL required');
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(config.token_env ?? '') || !env[config.token_env]) throw new Error('missing gateway token');
  const historical = config.historical_session_ids ?? [];
  if (!Array.isArray(historical) || historical.length > 1000 || historical.some(id => typeof id !== 'string' || !id || Buffer.byteLength(id)>1024)) throw new Error('invalid historical session IDs');
  return {...config, profile, persistence, workspace, gateway:gateway.origin, historical, token:env[config.token_env]};
}
async function within(root,cwd) {
  if (!cwd) return false;
  try {
    const rel = relative(root,await canonical(cwd));
    return rel === '' || (!isAbsolute(rel) && rel !== '..' && !rel.startsWith('..'+sep));
  } catch { return false; }
}
export function createBridge(ctx, config, fetcher = fetch) {
  const health = new Map();
  let stopped = false, running = null, scanOffset = 0;
  const dirty = new Map();
  const historical = new Set(config.historical);
  const mark = session => { if (session?.id) dirty.set(session.id,session); };
  const closed = session => { if(session?.id){dirty.delete(session.id);historical.add(session.id);} };
  async function append(metadata,events) {
    const r=await fetcher(config.gateway+'/v1/projects/'+encodeURIComponent(config.project)+'/trajectories:append',{
      method:'POST',headers:{Authorization:'Bearer '+config.token,'Content-Type':'application/json'},
      body:JSON.stringify({metadata,events}),redirect:'error',signal:AbortSignal.timeout(30000)
    });
    if (!r.ok) throw new Error('trajectory gateway HTTP '+r.status);
    const body=await r.json();
    const next=body?.metadata?.nextSeq;
    if (typeof next!=='string'||!/^\d+$/.test(next)||!Number.isSafeInteger(Number(next))) throw new Error('invalid gateway acknowledgment');
    return Number(next);
  }
  async function lineage(header,visited=new Set()) {
    if (header.version!==4 || typeof header.id!=='string') throw new Error('unsupported source session format');
    if(visited.has(header.id)) throw new Error('ancestry cycle');
    visited.add(header.id);
    if(header.origin!=='subagent') {
      if(!await within(config.workspace,header.cwd)) throw new Error('source workspace not bound');
      return header.id;
    }
    if(!header.parentSession) throw new Error('missing child parent');
    const parent=await ctx.sessionPersistence.open(header.parentSession,'read');
    try {return await lineage(parent.header,visited);} finally {await parent.close();}
  }
  async function sync(id,live) {
    let target;
    if(live) {
      target=live.snapshotEvents().length;
      if(await ctx.sessions.flush(live)!==true) throw new Error('source flush not acknowledged');
    }
    if (!live && ctx.sessionPersistence.stat) {
      const snapshot=await ctx.sessionPersistence.stat(id);
      if(snapshot?.formatStatus!=='current'||!snapshot.location)throw new Error('source artifact not current and materialized');
    }
    const h=await ctx.sessionPersistence.open(id,'read');
    try {
      const header=h.header;
      if(header.id!==id)throw new Error('source header mismatch');
      const root=await lineage(header);
      const metadata={project:config.project,sourceInstanceId:config.source_instance_id,sourceSessionId:id,rootSourceSessionId:root,
        ...(header.origin==='subagent'?{parentSourceSessionId:header.parentSession}:{}),sourceFormatVersion:4,schemaVersion:1,headerJson:serialize(header),inheritedEventCount:String(h.inheritedEventCount??0)};
      let offset=await append(metadata,[]);
      if(target!==undefined&&offset>target)throw new Error('source prefix shorter than acknowledged archive');
      // Verify the acknowledged prefix rather than silently accepting source mutation.
      let cursor=0;
      while(target===undefined||cursor<target) {
        const count=target===undefined?100:Math.min(100,target-cursor);
        const page=await h.read(cursor,count);
        if(!Array.isArray(page.events))throw new Error('invalid persistence read');
        if(!page.events.length){if(cursor<offset||target!==undefined&&cursor<target)throw new Error('durable prefix missing');break;}
        let batch=[],size=0;
        for(const e of page.events){
          if(e.seq!==cursor)throw new Error('noncontiguous source');
          if(target!==undefined&&cursor>=target)break;
          const eventJson=serialize(e), bytes=Buffer.byteLength(eventJson);
          if(bytes>MAX_BYTES)throw new Error('source event exceeds upload limit');
          if(size+bytes>MAX_BYTES){const next=await append(metadata,batch);if(next<cursor)throw new Error('short acknowledgment');offset=next;batch=[];size=0;}
          batch.push({eventJson});size+=bytes;cursor++;
        }
        if(batch.length){const next=await append(metadata,batch);if(next<cursor)throw new Error('short acknowledgment');offset=next;}
      }
      health.set(id,{acknowledged:offset,sourcePrefix:cursor,error:null});
    } finally {await h.close();}
  }
  async function reconcile(){
    if(stopped)return;
    if(running)return running;
    running=(async()=>{
      const liveSessions=await ctx.sessions.list();
      for(const live of liveSessions)mark(live);
      // List reads detached headers, not event bodies. Only scan materialized v4
      // sessions whose root is independently verified within the bound workspace.
      if (ctx.sessionPersistence.list) {
        const snapshots=await ctx.sessionPersistence.list({signal:AbortSignal.timeout(15000)});
        const current=snapshots.filter(x=>x.formatStatus==='current'&&x.location&&x.header?.version===4);
        const headers=new Map(current.map(x=>[x.header.id,x.header]));
        const eligible=[];
        for(const item of current){
          let h=item.header;const seen=new Set();
          while(h?.origin==='subagent'&&!seen.has(h.id)){seen.add(h.id);h=headers.get(h.parentSession);}
          if(h&&h.origin!=='subagent'&&await within(config.workspace,h.cwd))eligible.push(item.header.id);
        }
        eligible.sort(); if(scanOffset>=eligible.length)scanOffset=0;
        for(const id of eligible.slice(scanOffset,scanOffset+100))historical.add(id);
        scanOffset+=100;
      }
      const work=new Map([...Array.from(historical,id=>[id,null]),...dirty]);
      dirty.clear();
      historical.clear();
      for(const [id,live] of work){
        if(stopped)break;
        const old=health.get(id);
        if(old?.retryAt>Date.now()){if(live)dirty.set(id,live);else historical.add(id);continue;}
        try{await sync(id,live);}
        catch(e){const delay=Math.min((old?.delay??500)*2,30000);health.set(id,{...old,error:e instanceof Error?e.message:'sync failed',delay,retryAt:Date.now()+delay});if(live)dirty.set(id,live);else historical.add(id);}
      }
    })();
    try{await running;}finally{running=null;}
  }
  return {mark,closed,reconcile,health,async stop(){await reconcile();stopped=true;await running;}};
}
// Cordis lifecycle. Only the configured profile may mount this plugin. The
// profile must provide its verified effective persistence root explicitly.
export async function apply(ctx, config) {
  if (!config.enabled) return;
  if (!ctx.sessions || !ctx.sessionPersistence) throw new Error('sessionPersistence and sessions required');
  const validated=await validateConfig(config,ctx.sessionPersistence.root);
  const bridge=createBridge(ctx,validated);
  ctx.on('session/created',bridge.mark);
  ctx.on('session/event',bridge.mark);
  ctx.on('session/disposed',bridge.closed);
  ctx.logger?.info?.('Loom trajectory bridge enabled: project '+validated.project+'; workspace '+validated.workspace+'; persistence '+validated.persistence+'; retention '+validated.retention);
  const timer=setInterval(()=>void bridge.reconcile().catch(()=>ctx.logger?.warn?.('Trajectory reconciliation failed; will retry.')),5000);
  ctx.on('dispose',async()=>{clearInterval(timer);await bridge.stop();});
  await bridge.reconcile();
  return bridge;
}

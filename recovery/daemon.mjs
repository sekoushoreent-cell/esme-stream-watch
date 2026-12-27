import fs from 'node:fs';import path from 'node:path';import os from 'node:os';import {setTimeout as sleep} from 'node:timers/promises';import {YouTube} from '../providers/youtube.mjs';import {atomic,load,validate,state,localHealth,repairLocal,event,now,viewingTarget} from './core.mjs';import {policy} from './adaptive.mjs';import {Engine} from './engine.mjs';import {localState,projectRows} from '../watch/projection.mjs';import {runtimeRoot,validateRuntime,watchFeeds,credentials} from '../config/runtime.mjs';
process.umask(0o077);
const root=runtimeRoot();
fs.mkdirSync(root,{recursive:true,mode:0o700});
const cfg=path.join(root,'config.json'),sp=path.join(root,'state.json'),status=path.join(root,'status.json'),log=path.join(root,'events.jsonl'),lock=path.join(root,'daemon.lock'),targetPath=path.join(root,'viewing-target.json');
function acquire(){try{fs.mkdirSync(lock,{mode:0o700});}catch(e){if(e.code!=='EEXIST')throw e;let owner;try{owner=load(path.join(lock,'owner.json'));}catch{throw Error('LOCK_OWNER_UNKNOWN');}try{process.kill(owner.pid,0);throw Error('INSTANCE_RUNNING');}catch(e){if(e.code!=='ESRCH')throw e;}fs.rmSync(lock,{recursive:true});fs.mkdirSync(lock,{mode:0o700});}atomic(path.join(lock,'owner.json'),{pid:process.pid,at:now()});}
acquire();const abort=new AbortController();for(const sig of ['SIGTERM','SIGINT'])process.on(sig,()=>abort.abort());process.on('exit',()=>{try{fs.rmSync(lock,{recursive:true});}catch{}});
let c,s,engine;
try{c=validateRuntime(load(cfg));policy(c);s=fs.existsSync(sp)?load(sp):state(c);if(s.schema!==1||!Array.isArray(s.history)||!Array.isArray(s.creates)||typeof s.failCounts!=='object'||typeof s.attempts!=='object'||s.configVersion!==c.version)throw Error('STATE_INVALID');}
catch{atomic(status,{schema:1,checkedAt:now(),pid:process.pid,phase:'CONFIGURATION_FAILURE',mode:'UNKNOWN',desired:'UNKNOWN',classification:'CONFIGURATION_FAILURE',evidence:['state/config invalid; no mutations'],local:{},remote:{verified:false,lifecycle:'unknown',feeds:[]},history:[],nativeDualFormat:'UNVERIFIED',permanentEndpoint:'NOT_DEPLOYED'});process.exit(1);}
const api=new YouTube(c.channel,{readOnly:c.mode==='OBSERVE',credentials});api.signal=abort.signal;
function save(){s.updatedAt=now();try{atomic(sp,s);}catch(e){if(engine)engine.persistPending=true;throw e;}}
function guard(){if(abort.signal.aborted)throw Error('SHUTDOWN');const latest=validateRuntime(load(cfg));policy(latest);if(latest.desired!=='LIVE'||latest.mode!==c.mode||latest.version!==c.version||JSON.stringify(watchFeeds(latest))!==JSON.stringify(watchFeeds(c))||JSON.stringify(latest.feeds)!==JSON.stringify(c.feeds)||latest.channel!==c.channel)throw Error('MAINTENANCE_OR_CONFIG_CHANGED');}
function trace(action,extra={}){const e=event(s,'adaptive',extra.classification??s.phase,action,[], 'OBSERVED',{incidentID:s.adaptiveIncident?.id??null,quotaUnits:s.quotaCalls??0,apiRequests:s.adaptiveApiRequests??0,...extra});try{if(fs.existsSync(log)&&fs.statSync(log).size>2*1024*1024){fs.rmSync(log+'.2',{force:true});if(fs.existsSync(log+'.1'))fs.renameSync(log+'.1',log+'.2');fs.renameSync(log,log+'.1');}fs.appendFileSync(log,JSON.stringify(e)+'\n',{mode:0o600});}catch{}}
function day(){return new Intl.DateTimeFormat('en-CA',{timeZone:'America/Los_Angeles',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());}
api.allowUnits=cost=>{
 if(abort.signal.aborted)return false;
 if(s.quotaDay!==day()){s.quotaDay=day();s.quotaCalls=0;s.adaptiveApiRequests=0;}
 if((s.quotaCalls??0)+cost>c.apiCallsPerDay)return false;
 s.quotaCalls=(s.quotaCalls??0)+cost;s.adaptiveApiRequests=(s.adaptiveApiRequests??0)+1;
 // Reserve before dispatch so a crash cannot erase an attempted request from the budget.
 save();return true;
};
let lastD={kind:'STARTING',evidence:[]};
function publish(d=lastD,remote=engine.remote,local=engine.local){const obs=remote.broadcast?.status?.lifeCycleStatus??'unknown';const health=(remote.streams??[]).map(x=>({id:x.id,ingestion:x.status?.streamStatus??'unknown',health:x.status?.healthStatus?.status??'unknown'}));
 const fault=engine.localSuspect;const phase=s.phase==='HEALTHY'&&fault?'DEGRADED':s.phase;
 atomic(status,{schema:1,monitoringPolicy:'adaptive-v1',checkedAt:now(),remoteCheckedAt:remote.checkedAt??null,pid:process.pid,phase,mode:c.mode,desired:c.desired,classification:fault&&phase==='DEGRADED'?fault.key:d.kind,evidence:d.evidence,local,remote:{verified:remote.ok,lifecycle:obs,feeds:health},broadcastID:s.broadcastID??null,lastVerifiedLiveID:s.lastVerifiedLiveID??null,lastVerifiedURL:s.lastVerifiedURL??null,lastVerifiedAt:s.lastVerifiedAt??null,retryAt:s.retryAt??s.remoteRetryAt??null,remoteRetryAt:s.remoteRetryAt??null,operation:s.operation??null,attempts:s.attempts??{},history:s.history.slice(-20),nativeDualFormat:'UNVERIFIED',permanentEndpoint:'NOT_DEPLOYED',lastRecovery:s.lastRecovery??null,quota:{units:s.quotaCalls??0,requests:s.adaptiveApiRequests??0,limit:c.apiCallsPerDay},policy:engine.p});}
async function commit(d,remote,local){
 lastD=d;const started=performance.now();save();let old;try{old=load(targetPath);}catch{}
 const target=viewingTarget(s,remote,old);if(target!==old){atomic(targetPath,target);trace('viewing_target_updated',{broadcastID:target.videoID??null,available:target.available,persistenceMs:performance.now()-started});}
 publish(d,remote,local);
 // Inventory is refreshed by the normal API read, never used for recovery from disk.
 // Projection uses the actual inventory age; no timestamp refresh can conceal a stale inventory.
 try{if(remote.ok&&engine.inventory&&performance.now()-engine.inventoryAt<=engine.p.watchInventorySeconds*1000+10000){
  const list=engine.inventory.filter(x=>x.id!==remote.broadcast?.id);if(remote.broadcast)list.push(remote.broadcast);
  const channels=watchFeeds(c);const localWatch=await Promise.all(channels.map(f=>localState(f,abort.signal)));const snapshot={schema:1,channel:c.channel,checkedAt:new Date(Date.now()-(performance.now()-engine.inventoryAt)).toISOString(),authorization:'verified',expiresAt:api.refreshExpiresAt,broadcastsVerified:true,ingestionVerified:channels.every(f=>remote.streams?.some(x=>x.id===f.stream)),rows:projectRows(localWatch,list,true,remote.streams,channels)};
  atomic(path.join(root,'shared-watch.json'),snapshot);
 }}catch{trace('watch_projection_unavailable');}
}
engine=new Engine({config:c,state:s,api,save,commit,guard,repair:repairLocal,trace});
async function localLoop(){
 let prev={};
 while(!abort.signal.aborted){const started=performance.now();const feeds=c.feeds;const samples=Object.fromEntries(await Promise.all(feeds.map(async f=>[f.id,await localHealth(f,prev[f.id],abort.signal)])));if(abort.signal.aborted)break;prev=samples;engine.localSample(samples);try{publish();}catch{}
 try{await sleep(Math.max(0,engine.p.localSeconds*1000-(performance.now()-started)),undefined,{signal:abort.signal});}catch{break;}
 }
}
const localTask=localLoop();
try{
 while(!abort.signal.aborted){
  try{const next=validateRuntime(load(cfg));policy(next);if(next.version!==s.configVersion||next.channel!==c.channel||next.mode!==c.mode||JSON.stringify(watchFeeds(next))!==JSON.stringify(watchFeeds(c))||JSON.stringify(next.feeds)!==JSON.stringify(c.feeds))throw Error('RESTART_CONFIGURATION_REQUIRED');c=next;s.desired=c.desired;engine.updateConfig(c);if(engine.localAt>-Infinity)await engine.tick();}
  catch{try{publish({kind:'CONFIGURATION_FAILURE',evidence:['configuration or persistence check failed; no further actions']});}catch{}}
  try{await sleep(250,undefined,{signal:abort.signal});}catch{break;}
 }
}finally{
 abort.abort();await localTask;s.phase='STOPPED';try{save();publish({kind:'STOPPED',evidence:['daemon terminated']});}catch{}
}

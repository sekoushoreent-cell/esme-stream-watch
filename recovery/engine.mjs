import {diagnose,replace,externalDelay,actionAllowed,event,now,safeID} from './core.mjs';
import {policy,observeTermination,observeFault,nextDelay,localFault} from './adaptive.mjs';
import {watchFeeds} from '../config/runtime.mjs';
import {randomUUID} from 'node:crypto';
const wall=()=>Date.now(), mono=()=>performance.now();
export class Engine{
 constructor({config,state,api,save,commit,repair,guard,trace=()=>{},clock=mono,wallClock=wall,replaceFn=replace}){
  Object.assign(this,{c:config,s:state,api,save,commit,repair,guard,trace,clock,wallClock,replaceFn});
  this.p=policy(config);this.local={};this.localAt=-Infinity;this.remote={ok:false};this.termination=null;this.localSuspect=null;this.remoteSuspect=null;this.due=0;this.inventory=null;this.inventoryAt=-Infinity;this.activeSince=clock();this.persistPending=false;this.inFlight=false;this.lastLocalKind=null;
 }
 updateConfig(c){this.c=c;this.p=policy(c);if(c.desired!=='LIVE'){this.termination=null;this.localSuspect=null;this.remoteSuspect=null;}}
 localSample(values,t=this.clock()){
  this.local=values;this.localAt=t;const d=localFault(this.c,values),k=d?d.kind+':'+d.feed:null;
  if(k!==this.lastLocalKind){this.trace('local_classification',{classification:k??'LOCAL_OK'});this.lastLocalKind=k;}
  const prev=this.localSuspect;this.localSuspect=observeFault(prev,k,t,this.p,this.c.confirmations);
  // Require a fresh remote reconciliation before local repair. Do not poll on each local check.
  if(this.localSuspect?.confirmed&&!prev?.confirmed&&this.c.desired==='LIVE'&&!this.s.operation&&!this.blocked())this.due=Math.min(this.due,t);
 }
 blocked(){return Math.max(Date.parse(this.s.remoteRetryAt)||0,Date.parse(this.s.retryAt)||0)>this.wallClock();}
 schedule(ms){this.due=this.clock()+Math.max(0,ms);}
 retry(code,external=false){
  const s=this.s;const field=external?'externalFailures':'adaptiveActionFailures';s[field]=(s[field]??0)+1;
  const delay=externalDelay(code,s[field],Math.floor(Math.random()*30));
  const until=new Date(this.wallClock()+delay*1000).toISOString();
  if(external){s.remoteRetryAt=until;s.remoteFailure=code;}else{s.retryAt=until;}
  this.trace('retry_backoff',{classification:code,delaySeconds:delay});this.schedule(delay*1000);
 }
 cap(key){const cap=actionAllowed(this.s.actionAttempts,key,this.wallClock());this.s.actionAttempts=cap.entries;if(!cap.allowed){this.s.retryAt=new Date(this.wallClock()+3600000).toISOString();this.schedule(3600000);return false;}this.s.actionAttempts.push({key,at:now()});return true;}
 async finish(d){this.persistPending=true;await this.commit(d,this.remote,this.local);this.persistPending=false;}
 async tick(){
  if(this.inFlight||this.clock()<this.due)return false;this.inFlight=true;
  try{
   if(this.persistPending){await this.finish({kind:'PERSISTENCE_RETRY',evidence:['retry durable state and target before remote actions']});this.schedule(0);return true;}
   const c=this.c,s=this.s,p=this.p,t=this.clock();
   if(Date.parse(s.remoteRetryAt)>this.wallClock()){this.remote={ok:false,error:s.remoteFailure??'API_UNAVAILABLE'};this.schedule(Date.parse(s.remoteRetryAt)-this.wallClock());await this.finish({kind:this.remote.error,evidence:['external backoff active']});return true;}
   if(s.operation&&c.desired==='LIVE'&&c.mode!=='OBSERVE'){
    if(Date.parse(s.retryAt)>this.wallClock()){this.schedule(Date.parse(s.retryAt)-this.wallClock());return false;}
    await this.recover();return true;
   }
   let b,streams;
   try{
    // A full fresh inventory substitutes for the ordinary tracked-ID GET when due; confirmation always uses tracked ID.
    if(!this.termination&&t-this.inventoryAt>=p.watchInventorySeconds*1000){
     try{this.inventory=await this.api.broadcasts(5);this.inventoryAt=this.clock();b=this.inventory.find(x=>x.id===s.broadcastID);}
     catch(err){if(err.code!=='INCOMPLETE_RECONCILIATION')throw err;this.inventory=null;this.inventoryAt=this.clock();}
    }
    if(!b&&s.broadcastID)b=await this.api.broadcast(s.broadcastID);
    const ids=[...new Set([...c.feeds.map(f=>f.stream),...watchFeeds(c).map(f=>f.stream)])];
    streams=await this.api.streams(ids);
    if(b&&(b.id!==s.broadcastID||b.contentDetails?.boundStreamId!==c.feeds[0].stream))throw Error('WRONG_STREAM_BINDING');
    if(!Array.isArray(streams)||!c.feeds.every(f=>streams.some(x=>x.id===f.stream)))throw Error('INCOMPLETE_STREAM_STATUS');
    this.remote={ok:true,broadcast:b,streams,checkedAt:now(),requestID:randomUUID()};
    s.externalFailures=0;s.remoteRetryAt=null;s.remoteFailure=null;
   }catch(err){
    this.termination=null;this.remoteSuspect=null;const code=err.code??(err.message==='WRONG_STREAM_BINDING'?'WRONG_STREAM_BINDING':'API_UNAVAILABLE');this.remote={ok:false,error:code};s.phase=code;this.retry(code,true);await this.finish({kind:code,evidence:['no authoritative observation; preserve broadcast']});return true;
   }
   const d=diagnose(c,s,this.local,this.remote);const prior=this.termination;
   const term=observeTermination(prior,this.remote,s.broadcastID,this.clock(),p);this.termination=term.confirmation;
   if(this.termination&&!prior){s.adaptiveIncident={id:randomUUID(),broadcastID:s.broadcastID,detectedAt:now()};this.trace('termination_detected',{broadcastID:s.broadcastID,requestID:this.remote.requestID,incidentID:s.adaptiveIncident.id});}
   if(term.confirmed&&!prior?.confirmed){if(s.adaptiveIncident)s.adaptiveIncident.confirmedAt=now();this.trace('termination_confirmed',{broadcastID:s.broadcastID,confirmationMs:this.termination.confirmedAt-this.termination.firstAt});}
   const rd=d.level&&d.level<3&&(d.kind==='YOUTUBE_INGESTION_FAILURE'||d.kind==='INGESTION_INACTIVE')?d.kind+':'+d.feed:null;
   this.remoteSuspect=observeFault(this.remoteSuspect,rd,this.clock(),p,c.confirmations);
   if(c.desired!=='LIVE'){s.phase=c.desired;this.termination=null;}
   else if(c.mode==='OBSERVE'){s.phase=d.kind==='HEALTHY'?'HEALTHY':'DEGRADED';}
   else if(term.confirmed&&!localFault(c,this.local)&&c.feeds.every(f=>this.local[f.id]?.publisher==='running'&&(c.mode!=='PRODUCTION'||this.local[f.id]?.outputProgress===true))&&this.localAt>-Infinity&&this.clock()-this.localAt<25000&&!this.blocked()){
    if(this.cap('broadcast')){s.phase='REPLACING_BROADCAST';this.activeSince=this.clock();if(s.adaptiveIncident)s.adaptiveIncident.recoveryStartedAt=now();this.trace('recovery_started',{broadcastID:s.broadcastID});await this.recover(this.remote.broadcast);return true;}
    s.phase='RETRY_BACKOFF';await this.finish(d);return true;
   }else if(c.mode==='PRODUCTION'&&!this.blocked()&&!(Date.parse(s.localRepairAt)>this.wallClock())&&this.remote.broadcast&&['live','complete'].includes(this.remote.broadcast.status?.lifeCycleStatus)&&((this.localSuspect?.confirmed&&localFault(c,this.local))||this.remoteSuspect?.confirmed)){
    const actual=localFault(c,this.local)??d; if(actual.level>0&&actual.level<3&&this.cap(actual.feed)){
     this.guard();const key=actual.kind+':'+actual.feed,n=(s.attempts[key]??0)+1;s.attempts[key]=n;s.localRepairAt=new Date(this.wallClock()+Math.min(3600,30*2**Math.min(n,7))*1000).toISOString();this.save();this.repair(c.feeds.find(f=>f.id===actual.feed),actual.level===1&&n>=3?2:actual.level);s.phase='VERIFYING';this.trace('local_repair_requested',{classification:actual.kind,feed:actual.feed});
    }
   }else if(d.kind==='HEALTHY'){s.phase='HEALTHY';s.lastVerifiedLiveID=s.broadcastID;s.lastVerifiedURL='https://www.youtube.com/watch?v='+s.broadcastID;s.lastVerifiedAt=now();s.attempts={};s.retryAt=null;}
   else s.phase=this.termination&&!term.confirmed?'CONFIRMING_TERMINATION':'DEGRADED';
   this.schedule(nextDelay(p,{confirmation:this.termination,now:this.clock()}));
   await this.finish(d);return true;
  }catch(err){
   // Never send another API request before retrying a failed state/target commit.
   this.persistPending=true;this.schedule(this.p.activeSeconds*1000);this.trace('cycle_blocked',{code:err.code??'PERSISTENCE_OR_ACTION_FAILURE'});return false;
  }finally{this.inFlight=false;}
 }
 async recover(original){
  const s=this.s;let verified=null;
  try{
   const done=await this.replaceFn(this.c,s,this.api,this.save,this.guard,{original,trace:(k,v)=>this.trace(k,v),verified:(b,ingest)=>{
    if(this.clock()-this.localAt>25000||!this.c.feeds.every(f=>this.local[f.id]?.controller&&this.local[f.id]?.hlsReady&&this.local[f.id]?.publisher==='running'&&(this.c.mode!=='PRODUCTION'||this.local[f.id]?.outputProgress===true)))throw Error('WAITING_FOR_LOCAL_OUTPUT');verified={b,ingest};if(s.adaptiveIncident)s.adaptiveIncident.verifiedAt=now();this.trace('live_verified',{broadcastID:b.id});
   }});
   if(done){
    if(!verified)throw Error('LIVE_EVIDENCE_MISSING');
    this.remote={ok:true,broadcast:verified.b,streams:[{id:this.c.feeds[0].stream,status:verified.ingest}],checkedAt:now(),requestID:randomUUID()};
    s.phase='HEALTHY';s.retryAt=null;s.remoteRetryAt=null;s.externalFailures=0;s.adaptiveActionFailures=0;s.attempts={};this.termination=null;this.schedule(this.p.normalSeconds*1000);
    const persistStart=this.clock();await this.finish({kind:'HEALTHY',evidence:['replacement verified live, healthy ingest, advancing local publisher']});
    if(s.adaptiveIncident)s.adaptiveIncident.committedAt=now();this.trace('state_and_target_committed',{broadcastID:s.broadcastID,persistenceAndProjectionMs:this.clock()-persistStart,incidentID:s.adaptiveIncident?.id??null});this.save();return;
   }
   s.phase='VERIFYING';s.retryAt=null;s.remoteRetryAt=null;s.externalFailures=0;this.schedule(nextDelay(this.p,{operation:s.operation,now:this.clock(),activeSince:this.activeSince}));
   await this.finish({kind:'REPLACING_BROADCAST',evidence:['awaiting authoritative lifecycle verification']});
  }catch(err){
   if(this.persistPending)throw err;
   const code=err.code??err.message;
   if(['WAITING_FOR_HEALTHY_INGESTION','WAITING_FOR_LOCAL_OUTPUT'].includes(code)){
    const fault=localFault(this.c,this.local);
    if(this.c.mode==='PRODUCTION'&&fault&&this.localSuspect?.confirmed&&!(Date.parse(s.localRepairAt)>this.wallClock())){
     const cap=actionAllowed(s.actionAttempts,fault.feed,this.wallClock());s.actionAttempts=cap.entries;
     if(cap.allowed){const key=fault.kind+':'+fault.feed,n=(s.attempts[key]??0)+1;s.attempts[key]=n;s.actionAttempts.push({key:fault.feed,at:now()});s.localRepairAt=new Date(this.wallClock()+Math.min(3600,30*2**Math.min(n,7))*1000).toISOString();this.save();this.guard();this.repair(this.c.feeds.find(f=>f.id===fault.feed),fault.level===1&&n>=3?2:fault.level);this.trace('local_repair_during_recovery',{classification:fault.kind,feed:fault.feed});}
    }
    s.phase='VERIFYING';s.retryAt=null;s.remoteRetryAt=null;s.externalFailures=0;this.schedule(nextDelay(this.p,{operation:s.operation,now:this.clock(),activeSince:this.activeSince}));}
   else{s.phase='RETRY_BACKOFF';const external=Boolean(err.code&&['API_UNAVAILABLE','QUOTA_EXHAUSTED','AUTHORIZATION_REQUIRED','AUTHORIZATION_RETRY','WRONG_CHANNEL'].includes(err.code));this.retry(err.code??'ACTION_NOT_VERIFIED',external);if(external)this.remote={ok:false,error:err.code};}
   await this.finish({kind:this.remote.ok?'REPLACING_BROADCAST':(this.remote.error??'REPLACING_BROADCAST'),evidence:['operation retained; '+(['WAITING_FOR_HEALTHY_INGESTION','WAITING_FOR_LOCAL_OUTPUT'].includes(code)?code:'retry or reconciliation required')]});
  }
 }
}

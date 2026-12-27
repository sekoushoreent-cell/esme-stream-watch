import fs from 'node:fs';import path from 'node:path';import crypto from 'node:crypto';import {execFileSync} from 'node:child_process';
export const now=()=>new Date().toISOString();
export const id=()=>crypto.randomUUID();
export const atomic=(p,x)=>{const t=p+'.'+id()+'.tmp';try{const fd=fs.openSync(t,'wx',0o600);try{fs.writeFileSync(fd,JSON.stringify(x,null,2)+'\n');fs.fsyncSync(fd);}finally{fs.closeSync(fd);}fs.renameSync(t,p);}finally{try{fs.unlinkSync(t);}catch{}}};
export const load=(p)=>JSON.parse(fs.readFileSync(p,'utf8'));
export const safeID=v=>typeof v==='string'&&/^[\w-]{11}$/.test(v);
export function validate(c){
 if(c.schema!==1||!['OBSERVE','TEST','PRODUCTION'].includes(c.mode)||!['LIVE','STOPPED','MAINTENANCE'].includes(c.desired)||!/^UC[\w-]{22}$/.test(c.channel)||!Array.isArray(c.feeds)||c.feeds.length<1||!c.feeds.every(f=>typeof f.id==='string'&&/^[\w-]+$/.test(f.stream)&&Number.isInteger(f.port)))throw Error('CONFIGURATION_FAILURE');
 if(c.mode==='PRODUCTION'&&(!c.productionApproved||c.visibility!=='public'||!c.thumbnail||!fs.existsSync(c.thumbnail)||!c.title||!c.description))throw Error('PRODUCTION_NOT_AUTHORIZED');
 if(c.mode==='TEST'&&(c.visibility!=='unlisted'||c.feeds.some(x=>x.production!==false)))throw Error('TEST_ISOLATION_REQUIRED');
 if(c.mode!=='OBSERVE'&&!safeID(c.seedBroadcast))throw Error('EXPLICIT_SEED_REQUIRED');
 if(!Number.isInteger(c.intervalSeconds)||c.intervalSeconds<20||!Number.isInteger(c.confirmations)||c.confirmations<2||!Number.isInteger(c.maxCreatesPerDay)||c.maxCreatesPerDay<1||c.maxCreatesPerDay>10)throw Error('CONFIGURATION_FAILURE');
 return c;
}
export function state(c){return {schema:1,configVersion:c.version,desired:c.desired,phase:'STARTING',broadcastID:c.seedBroadcast??null,lastVerifiedLiveID:null,lastVerifiedURL:null,lastVerifiedAt:null,operation:null,attempts:{},failCounts:{},retryAt:null,creates:[],history:[],previous:{},updatedAt:now(),lastRecovery:null};}
export function event(s,component,classification,action,evidence,outcome,extra={}){const e={timestamp:now(),eventID:id(),operationID:s.operation?.id??null,component,classification,action,evidence,outcome,...extra};s.history=[...s.history,e].slice(-120);return e;}
export function diagnose(c,s,local,remote){
 if(c.desired!=='LIVE')return {kind:c.desired,level:0,evidence:['desired state '+c.desired]};
 if(!remote.ok)return {kind:remote.error??'API_UNAVAILABLE',level:0,evidence:['remote lifecycle not verified; preserve existing broadcast']};
 const b=remote.broadcast, lifecycle=b?.status?.lifeCycleStatus;
 if(!b)return {kind:'UNKNOWN',level:0,evidence:['tracked broadcast not returned; no confirmed termination']};
 if(['revoked'].includes(lifecycle))return {kind:'AUTHORIZATION_REQUIRED',level:0,evidence:['broadcast revoked by administrator']};
 for(const f of c.feeds){
  const l=local[f.id],r=remote.streams.find(x=>x.id===f.stream);
  if(!l?.controller)return {kind:'CONTROLLER_FAILURE',level:2,feed:f.id,evidence:['controller status or HLS endpoint unavailable']};
  if(!l.hlsReady||l.progress===false)return {kind:'CONTENT_ENGINE_STALLED',level:2,feed:f.id,evidence:['HLS missing or media sequence not advancing']};
  if(l.publisher==='running'&&l.outputProgress===false)return {kind:'ENCODER_OUTPUT_STALLED',level:1,feed:f.id,evidence:['publisher still running; output timestamps or frames not advancing; HLS advancing']};
  if(l.publisher==='stopped')return {kind:'ENCODER_FAILURE',level:1,feed:f.id,evidence:['controller reports publisher stopped; existing controller retry remains active']};
  if(lifecycle==='live'&&r?.status?.streamStatus==='active'&&r.status?.healthStatus?.status==='bad'&&l.progress===true)return {kind:'YOUTUBE_INGESTION_FAILURE',level:1,feed:f.id,evidence:['HLS media sequence advances; remote active ingestion reports bad health']};
  if(lifecycle==='live'&&r?.status?.streamStatus==='inactive')return {kind:'INGESTION_INACTIVE',level:1,feed:f.id,evidence:['HLS progressing but remote ingestion inactive']};
 }
 if(lifecycle==='complete')return {kind:'BROADCAST_TERMINATED',level:3,evidence:['tracked broadcast lifecycle complete; no in-place transition']};
 if(lifecycle==='live'&&c.feeds.every(f=>remote.streams.some(x=>x.id===f.stream&&x.status?.streamStatus==='active'&&['good','ok'].includes(x.status?.healthStatus?.status))&&local[f.id]?.progress===true&&local[f.id]?.publisher==='running'&&(c.mode!=='PRODUCTION'||local[f.id]?.outputProgress===true)))return {kind:'HEALTHY',level:0,evidence:['live lifecycle, healthy ingestion, local HLS advancing']};
 if(lifecycle==='live')return {kind:'INGESTION_DEGRADED',level:0,evidence:['live but ingestion health or frame progression insufficient; no destructive action']};
 return {kind:'RECONCILING',level:0,evidence:['pending/intermediate lifecycle '+lifecycle]};
}
export async function localHealth(f,prev,signal){
 try{
  const [a,b]=await Promise.all(['/status','/live.m3u8'].map(x=>fetch('http://127.0.0.1:'+f.port+x,{signal:signal?AbortSignal.any([signal,AbortSignal.timeout(4000)]):AbortSignal.timeout(4000),redirect:'error'})));
  if(!a.ok)return {controller:false};const j=await a.json();
  const h=b.ok?await b.text():'',m=h.match(/#EXT-X-MEDIA-SEQUENCE:(\d+)/),seq=m?Number(m[1]):null;
  const telemetry=j.publisher_progress?.[f.publisher],frame=Number.isSafeInteger(telemetry?.frame)?telemetry.frame:null,outTime=Number.isSafeInteger(telemetry?.out_time_us)?telemetry.out_time_us:null,age=Number.isFinite(telemetry?.age_seconds)?telemetry.age_seconds:null;
  const outputProgress=age!==null&&age>20?false:frame!==null&&outTime!==null&&Number.isInteger(prev?.frame)&&Number.isInteger(prev?.outTime)&&frame>=prev.frame&&outTime>=prev.outTime?frame>prev.frame&&outTime>prev.outTime: null;
  return {frame,outTime,outputAge:age,outputProgress,controller:j.running===true,hlsReady:j.hls_ready===true&&seq!==null,sequence:seq,progress:seq!==null&&Number.isInteger(prev?.sequence)&&seq>=prev.sequence?seq>prev.sequence:null,publisher:['running','stopped'].includes(j.publishers?.[f.publisher])?j.publishers[f.publisher]:'unknown',preparedClips:Number.isSafeInteger(j.prepared_clips)?j.prepared_clips:null};
 }catch{return {controller:false};}
}
export function repairLocal(f,level){
 const uid=process.getuid(),label='gui/'+uid+'/'+f.label;
 if(!['io.esme.streamwatch.horizontal','io.esme.streamwatch.vertical'].includes(f.label))throw Error('UNAPPROVED_SERVICE');
 if(level===2){try{execFileSync('/bin/launchctl',['kill','SIGTERM',label],{stdio:'ignore',timeout:10000});}catch{execFileSync('/bin/launchctl',['kickstart',label],{stdio:'ignore',timeout:10000});}return;}
 const out=execFileSync('/bin/launchctl',['print',label],{encoding:'utf8',timeout:5000});
 const p=out.match(/^\s*pid = (\d+)\s*$/m);if(!p)throw Error('CONTROLLER_UNAVAILABLE');
 let children;try{children=execFileSync('/usr/bin/pgrep',['-P',p[1]],{encoding:'utf8',timeout:5000}).trim().split(/\s+/);}catch{return;}
 // Select only the existing publisher: verify parent, executable and local input; never output its argv.
 for(const child of children){if(!/^\d+$/.test(child))continue;let line;try{line=execFileSync('/bin/ps',['-ww','-o','ppid=,comm=,args=','-p',child],{encoding:'utf8',timeout:5000});}catch{continue;}
  if(line.trim().startsWith(p[1]+' ')&&line.includes('/ffmpeg')&&line.includes('http://127.0.0.1:'+f.port+'/live.m3u8'))process.kill(Number(child),'SIGTERM');
 }
}
export async function replace(c,s,api,save,guard=()=>{},hooks={}){
 const original=s.operation?null:(hooks.original??await api.broadcast(s.broadcastID));
 if(original?.status?.lifeCycleStatus!=='complete'&&!s.operation)throw Error('NO_CONFIRMED_TERMINATION');
 const stream=c.feeds[0].stream;
 if(!s.operation){
  hooks.trace?.('reconciliation_started');const all=await api.broadcasts();
  if(all.some(b=>b.contentDetails?.boundStreamId===stream&&b.status?.lifeCycleStatus!=='complete'&&b.status?.lifeCycleStatus!=='revoked'))throw Error('UNOWNED_PENDING_OR_LIVE');
  const r=await api.streams([stream]);if(r.length!==1||r[0].contentDetails?.isReusable!==true)throw Error('STREAM_NOT_REUSABLE');
  s.creates=s.creates.filter(t=>Date.now()-Date.parse(t)<86400000);if(s.creates.length>=c.maxCreatesPerDay)throw Error('CREATE_LIMIT');
  s.operation={id:id(),stage:'INTENT',previousID:s.broadcastID,createdAt:now(),replacementID:null};save();
 }
 const op=s.operation;
 if(op.stage==='INTENT'){
  // Persist before sending; never blindly retry an uncertain insert.
  guard();op.stage='INSERT_UNCERTAIN';s.creates.push(now());save();
  const r=await api.create(c,op.id);if(!safeID(r.id))throw Error('WRITE_UNCERTAIN');op.replacementID=r.id;op.stage='CREATED';save();hooks.trace?.('created',{replacementID:op.replacementID});
 }
 if(op.stage==='INSERT_UNCERTAIN'){
  const matches=(await api.broadcasts()).filter(b=>b.snippet?.description?.endsWith('Recovery reference: '+op.id)&&b.status?.privacyStatus===c.visibility);
  if(matches.length!==1)throw Error('INSERT_UNCERTAIN');op.replacementID=matches[0].id;op.stage='CREATED';save();
 }
 let b=await api.broadcast(op.replacementID);if(!b||b.status?.privacyStatus!==c.visibility)throw Error('REPLACEMENT_IDENTITY_UNKNOWN');
 if(b.contentDetails?.boundStreamId&&b.contentDetails.boundStreamId!==stream)throw Error('WRONG_STREAM_BINDING');
 if(!b.contentDetails?.boundStreamId){const conflicts=(await api.broadcasts()).filter(x=>x.id!==b.id&&x.contentDetails?.boundStreamId===stream&&!['complete','revoked'].includes(x.status?.lifeCycleStatus));if(conflicts.length)throw Error('UNOWNED_PENDING_OR_LIVE');guard();await api.bind(b.id,stream);hooks.trace?.('stream_bound',{replacementID:b.id});b=await api.broadcast(b.id);if(b?.contentDetails?.boundStreamId!==stream)throw Error('BIND_UNVERIFIED');}
 if(b.contentDetails.enableAutoStop!==false||b.contentDetails.enableAutoStart!==false||b.contentDetails.enableDvr!==true||b.contentDetails.monitorStream?.enableMonitorStream!==false)throw Error('SETTINGS_UNVERIFIED');
 if(c.thumbnail&&!op.thumbnailSet){guard();await api.thumbnail(b.id,fs.readFileSync(c.thumbnail));op.thumbnailSet=true;save();}
 const ingest=(await api.streams([stream]))[0]?.status;
 if(ingest?.streamStatus!=='active'||!['good','ok'].includes(ingest.healthStatus?.status))throw Error('WAITING_FOR_HEALTHY_INGESTION');
 if(b.status.lifeCycleStatus==='ready'){
  if(op.transitionRequestedAt&&Date.now()-Date.parse(op.transitionRequestedAt)<30000)return false;
  if((op.transitionAttempts??0)>=4)throw Error('TRANSITION_RETRY_LIMIT');
  guard();op.transitionRequestedAt=now();op.transitionAttempts=(op.transitionAttempts??0)+1;op.stage='TRANSITIONING';save();hooks.trace?.('transition_requested',{replacementID:b.id});await api.transition(b.id,'live');save();return false;
 }
 if(b.status.lifeCycleStatus==='liveStarting')return false;
 if(b.status.lifeCycleStatus!=='live')throw Error('UNEXPECTED_LIFECYCLE');
 hooks.verified?.(b,ingest);s.broadcastID=b.id;s.lastVerifiedLiveID=b.id;s.lastVerifiedURL='https://www.youtube.com/watch?v='+b.id;s.lastVerifiedAt=now();s.lastRecovery=now();
 event(s,'youtube','BROADCAST_TERMINATED','replace_broadcast',['previous complete','verified binding and settings','healthy ingestion','replacement live'],'RECOVERED_WITH_LIMITATIONS',{previousID:op.previousID,replacementID:b.id,nativeDualFormat:'UNVERIFIED'});s.operation=null;save();return true;
}

export function viewingTarget(s,remote,previous){
 if(!s.lastVerifiedLiveID||!safeID(s.lastVerifiedLiveID)||!s.lastVerifiedAt)return previous??{schema:1,revision:0,available:false,reason:'NO_VERIFIED_BROADCAST'};
 if(previous?.verifiedAt&&Date.parse(s.lastVerifiedAt)<Date.parse(previous.verifiedAt))return previous;
 if(previous?.available===false&&previous.videoID===s.lastVerifiedLiveID&&(!remote.ok||remote.broadcast?.id!==s.lastVerifiedLiveID))return previous;
 const unavailable=remote.ok&&remote.broadcast?.id===s.lastVerifiedLiveID&&remote.broadcast?.status?.lifeCycleStatus==='complete';
 const target={schema:1,revision:(previous?.revision??0)+1,available:!unavailable,videoID:s.lastVerifiedLiveID,url:'https://www.youtube.com/watch?v='+s.lastVerifiedLiveID,verifiedAt:s.lastVerifiedAt,validUntil:new Date(Date.parse(s.lastVerifiedAt)+600000).toISOString(),reason:unavailable?'BROADCAST_ENDED':'LAST_VERIFIED_LIVE'};
 if(previous&&['available','videoID','verifiedAt','reason'].every(k=>previous[k]===target[k]))return previous;
 return target;
}

export function externalDelay(code,failures,jitter=0){
 const base=code==='AUTHORIZATION_REQUIRED'||code==='WRONG_CHANNEL'?900:code==='QUOTA_EXHAUSTED'?1800:30;
 return Math.min(3600,base*2**Math.min(Math.max(0,failures-1),7))+Math.max(0,Math.min(30,jitter));
}
export function actionAllowed(entries,key,at=Date.now(),limit=4){const kept=(entries??[]).filter(x=>at-Date.parse(x.at)<3600000);return {entries:kept,allowed:kept.filter(x=>x.key===key).length<limit};}

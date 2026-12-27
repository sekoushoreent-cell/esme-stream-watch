// Pure adaptive monitoring policies. Time arguments are monotonic milliseconds.
export function policy(c){
 const p={normalSeconds:60,localSeconds:5,terminationSeconds:5,terminationConfirmations:2,activeSeconds:5,watchInventorySeconds:120,ambiguousSeconds:240,activeWindowSeconds:180,...c.adaptive};
 for(const k of ['normalSeconds','localSeconds','terminationSeconds','activeSeconds','watchInventorySeconds','ambiguousSeconds','activeWindowSeconds'])if(!Number.isInteger(p[k])||p[k]<5||p[k]>3600)throw Error('ADAPTIVE_CONFIG_INVALID');
 if((!Number.isInteger(p.terminationConfirmations)||p.terminationConfirmations<2||p.terminationConfirmations>5)||p.ambiguousSeconds<Math.max(240,(c.confirmations-1)*c.intervalSeconds)||p.watchInventorySeconds>240||p.normalSeconds<30||p.activeWindowSeconds<30)throw Error('ADAPTIVE_CONFIG_INVALID');
 return p;
}
export function observeTermination(previous,observation,trackedID,t,p){
 // Caller supplies only a new completed API request. Never use shared watch data.
 if(!observation?.ok||observation.broadcast?.id!==trackedID||observation.broadcast?.status?.lifeCycleStatus!=='complete'||!observation.requestID)return {confirmation:null,confirmed:false};
 if(!previous||previous.id!==trackedID)return {confirmation:{id:trackedID,firstAt:t,lastAt:t,count:1,requestID:observation.requestID,confirmed:false},confirmed:false};
 if(previous.requestID===observation.requestID||t-(previous.lastAt??previous.firstAt)<p.terminationSeconds*1000)return {confirmation:previous,confirmed:previous.confirmed===true};
 const count=(previous.count??1)+1,confirmed=count>=p.terminationConfirmations;return {confirmation:{...previous,lastAt:t,count,requestID:observation.requestID,confirmed,confirmedAt:confirmed?t:null},confirmed};
}
export function observeFault(previous,key,t,p,minCount=3){
 if(!key)return null;
 if(previous?.key!==key)return {key,firstAt:t,count:1,confirmed:false};
 const count=previous.count+1;
 return {...previous,count,confirmed:count>=minCount&&t-previous.firstAt>=p.ambiguousSeconds*1000};
}
export function nextDelay(p,{operation,confirmation,blockedUntil=0,now=0,activeSince=now}={}){
 if(blockedUntil>now)return blockedUntil-now;
 if(operation)return (now-activeSince>=p.activeWindowSeconds*1000?p.normalSeconds:p.activeSeconds)*1000;
 if(confirmation&&!confirmation.confirmed)return Math.max(0,(confirmation.lastAt??confirmation.firstAt)+p.terminationSeconds*1000-now);
 return p.normalSeconds*1000;
}
export function localFault(c,local){
 for(const f of c.feeds){
  const l=local[f.id];
  if(!l?.controller)return {kind:'CONTROLLER_FAILURE',level:2,feed:f.id,evidence:['local controller unavailable']};
  if(!l.hlsReady||l.progress===false)return {kind:'CONTENT_ENGINE_STALLED',level:2,feed:f.id,evidence:['local HLS missing or sequence not advancing']};
  if(l.publisher==='running'&&l.outputProgress===false)return {kind:'ENCODER_OUTPUT_STALLED',level:1,feed:f.id,evidence:['local frame/output timestamp not advancing']};
  if(l.publisher==='stopped'||l.publisher==='unknown'&&l.preparedClips>0)return {kind:'ENCODER_FAILURE',level:1,feed:f.id,evidence:['publisher reported stopped']};
 }
 return null;
}
export function watchFresh(v,channel,now=Date.now()){
 return v?.schema===1&&v.channel===channel&&Number.isFinite(Date.parse(v.checkedAt))&&now-Date.parse(v.checkedAt)>=0&&now-Date.parse(v.checkedAt)<240000&&v.rows?.length===2;
}

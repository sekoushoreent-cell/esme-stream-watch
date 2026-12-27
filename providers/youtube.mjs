export class ApiError extends Error {constructor(code,status=0){super(code);this.code=code;this.status=status;}}
export class YouTube {
 constructor(channel,{readOnly=false,credentials=()=>({client_id:process.env.STREAMWATCH_YOUTUBE_CLIENT_ID,client_secret:process.env.STREAMWATCH_YOUTUBE_CLIENT_SECRET,refresh_token:process.env.STREAMWATCH_YOUTUBE_REFRESH_TOKEN})}={}){this.readOnly=readOnly;this.credentials=credentials;this.channel=channel;this.calls=0;this.units=0;this.expires=0;this.refreshExpiresAt=null;this.signal=null;}
 async auth(){
  if(this.token && Date.now()<this.expires-120000)return;
  try{
   const credentials=this.credentials();
   if(!credentials.client_id||!credentials.client_secret||!credentials.refresh_token)throw new ApiError('AUTHORIZATION_REQUIRED');
   const r=await fetch('https://oauth2.googleapis.com/token',{method:'POST',body:new URLSearchParams({...credentials,grant_type:'refresh_token'}),signal:this.signal?AbortSignal.any([this.signal,AbortSignal.timeout(12000)]):AbortSignal.timeout(12000),redirect:'error'});
   const g=await r.json();if(!r.ok||!g.access_token)throw new ApiError(g.error==='invalid_grant'?'AUTHORIZATION_REQUIRED':'API_UNAVAILABLE',r.status);
   const scopes=(g.scope??'').split(' ');if(!scopes.some(x=>['https://www.googleapis.com/auth/youtube.force-ssl','https://www.googleapis.com/auth/youtube',...(this.readOnly?['https://www.googleapis.com/auth/youtube.readonly']:[])].includes(x)))throw new ApiError('AUTHORIZATION_REQUIRED');
   if(Number.isFinite(g.refresh_token_expires_in)&&g.refresh_token_expires_in>=0)this.refreshExpiresAt=new Date(Date.now()+g.refresh_token_expires_in*1000).toISOString();this.token=g.access_token;this.expires=Date.now()+Number(g.expires_in||3600)*1000;
   const c=await this.raw('channels',{part:'id',mine:'true',fields:'items(id)'});
   if(c.items?.length!==1||c.items[0].id!==this.channel)throw new ApiError('WRONG_CHANNEL');
  }catch(e){this.token=null;throw e instanceof ApiError?e:new ApiError('API_UNAVAILABLE');}
 }
 async raw(resource,params,method='GET',body,upload=false){
  if(this.readOnly&&method!=='GET')throw new ApiError('READ_ONLY');
  const cost=resource==="thumbnails/set"?50:1;if(this.allowUnits&&!this.allowUnits(cost))throw new ApiError("QUOTA_EXHAUSTED");this.calls++;this.units+=cost;
  let r;try{
   const u=new URL('https://www.googleapis.com/'+(upload?'upload/':'')+'youtube/v3/'+resource);
   for(const [k,v] of Object.entries(params))u.searchParams.set(k,v);
   r=await fetch(u,{method,headers:{Authorization:'Bearer '+this.token,...(body?{'Content-Type':upload?'image/jpeg':'application/json'}:{})},body:body?(upload?body:JSON.stringify(body)):undefined,signal:this.signal?AbortSignal.any([this.signal,AbortSignal.timeout(15000)]):AbortSignal.timeout(15000),redirect:'error'});
  }catch{throw new ApiError(method==='GET'?'API_UNAVAILABLE':'WRITE_UNCERTAIN');}
  let d;try{d=await r.json();}catch{if(r.ok&&method!=='GET')throw new ApiError('WRITE_UNCERTAIN');throw new ApiError('API_UNAVAILABLE',r.status);}
  if(!r.ok){const reason=d.error?.errors?.[0]?.reason;
   if(r.status===401){this.token=null;throw new ApiError('AUTHORIZATION_RETRY',401);}
   if(['quotaExceeded','dailyLimitExceeded','rateLimitExceeded'].includes(reason)||r.status===429)throw new ApiError('QUOTA_EXHAUSTED',r.status);
   if(r.status>=500)throw new ApiError(method==='GET'?'API_UNAVAILABLE':'WRITE_UNCERTAIN',r.status);
   throw new ApiError(r.status===403?'FORBIDDEN':'API_REJECTED',r.status);
  }return d;
 }
 async call(...args){await this.auth();return this.raw(...args);}
 async broadcasts(maxPages=20){let all=[],next;for(let i=0;i<maxPages;i++){const r=await this.call('liveBroadcasts',{part:'id,snippet,status,contentDetails',mine:'true',broadcastType:'all',maxResults:'50',fields:'nextPageToken,items(id,snippet(title,description,scheduledStartTime,actualStartTime,actualEndTime),status(lifeCycleStatus,privacyStatus),contentDetails(boundStreamId,enableAutoStart,enableAutoStop,enableDvr,monitorStream(enableMonitorStream)))',...(next?{pageToken:next}:{})});if(!Array.isArray(r.items))throw new ApiError('API_UNAVAILABLE');all.push(...r.items);next=r.nextPageToken;if(!next)return all;}throw new ApiError('INCOMPLETE_RECONCILIATION');}
 async broadcast(id){const r=await this.call('liveBroadcasts',{part:'id,snippet,status,contentDetails',id,fields:'items(id,snippet(actualStartTime,actualEndTime,scheduledStartTime),status(lifeCycleStatus,privacyStatus),contentDetails(boundStreamId,enableAutoStart,enableAutoStop,enableDvr,monitorStream(enableMonitorStream)))'});return r.items?.[0]??null;}
 async streams(ids){const r=await this.call('liveStreams',{part:'id,status,contentDetails',id:ids.join(','),fields:'items(id,status(streamStatus,healthStatus(status,configurationIssues(type,severity))),contentDetails(isReusable))'});return r.items??[];}
 async create(c,marker){return this.call('liveBroadcasts',{part:'snippet,status,contentDetails',fields:'id,status(lifeCycleStatus,privacyStatus)'},'POST',{snippet:{title:c.title,description:c.description+'\n\nRecovery reference: '+marker,scheduledStartTime:new Date(Date.now()+60000).toISOString()},status:{privacyStatus:c.visibility},contentDetails:{enableAutoStart:false,enableAutoStop:false,enableDvr:true,monitorStream:{enableMonitorStream:false}}});}
 async bind(id,stream){return this.call('liveBroadcasts/bind',{part:'id,contentDetails,status',id,streamId:stream,fields:'id,contentDetails(boundStreamId),status(lifeCycleStatus)'},'POST');}
 async transition(id,status){return this.call('liveBroadcasts/transition',{part:'id,status',id,broadcastStatus:status,fields:'id,status(lifeCycleStatus)'},'POST');}
 async thumbnail(id,bytes){return this.call('thumbnails/set',{videoId:id,uploadType:'media'},'POST',bytes,true);}
}

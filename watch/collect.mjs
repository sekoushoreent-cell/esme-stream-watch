// Independent, read-only collector; never dispatches a provider write.
import fs from 'node:fs';
import path from 'node:path';
import {pathToFileURL} from 'node:url';
import {atomic,load} from '../recovery/core.mjs';
import {runtimeRoot,watchFeeds,validateRuntime,credentials} from '../config/runtime.mjs';
import {YouTube} from '../providers/youtube.mjs';
import {localState,projectRows} from './projection.mjs';
export function chooseShared(heartbeat,data,c,now=Date.now()){
 const hAge=now-Date.parse(heartbeat?.checkedAt),age=now-Date.parse(data?.checkedAt);
 const active=heartbeat?.monitoringPolicy==='adaptive-v1'&&hAge>=0&&hAge<300000&&heartbeat.phase!=='STOPPED';
 const fresh=active&&heartbeat?.remote?.verified!==false&&data?.channel===c.channel&&data.schema===1&&age>=0&&age<240000&&JSON.stringify(data.rows?.map(r=>r.id))===JSON.stringify(watchFeeds(c).map(f=>f.id));
 return {active,snapshot:fresh?data:null};
}
export async function collect(c,{api=new YouTube(c.channel,{readOnly:true,credentials}),readLocal=localState,shared=null,heartbeat=null}={}){
 validateRuntime(c);
 const selected=chooseShared(heartbeat,shared,c);if(selected.snapshot)return selected.snapshot;
 const channels=watchFeeds(c),local=await Promise.all(channels.map(f=>readLocal(f)));let authorization='unavailable',broadcasts=null,streams=null,complete=false;
 if(!selected.active){try{await api.auth();authorization='verified';const [b,s]=await Promise.allSettled([api.broadcasts(5),api.streams(channels.map(f=>f.stream))]);if(b.status==='fulfilled'){broadcasts=b.value;complete=true}if(s.status==='fulfilled'&&Array.isArray(s.value))streams=s.value;}catch(e){authorization=e.code==='WRONG_CHANNEL'?'wrongAccount':e.code==='AUTHORIZATION_REQUIRED'?'expired':'unavailable';}}
 return {schema:1,channel:c.channel,checkedAt:new Date().toISOString(),authorization,expiresAt:api.refreshExpiresAt??null,broadcastsVerified:complete,ingestionVerified:streams!==null,rows:projectRows(local,broadcasts,complete,streams,channels)};
}
async function main(){process.umask(0o077);const root=runtimeRoot();const c=validateRuntime(load(path.join(root,'config.json')));let shared,heartbeat;try{shared=load(path.join(root,'shared-watch.json'));heartbeat=load(path.join(root,'status.json'));}catch{}
 const data=await collect(c,{shared,heartbeat});atomic(path.join(root,'stream-watch.json'),data);console.log(JSON.stringify({checkedAt:data.checkedAt,authorization:data.authorization,rows:data.rows.map(({id,broadcast,ingestion,health,publisher})=>({id,broadcast,ingestion,health,publisher}))}));
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href)await main();

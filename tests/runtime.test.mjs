import test from 'node:test';
import assert from 'node:assert/strict';
import {validateRuntime} from '../config/runtime.mjs';
import {YouTube} from '../providers/youtube.mjs';
import {collect,chooseShared} from '../watch/collect.mjs';
const feed={id:'horizontal',label:'io.esme.streamwatch.horizontal',port:18877,publisher:'youtube',stream:'fixtureH',production:false};
const v={...feed,id:'vertical',label:'io.esme.streamwatch.vertical',port:18878,publisher:'youtube_vertical',stream:'fixtureV'};
const c={schema:1,version:1,mode:'OBSERVE',desired:'STOPPED',channel:'UC'+'A'.repeat(22),seedBroadcast:null,visibility:'unlisted',intervalSeconds:120,confirmations:3,maxCreatesPerDay:3,apiCallsPerDay:1000,feeds:[feed],watchFeeds:[feed,v]};
test('independent config accepts one recovery feed and two watch feeds',()=>assert.equal(validateRuntime(c),c));
test('reject unsafe ports, arbitrary labels, duplicate streams and multi-feed recovery',()=>{
 for(const f of [{...feed,port:8877},{...feed,label:'foreign.service'}])assert.throws(()=>validateRuntime({...c,feeds:[f],watchFeeds:[f,v]}));
 assert.throws(()=>validateRuntime({...c,watchFeeds:[feed,{...v,stream:feed.stream}]}));
 assert.throws(()=>validateRuntime({...c,feeds:[feed,v]}));
});
test('read-only YouTube adapter rejects provider writes before a network request',async()=>{const api=new YouTube(c.channel,{readOnly:true});await assert.rejects(api.raw('liveBroadcasts',{},'POST'),/READ_ONLY/);assert.equal(api.calls,0)});
test('watch records a partial provider failure without inventing absence',async()=>{const mock={auth:async()=>{},broadcasts:async()=>{throw Error('INCOMPLETE')},streams:async()=>[]};const result=await collect(c,{api:mock,readLocal:async()=>({running:true})});assert.equal(result.authorization,'verified');assert.equal(result.broadcastsVerified,false);assert.deepEqual(result.rows.map(r=>r.broadcast),['unknown','unknown']);});
test('fresh shared snapshot matches only the configured account and feed order',()=>{const now=Date.now(),checkedAt=new Date(now).toISOString();const h={monitoringPolicy:'adaptive-v1',checkedAt,remote:{verified:true}},s={schema:1,channel:c.channel,checkedAt,rows:[{id:feed.id},{id:v.id}]};assert.equal(chooseShared(h,s,c,now).snapshot,s);assert.equal(chooseShared(h,{...s,rows:[{id:v.id},{id:feed.id}]},c,now).snapshot,null);assert.equal(chooseShared(h,s,c,now+360000).snapshot,null)});

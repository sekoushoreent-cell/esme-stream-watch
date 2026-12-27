import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {validate,load} from '../recovery/core.mjs';
const root=fileURLToPath(new URL('../',import.meta.url));
export const runtimeRoot=()=>path.resolve(process.env.STREAMWATCH_ROOT||path.join(root,'.local','recovery'));
export const watchFeeds=c=>c.watchFeeds??c.feeds;
const validFeed=f=>f&&['horizontal','vertical'].includes(f.id)&&f.label==='io.esme.streamwatch.'+f.id&&Number.isInteger(f.port)&&f.port>=1024&&f.port<=65535&&![8877,8878].includes(f.port)&&/^[\w-]+$/.test(f.stream)&&/^[\w-]+$/.test(f.publisher);
export function validateRuntime(c){
 validate(c);
 const feeds=watchFeeds(c);
 if(c.feeds.length!==1||!Array.isArray(feeds)||feeds.length<1||feeds.length>2||!feeds.every(validFeed)||!c.feeds.every(validFeed)||new Set(feeds.map(f=>f.id)).size!==feeds.length||new Set(feeds.map(f=>f.port)).size!==feeds.length||new Set(feeds.map(f=>f.stream)).size!==feeds.length||!feeds.some(f=>f.id===c.feeds[0].id&&f.stream===c.feeds[0].stream&&f.port===c.feeds[0].port&&f.publisher===c.feeds[0].publisher)||!Number.isInteger(c.version)||c.version<1||!Number.isInteger(c.apiCallsPerDay)||c.apiCallsPerDay<1)throw Error('STANDALONE_CONFIGURATION_INVALID');
 return c;
}
export function credentials(){
 const p=process.env.STREAMWATCH_CREDENTIALS_FILE||path.join(runtimeRoot(),'credentials.json');
 const st=fs.lstatSync(p);
 if(!st.isFile()||st.isSymbolicLink()||(st.mode&0o077)!==0)throw Error('PRIVATE_CREDENTIAL_FILE_REQUIRED');
 const c=load(p);return {client_id:c.client_id,client_secret:c.client_secret,refresh_token:c.refresh_token};
}

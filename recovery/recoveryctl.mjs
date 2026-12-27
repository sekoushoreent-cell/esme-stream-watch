import os from 'node:os';import path from 'node:path';import {load,atomic} from './core.mjs';import {runtimeRoot,validateRuntime} from '../config/runtime.mjs';
const root=runtimeRoot();
const p=path.join(root,'config.json'),cmd=process.argv[2];
if(cmd==='status'){console.log(JSON.stringify(load(path.join(root,'status.json')),null,2));}
else if(['LIVE','STOPPED','MAINTENANCE'].includes(cmd)){const c=validateRuntime(load(p));if(c.mode!=='OBSERVE'&&cmd==='LIVE')throw Error('LIVE activation requires reviewed production configuration');c.desired=cmd;atomic(p,c);console.log('Desired state saved: '+cmd+'; physical publishers unchanged.');}
else {console.log('Usage: node recoveryctl.mjs status | LIVE | STOPPED | MAINTENANCE');process.exitCode=2;}

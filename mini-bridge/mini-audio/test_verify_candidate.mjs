import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {PassThrough} from 'node:stream';
const calls=[];
let hits=[],verdict={wake:true},permit=true;
let elapsed=0,stateElapsed=0;
const pauses=[];
mock.method(performance,'now',()=>elapsed);
mock.module('node:timers/promises',{namedExports:{setTimeout:async(ms,value,{signal})=>{signal.throwIfAborted();pauses.push(ms);}}});
mock.module('node:child_process',{namedExports:{spawn(){},execFile:(command,args,options,callback)=>{
  calls.push(args.at(-1));const child={stdin:new PassThrough()};
  if(args.at(-1)==='bogdan-wake-state')elapsed+=stateElapsed;
  queueMicrotask(()=>callback(null,Buffer.from(command==='/usr/bin/ssh'?(args.at(-1)==='bogdan-wake-state'?JSON.stringify({hits}):'wav'):JSON.stringify(verdict))));
  return child;
}}});
const {verifyMiniCandidate}=await import('./verify-candidate.mjs');
const config={host:'192.168.0.42',installationId:'00000000-0000-4000-8000-000000000001'};
const event={word:'богдан-проснись',name:'Богдан, проснись',score:.99,at:new Date().toISOString()};
const verifier={verify:async wav=>{assert.ok(Buffer.isBuffer(wav));return verdict.wake;}};
const run=()=>verifyMiniCandidate(config,event,new AbortController().signal,{allows:()=>permit},verifier);
test('fetches exact matching RAM hit and requires offline phrase verification',async()=>{
  hits=[{...event,id:7}];assert.equal(await run(),true);assert.equal(calls[1],'bogdan-wake-hit 7 '+event.at);
  verdict={wake:false};assert.equal(await run(),false);
});
test('unmatched, duplicate, stale, unsafe ID and muted candidates fail closed',async()=>{
  for(const list of [[],[{...event,id:7},{...event,id:8}],[{...event,id:'7; bad'}],[{...event,id:0}],[{...event,id:9,score:.9}]]) {
    hits=list;calls.length=0;assert.equal(await run(),false);assert.deepEqual(calls,['bogdan-wake-state']);
  }
  permit=false;calls.length=0;assert.equal(await run(),false);assert.deepEqual(calls,[]);permit=true;
  hits=[{...event,id:7}];calls.length=0;
  const stale={...event,at:new Date(Date.now()-10000).toISOString()};hits=[{...stale,id:7}];
  assert.equal(await verifyMiniCandidate(config,stale,new AbortController().signal,{allows:()=>true},verifier),false);assert.equal(calls.length,1);
});
test('postroll overlaps metadata fetch and mute or cancellation after warm verification cannot activate',async()=>{
  hits=[{...event,id:7}];verdict={wake:true};stateElapsed=700;elapsed=0;pauses.length=0;
  assert.equal(await run(),true);assert.deepEqual(pauses,[0]);stateElapsed=0;
  const controller=new AbortController();
  assert.equal(await verifyMiniCandidate(config,event,controller.signal,{allows:()=>true},{verify:async()=>{controller.abort();return true;}}),false);
  assert.equal(await verifyMiniCandidate(config,event,new AbortController().signal,{allows:()=>permit},{verify:async()=>{permit=false;return true;}}),false);
  permit=true;
});

import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';
import {execFile} from 'node:child_process';

const children=[];
let permit=true,accepted=true,verificationCount=0,hold=false,finishHeld,heldSignal,mute;
let failGuard=false,verifiersClosed=0,guardsClosed=0,verifierFailed;
const verifier={close(){verifiersClosed++;}};
mock.module('./clip-verifier.mjs',{namedExports:{clipVerifier:async(signal,onError)=>{verifierFailed=onError;return verifier;}}});
mock.module('./mic-guard.mjs',{namedExports:{micGuard:async(config,signal,onMuted)=>{if(failGuard)throw Error('guard unavailable');mute=onMuted;return {allows:()=>permit,close(){guardsClosed++;}};}}});
mock.module('./verify-candidate.mjs',{namedExports:{verifyMiniCandidate:async(config,event,signal)=>{
  verificationCount++;if(hold){heldSignal=signal;return new Promise(resolve=>finishHeld=resolve);}return accepted;
}}});
mock.module('node:child_process',{namedExports:{execFile,spawn:(command,args)=>{
  assert.equal(command,'/usr/bin/ssh');assert.equal(args.at(-1),'bogdan-wake');
  const child=new EventEmitter();child.stdout=new PassThrough();child.stderr=new PassThrough();
  child.exitCode=null;child.signalCode=null;child.killed=false;
  child.kill=signal=>{child.killed=true;child.signalCode=signal;queueMicrotask(()=>child.emit('exit',null,signal));};
  children.push(child);return child;
}}});
const {awaitMiniWake}=await import('./mini-wake.mjs');
const config={host:'192.168.0.42',installationId:'00000000-0000-4000-8000-000000000001'};
const ready='BOGDAN_WAKE_V1 '+config.installationId+'\n';
const event=overrides=>'data: '+JSON.stringify({word:'богдан-проснись',name:'Богдан, проснись',score:0.98,at:new Date().toISOString(),actions:[],...overrides})+'\n\n';
const flush=()=>new Promise(resolve=>setImmediate(resolve));

test('Mini wake receives a fresh split event and releases SSH before resolving',async()=>{
  const result=awaitMiniWake(new AbortController().signal,config);await flush();const child=children.at(-1);
  child.stdout.write(ready+': ping\n\n');
  const body=Buffer.from(event({})),split=body.indexOf(Buffer.from('богдан'))+1;
  child.stdout.write(body.subarray(0,split));child.stdout.write(body.subarray(split));
  await result;assert.equal(child.killed,true);
});
test('stale or unrelated events do not activate and cancellation closes SSH',async()=>{
  const controller=new AbortController(),result=awaitMiniWake(controller.signal,config);await flush();const child=children.at(-1);
  const rejected=assert.rejects(result,{name:'AbortError'});
  child.stdout.write(ready+event({at:new Date(Date.now()-60000).toISOString()})+event({word:'other'}));
  await new Promise(resolve=>setImmediate(resolve));assert.equal(child.killed,false);
  controller.abort();await rejected;assert.equal(child.killed,true);
});
test('wrong installation, oversized or malformed input and disconnection fail closed',async()=>{
  for(const data of ['BOGDAN_WAKE_V1 wrong\n',ready+'data: nope\n',ready+'x'.repeat(4097)]) {
    const result=awaitMiniWake(new AbortController().signal,config);await flush();const child=children.at(-1);
    const rejected=assert.rejects(result,/Invalid Mini wake/);child.stdout.write(data);await rejected;
    assert.equal(child.killed,true);
  }
  const result=awaitMiniWake(new AbortController().signal,config);await flush();const child=children.at(-1);
  const rejected=assert.rejects(result,/Mini wake connection closed/);
  child.exitCode=255;child.emit('exit',255);await rejected;
});
test('unverified or muted native candidates do not open a call',async()=>{
  const controller=new AbortController(),result=awaitMiniWake(controller.signal,config);await flush();const child=children.at(-1);
  const rejected=assert.rejects(result,{name:'AbortError'});
  accepted=false;child.stdout.write(ready+event({}));await flush();assert.equal(child.killed,false);
  permit=false;const before=verificationCount;child.stdout.write(event({}));await flush();assert.equal(verificationCount,before);
  controller.abort();await rejected;permit=true;accepted=true;
});
test('already cancelled wait does not spawn an SSH process',async()=>{
  const count=children.length,controller=new AbortController();controller.abort();
  await assert.rejects(awaitMiniWake(controller.signal,config),{name:'AbortError'});
  assert.equal(children.length,count);
});
test('guard startup failure releases the already loaded model',async()=>{
  const before=verifiersClosed;failGuard=true;
  try{await assert.rejects(awaitMiniWake(new AbortController().signal,config),/guard unavailable/);}
  finally{failGuard=false;}
  assert.equal(verifiersClosed,before+1);
});
test('idle verifier failure immediately releases wake SSH and guard without a candidate',async()=>{
  const before=guardsClosed,result=awaitMiniWake(new AbortController().signal,config);await flush();const child=children.at(-1);
  child.stdout.write(ready);
  const rejected=assert.rejects(result,/Wake verifier unavailable/);verifierFailed(Error('Wake verifier unavailable'));await rejected;
  assert.equal(child.killed,true);assert.equal(guardsClosed,before+1);
});
test('muting during verification cancels it and cannot activate a call',async()=>{
  hold=true;const controller=new AbortController(),result=awaitMiniWake(controller.signal,config);await flush();const child=children.at(-1);
  const rejected=assert.rejects(result,{name:'AbortError'});
  child.stdout.write(ready+event({}));await flush();permit=false;mute();assert.equal(heldSignal.aborted,true);
  finishHeld(true);await flush();assert.equal(child.killed,false);
  controller.abort();await rejected;hold=false;permit=true;
});

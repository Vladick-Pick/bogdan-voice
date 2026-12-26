import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';
let child;
mock.module('node:child_process',{namedExports:{execFile(){},spawn:(command,args)=>{
  assert.equal(args.at(-1),'bogdan-mic-state');
  child=new EventEmitter();child.stdout=new PassThrough();child.stderr=new PassThrough();
  child.exitCode=null;child.signalCode=null;child.kill=signal=>{child.signalCode=signal;};return child;
}}});
const {micGuard}=await import('./mic-guard.mjs');
const config={host:'192.168.0.42',installationId:'00000000-0000-4000-8000-000000000001'};
const header='BOGDAN_MIC_V1 '+config.installationId+'\n';
test('mute, invalid state and loss of heartbeat block microphone use',async()=>{
  let muted=0,errors=0;const pending=micGuard(config,new AbortController().signal,()=>muted++,()=>errors++);
  child.stdout.write(header+'1\n');const guard=await pending;
  assert.equal(guard.allows(),true);child.stdout.write('0\n');assert.equal(guard.allows(),false);assert.equal(muted,1);
  child.stdout.write('1\n');assert.equal(guard.allows(),true);
  child.stdout.write('unknown\n');assert.equal(guard.allows(),false);assert.equal(errors,1);
  const next=micGuard(config,new AbortController().signal,()=>{},()=>errors++);
  child.stdout.write(header+'1\n');const heartbeat=await next;
  await new Promise(resolve=>setTimeout(resolve,1050));assert.equal(heartbeat.allows(),false);assert.equal(errors,2);
});
test('existing callers may omit the abort signal',async()=>{
  const pending=micGuard(config,undefined,()=>{},()=>{});
  child.stdout.write(header+'1\n');const guard=await pending;
  assert.equal(guard.allows(),true);guard.close();assert.equal(guard.allows(),false);
});
test('wrong installation and cancellation cannot grant microphone access',async()=>{
  const controller=new AbortController(),pending=micGuard(config,controller.signal,()=>{},()=>{});
  const rejected=assert.rejects(pending,/unavailable/);child.stdout.write('BOGDAN_MIC_V1 wrong\n1\n');await rejected;
  controller.abort();await assert.rejects(micGuard(config,controller.signal,()=>{},()=>{}),{name:'AbortError'});
});

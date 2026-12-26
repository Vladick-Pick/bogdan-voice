import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';

let child,spawns=0;
mock.module('node:child_process',{namedExports:{spawn:(command,args)=>{
  assert.ok(args.includes('--worker'));spawns++;
  child=new EventEmitter();child.stdin=new PassThrough();child.stdout=new PassThrough();child.stderr=new PassThrough();
  child.exitCode=null;child.signalCode=null;child.kill=signal=>{child.signalCode=signal;};return child;
}}});
const {clipVerifier}=await import('./clip-verifier.mjs');
const ready=async()=>{const pending=clipVerifier(new AbortController().signal);child.stdout.write('{"type":"ready"}\n');return pending;};
test('one loaded worker verifies framed clips serially without reusing verdicts',async()=>{
  const before=spawns,worker=await ready(),frames=[];child.stdin.on('data',data=>frames.push(data));
  const wav=Buffer.alloc(100),first=worker.verify(wav);
  await assert.rejects(worker.verify(wav),/unavailable/);
  assert.equal(frames[0].readUInt32BE(),wav.length);assert.deepEqual(frames[1],wav);
  child.stdout.write('{"wake":true}\n');assert.equal(await first,true);
  const second=worker.verify(wav);child.stdout.write('{"wake":false}\n');assert.equal(await second,false);
  assert.equal(spawns,before+1);worker.close();assert.equal(child.signalCode,'SIGTERM');
  await assert.rejects(worker.verify(wav),/unavailable/);
});
test('invalid sizes, malformed verdicts, unsolicited output and worker exit fail closed',async()=>{
  let worker=await ready();await assert.rejects(worker.verify(Buffer.alloc(96045)),/size/);worker.close();
  for(const line of ['bad\n','{"wake":"true"}\n','{"wake":true,"text":"unexpected"}\n','x'.repeat(257)]) {
    worker=await ready();const result=worker.verify(Buffer.alloc(100)),failed=assert.rejects(result,/unavailable/);
    child.stdout.write(line);await failed;assert.equal(child.signalCode,'SIGTERM');
  }
  worker=await ready();child.stdout.write('{"wake":true}\n');await assert.rejects(worker.verify(Buffer.alloc(100)),/unavailable/);
  worker=await ready();const result=worker.verify(Buffer.alloc(100)),failed=assert.rejects(result,/unavailable/);
  child.exitCode=1;child.emit('exit',1);await failed;
});
test('abort and startup or verification deadline terminate the worker',async()=>{
  const controller=new AbortController(),pending=clipVerifier(controller.signal),failed=assert.rejects(pending,/unavailable/);
  controller.abort();await failed;
  mock.timers.enable({apis:['setTimeout']});
  try {
    const start=clipVerifier(new AbortController().signal),notReady=assert.rejects(start,/unavailable/);
    mock.timers.tick(15001);await notReady;
    const worker=await ready(),result=worker.verify(Buffer.alloc(100)),expired=assert.rejects(result,/unavailable/);
    mock.timers.tick(10001);await expired;
  }finally{mock.timers.reset();}
});
test('idle worker failure is reported once, intentional close is silent',async()=>{
  let failures=0;
  const start=()=>clipVerifier(new AbortController().signal,()=>failures++);
  let pending=start();child.stdout.write('{"type":"ready"}\n');let worker=await pending;
  child.exitCode=1;child.emit('exit',1);child.emit('error',Error('later'));assert.equal(failures,1);
  await assert.rejects(worker.verify(Buffer.alloc(100)),/unavailable/);
  pending=start();child.stdout.write('{"type":"ready"}\n');worker=await pending;worker.close();
  assert.equal(failures,1);
});

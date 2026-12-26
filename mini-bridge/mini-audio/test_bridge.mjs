import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';

for(const mode of ['deadline','mute'])test(mode==='mute'?'mute blocks queued PCM before delayed transport termination':'internal acceptance deadline closes capture before stopping the owned call',async()=>{
  const events=[];
  let permit=true;
  const player=new EventEmitter();player.stdin=new PassThrough();player.stderr=new PassThrough();player.exitCode=null;
  player.stdin.on('finish',()=>{player.exitCode=0;player.emit('exit',0);});
  player.kill=()=>{};
  class Socket extends EventEmitter {
    static OPEN=1;
    readyState=1;bufferedAmount=0;
    constructor(){super();queueMicrotask(()=>this.emit('open'));}
    send(data) {
      assert.equal(typeof data,'string');
      const message=JSON.parse(data);events.push(message.method??message.type);
      const emit=value=>queueMicrotask(()=>this.emit('message',Buffer.from(JSON.stringify(value)),false));
      if(message.type==='voice.hello')emit({type:'voice.ready',version:1,clientId:'test',
        dotUrl:'https://chatgpt.com/dots/home',
        input:{format:'pcm_s16le',sampleRate:16000,channels:1},state:{phase:'idle',inputHeld:false}});
      else {
        if(message.method==='session.stop') {
          assert.equal(process.emit('SIGTERM'),true);
          assert.equal(process.emit('SIGTERM'),true);
        }
        emit({id:message.id,result:message.method==='session.stop'?{phase:'idle',inputEnabled:false,inputHeld:false,route:'original'}:{phase:'active'}});
      }
    }
    close(){this.readyState=3;this.emit('close');}
    terminate(){this.close();}
  }
  mock.module('./station.mjs',{namedExports:{station:async signal=>{
    signal.addEventListener('abort',()=>events.push('adb-aborted'));
    return {port:1,allowsMicrophone:()=>permit,play:()=>player,close:()=>events.push('adb-closed')};
  }}});
  mock.module('./quasar.mjs',{namedExports:{microphone:(port,onPcm)=>{
    events.push('capture-started');
    if(mode==='mute')queueMicrotask(()=>{onPcm(Buffer.alloc(1280));permit=false;});
    return()=>events.push('capture-closed');
  }}});
  mock.module('ws',{defaultExport:Socket});
  mock.module('node:child_process',{namedExports:{spawn:command=>{
    const helper=new EventEmitter(),wake=command==='/usr/bin/caffeinate';
    helper.kill=()=>events.push(wake?'display-restored':'speech-stopped');
    queueMicrotask(()=>{if(wake)events.push('display-awake');helper.emit('spawn');});
    return helper;
  }}});
  const originalTimeout=globalThis.setTimeout;
  let armed=false;
  mock.method(globalThis,'setTimeout',(fn,ms,...args)=>{
    if(ms===90000){armed=true;return originalTimeout(fn,mode==='mute'?1000:25,...args);}
    return originalTimeout(fn,ms,...args);
  });
  process.argv.push('--smoke');
  try{await import('./bridge.mjs?case='+mode);}finally{process.argv.pop();mock.restoreAll();}
  assert.equal(armed,true);
  assert.ok(events.indexOf('capture-started')>=0);
  assert.ok(events.indexOf('capture-closed')>events.indexOf('capture-started'));
  assert.ok(events.indexOf('session.stop')>events.indexOf('capture-closed'));
  assert.ok(events.indexOf('adb-closed')>events.indexOf('session.stop'));
  if(process.platform==='darwin') {
    assert.ok(events.indexOf('session.start')>events.indexOf('display-awake'));
    assert.ok(events.indexOf('display-restored')>events.indexOf('session.stop'));
  }else assert.equal(events.includes('display-awake'),false);
  assert.equal(events.includes('adb-aborted'),false);
  const exitCode=process.exitCode??0;process.exitCode=0;assert.equal(exitCode,mode==='mute'?1:0);
});

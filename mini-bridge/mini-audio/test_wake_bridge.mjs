import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';

for(const [mode,platform] of [['--wake','darwin'],['--mini-wake','darwin'],['--mini-wake','linux']])test(mode+' on '+platform+' opens no cloud connection before detection and arms its call limit afterwards',async()=>{
  const events=[];
  const sharedConfig={test:true};
  let detected=false,armed=false;
  const player=new EventEmitter();player.stdin=new PassThrough();player.stderr=new PassThrough();player.exitCode=null;
  player.stdin.on('data',cue=>{
    assert.equal(mode,'--mini-wake');assert.equal(detected,true);
    assert.equal(cue.length,14400);assert.equal(cue.readInt16LE(0),0);assert.equal(cue.readInt16LE(14398),0);
    const samples=Array.from({length:7200},(_,i)=>Math.abs(cue.readInt16LE(i*2)));
    assert.ok(Math.max(...samples)>3000 && Math.max(...samples)<=4000);
    assert.equal(events.includes('socket'),false);events.push('activation-cue');
  });
  player.stdin.on('finish',()=>{player.exitCode=0;player.emit('exit',0);});
  player.kill=()=>{};
  class Socket extends EventEmitter {
    static OPEN=1;
    readyState=1;bufferedAmount=0;
    constructor(){super();assert.equal(detected,true);events.push('socket');queueMicrotask(()=>this.emit('open'));}
    send(data){
      const message=JSON.parse(data);events.push(message.method??message.type);
      const value=message.type==='voice.hello'?{
        type:'voice.ready',version:1,clientId:'wake-test',
        dotUrl:'https://chatgpt.com/dots/home',
        input:{format:'pcm_s16le',sampleRate:16000,channels:1},state:{phase:'idle',inputHeld:false}
      }:{id:message.id,result:message.method==='session.stop'?{phase:'idle',inputEnabled:false,inputHeld:false,route:'original'}:{phase:'active'}};
      queueMicrotask(()=>this.emit('message',Buffer.from(JSON.stringify(value)),false));
    }
    close(){this.readyState=3;this.emit('close');}
    terminate(){this.close();}
  }
  mock.module('ws',{defaultExport:Socket});
  mock.module('./station.mjs',{namedExports:{station:async(signal,config)=>{if(platform==='linux')assert.equal(config,sharedConfig);events.push('station');return {port:1,play:()=>player,close:()=>events.push('device-closed')};}}});
  mock.module('./wifi.mjs',{namedExports:{openMiniConnection:async()=>{events.push('ssh-prepared');return {config:sharedConfig,close:()=>events.push('ssh-closed')};}}});
  mock.module('./wake.mjs',{namedExports:{awaitWake:async()=>{
    await new Promise(resolve=>setImmediate(resolve));
    assert.equal(events.includes('socket'),false);assert.equal(armed,false);
    detected=true;events.push('detected');
  }}});
  mock.module('./mini-wake.mjs',{namedExports:{awaitMiniWake:async()=>{
    assert.deepEqual(events,platform==='linux'?['ssh-prepared']:[]);assert.equal(armed,false);
    detected=true;events.push('detected');
  }}});
  mock.module('./quasar.mjs',{namedExports:{microphone:()=>{
    assert.ok(events.includes('audio.input'));return()=>events.push('capture-closed');
  }}});
  mock.module('node:child_process',{namedExports:{spawn:(command,args)=>{
    assert.equal(platform,'darwin','Linux must not spawn macOS audio/display helpers');
    const helper=new EventEmitter();
    helper.kill=()=>events.push(args.includes('-i')?'idle-released':'display-released');
    queueMicrotask(()=>helper.emit('spawn'));return helper;
  }}});
  const timeout=globalThis.setTimeout;
  mock.method(globalThis,'setTimeout',(fn,ms,...args)=>{
    if(ms===900000){assert.equal(detected,true);armed=true;return timeout(fn,25,...args);}
    return timeout(fn,ms,...args);
  });
  process.argv.push(mode);
  const originalPlatform=Object.getOwnPropertyDescriptor(process,'platform');
  Object.defineProperty(process,'platform',{value:platform,configurable:true});
  try{await import('./bridge.mjs?mode='+mode+'&platform='+platform);}finally{Object.defineProperty(process,'platform',originalPlatform);process.argv.pop();mock.restoreAll();}
  assert.equal(events.filter(e=>e==='station').length,1);
  assert.equal(armed,true);
  assert.equal(events.filter(e=>e==='activation-cue').length,mode==='--mini-wake'?1:0);
  assert.ok(events.indexOf('session.stop')>events.indexOf('capture-closed'));
  if(platform==='darwin')assert.ok(events.indexOf('idle-released')>events.indexOf('device-closed'));
  if(platform==='linux')assert.ok(events.indexOf('ssh-closed')>events.indexOf('device-closed'));
  assert.equal(process.exitCode??0,0);
});

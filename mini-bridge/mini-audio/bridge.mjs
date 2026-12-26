import WebSocket from 'ws';
import {readFileSync} from 'node:fs';
import {randomBytes,randomUUID} from 'node:crypto';
import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {station} from './station.mjs';
import {microphone} from './quasar.mjs';
import {Relay} from './relay.mjs';
import {awaitWake} from './wake.mjs';

const config=JSON.parse(readFileSync(fileURLToPath(new URL('../../kit/.dots-bridge/pairing.json',import.meta.url)),'utf8'));
if(typeof config.dotUrl!=='string' || !config.dotUrl || !Number.isInteger(config.port) || config.port<1 || config.port>65535 || typeof config.token!=='string' || !config.token)throw Error('Invalid local bridge pairing');
const stats={micBytes:0,sentBytes:0,outputBytes:0,audibleOutputBytes:0};
const pending=new Map();
const startup=new AbortController();
let device,player,socket,closeMicrophone,tick,metrics,testSpeech,displayWake,idleWake,miniConnection,waking=false,callAttempted=false,streaming=false,stopping=false,failure;
const smoke=process.argv.includes('--smoke');
const miniWake=process.argv.includes('--mini-wake');
const wake=process.argv.includes('--wake') || miniWake;
let finished;const stopped=new Promise(resolve=>finished=resolve);
const log=detail=>console.log(JSON.stringify({at:new Date().toISOString(),...detail}));
function requestStop(error) {
  if(stopping)return;stopping=true;failure=error;
  if(!device || waking)startup.abort();
  clearInterval(tick);clearInterval(metrics);closeMicrophone?.();closeMicrophone=undefined;
  testSpeech?.kill('SIGTERM');
  player?.stdin.end();
  for(const entry of pending.values())entry.reject(error??Error('Stopped'));
  pending.clear();finished();
}
const stopBySignal=()=>requestStop();
process.on('SIGINT',stopBySignal);process.on('SIGTERM',stopBySignal);
let deadline=wake?undefined:setTimeout(()=>requestStop(),smoke?90000:15*60*1000);
function checkRunning(){if(stopping)throw failure??Error('Stopped');if(device?.allowsMicrophone&&!device.allowsMicrophone())throw Error('Mini microphones muted or unavailable');}
function rpc(method,params) {
  if(socket?.readyState!==WebSocket.OPEN)return Promise.reject(Error('Voice connection is closed'));
  return new Promise((resolve,reject)=>{
    const id=randomUUID(),timer=setTimeout(()=>{pending.delete(id);reject(Error(method+' timed out'));},30000);
    pending.set(id,{resolve:value=>{clearTimeout(timer);resolve(value);},reject:error=>{clearTimeout(timer);reject(error);}});
    socket.send(JSON.stringify({id,method,params}));
  });
}
try {
  if(wake) {
    if(miniWake && process.platform==='linux')miniConnection=await (await import('./wifi.mjs')).openMiniConnection(startup.signal,requestStop);
    if(process.platform==='darwin') {
      idleWake=spawn('/usr/bin/caffeinate',['-i','-w',String(process.pid)],{stdio:'ignore'});
      idleWake.on('error',requestStop);
    }
    waking=true;
    try {
      if(miniWake)await (await import('./mini-wake.mjs')).awaitMiniWake(startup.signal,miniConnection?.config);
      else {device=await station(startup.signal);checkRunning();await awaitWake(device.port,startup.signal);}
    }finally{waking=false;}
    checkRunning();deadline=setTimeout(()=>requestStop(),15*60*1000);
    log({stage:'wake-detected',word:'Богдан, проснись'});
  }
  // ScreenCaptureKit cannot prepare Comet audio while all displays are asleep.
  if(process.platform==='darwin') {
    displayWake=spawn('/usr/bin/caffeinate',['-d','-u','-t',String(smoke?90:900),'-w',String(process.pid)],{stdio:'ignore'});
    await new Promise((resolve,reject)=>{displayWake.once('spawn',resolve);displayWake.once('error',reject);});
  }
  checkRunning();
  device??=await station(startup.signal,miniConnection?.config);checkRunning();
  player=device.play();
  let playerError='';
  player.stderr.on('data',chunk=>{playerError=(playerError+chunk).slice(-2048);});
  player.on('error',requestStop);player.stdin.on('error',requestStop);
  player.on('exit',code=>{if(!stopping)requestStop(Error('Mini playback stopped ('+code+'): '+playerError));});
  if(miniWake) {
    const cue=Buffer.alloc(7200*2);
    for(let i=0;i<7200;i++)cue.writeInt16LE(Math.round(4000*Math.sin(Math.PI*i/7199)*Math.sin(2*Math.PI*880*i/48000)),i*2);
    checkRunning();player.stdin.write(cue);
    log({stage:'activation-cue',durationMs:150});
  }
  socket=new WebSocket('ws://127.0.0.1:'+config.port+'/voice/ws',{maxPayload:128*1024});
  let readyResolve,readyReject,clientId;
  const ready=new Promise((resolve,reject)=>{readyResolve=resolve;readyReject=reject;});
  const readyTimer=setTimeout(()=>{readyReject(Error('Voice hello timed out'));},6000);
  const relay=new Relay(pcm=>{
    checkRunning();
    if(socket.bufferedAmount+pcm.length>9600)throw Error('Voice input is congested');
    socket.send(pcm);stats.sentBytes+=pcm.length;
  },pcm=>{
    if(player.stdin.writableLength+pcm.length>192000)throw Error('Mini playback is congested');
    player.stdin.write(pcm);
  });
  socket.on('open',()=>socket.send(JSON.stringify({type:'voice.hello',version:1,token:config.token,resumeKey:randomBytes(32).toString('hex')})));
  socket.on('error',error=>{readyReject(error);requestStop(error);});
  socket.on('close',()=>{readyReject(Error('Voice connection lost'));requestStop(Error('Voice connection lost'));});
  socket.on('message',(data,binary)=>{
    if(stopping)return;
    try {
      if(binary){const pcm=Buffer.from(data);if(relay.output(pcm))stats.audibleOutputBytes+=pcm.length;stats.outputBytes+=pcm.length;return;}
      const message=JSON.parse(data.toString());
      if(message.id && pending.has(message.id)) {
        const entry=pending.get(message.id);pending.delete(message.id);
        message.error?entry.reject(Error(message.error.message)):entry.resolve(message.result);return;
      }
      if(message.type==='voice.ready') {
        if(message.version!==1 || message.dotUrl!==config.dotUrl || message.input?.format!=='pcm_s16le' || message.input.sampleRate!==16000 || message.input.channels!==1 ||
          message.state?.phase!=='idle' || message.state.inputHeld)throw Error('Bogdan configuration or idle call state does not match');
        clientId=message.clientId;readyResolve();
      }
      if(message.type==='audio.chunk')relay.metadata(message);
      if(message.type==='voice.error')throw Error(message.message);
      if(streaming && message.type==='voice.state' && (message.owner!==clientId || message.phase!=='active' || !message.inputEnabled ||
        message.recovery?.audio || message.recovery?.browser || message.recovery?.client))throw Error('Voice session stopped or requires recovery');
    }catch(error){readyReject(error);requestStop(error);}
  });
  try {await ready;}finally{clearTimeout(readyTimer);}checkRunning();
  callAttempted=true;await rpc('session.start');checkRunning();
  await rpc('audio.input',{enabled:true});checkRunning();streaming=true;
  closeMicrophone=microphone(device.port,pcm=>{try{checkRunning();stats.micBytes+=pcm.length;relay.microphone(pcm);}catch(error){requestStop(error);}},requestStop);
  tick=setInterval(()=>{try{relay.tick();}catch(error){requestStop(error);}},20);
  metrics=setInterval(()=>log({stage:'streaming',...stats}),5000);
  log({stage:'ready',input:'Mini microphones',output:'Mini speaker',mode:'half-duplex'});
  if(smoke) {
    testSpeech=spawn('/usr/bin/say',['-v','Milena','Богдан, это проверка звука через Яндекс Мини. Ответь коротко: связь работает.'],{stdio:'ignore'});
    testSpeech.on('error',requestStop);
    testSpeech.on('exit',code=>{if(!stopping && code!==0)requestStop(Error('Test speech failed'));});
  }
  await stopped;
}catch(error){if(!stopping)requestStop(error);}
finally {
  requestStop();
  clearTimeout(deadline);
  // A stop reply still has to be processed after capture has closed.
  socket?.removeAllListeners('message');
  socket?.on('message',(data,binary)=>{
    if(binary)return;
    try{const message=JSON.parse(data.toString()),entry=pending.get(message.id);if(entry){pending.delete(message.id);message.error?entry.reject(Error(message.error.message)):entry.resolve(message.result);}}catch{}
  });
  let finalState;
  if(callAttempted && socket?.readyState===WebSocket.OPEN) {
    try {
      finalState=await rpc('session.stop');
      if(finalState.phase!=='idle' || finalState.inputHeld || finalState.inputEnabled || finalState.route!=='original')throw Error('Voice cleanup is unconfirmed');
    }catch(error){failure??=error;}
  }else if(callAttempted)failure??=Error('Call cleanup needs confirmation after connection loss');
  socket?.close();
  const socketKill=setTimeout(()=>socket?.terminate(),1000);socketKill.unref();
  if(player && player.exitCode===null)await new Promise(resolve=>{const timer=setTimeout(()=>{player.kill('SIGTERM');resolve();},500);player.once('exit',()=>{clearTimeout(timer);resolve();});});
  device?.close();
  miniConnection?.close();
  displayWake?.kill('SIGTERM');
  idleWake?.kill('SIGTERM');
  process.off('SIGINT',stopBySignal);process.off('SIGTERM',stopBySignal);
  log({stage:'closed',...stats,phase:finalState?.phase??null,inputHeld:finalState?.inputHeld??null,route:finalState?.route??null,error:failure?.message??null});
  if(failure)process.exitCode=1;
}

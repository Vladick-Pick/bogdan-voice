import {execFile} from 'node:child_process';
import {sshArguments} from './wifi.mjs';
import {setTimeout as pause} from 'node:timers/promises';

function execute(command,args,signal,maxBuffer,input) {
  return new Promise((resolve,reject)=>{
    const child=execFile(command,args,{signal,timeout:10000,killSignal:'SIGKILL',maxBuffer,encoding:'buffer'},(error,stdout)=>{
      error?reject(Error('Wake verification process failed')):resolve(stdout);
    });
    child.stdin.on('error',()=>{});child.stdin.end(input);
  });
}
export async function verifyMiniCandidate(config,event,signal,guard,verifier) {
  signal.throwIfAborted();if(!guard.allows())return false;
  const started=performance.now();
  const read=(command,max)=>execute('/usr/bin/ssh',[...sshArguments(config),command],signal,max);
  let state;try{state=JSON.parse((await read('bogdan-wake-state',32768)).toString('utf8'));}
  catch{throw Error('Mini candidate state unavailable');}
  if(!Array.isArray(state?.hits))throw Error('Invalid Mini candidate state');
  const hits=state.hits.filter(hit=>hit.at===event.at&&hit.word===event.word);
  if(hits.length!==1)return false;
  const hit=hits[0];
  if(!Number.isSafeInteger(hit.id)||hit.id<1||hit.id>999999999||hit.name!==event.name||hit.score!==event.score)return false;
  if(!guard.allows()||signal.aborted||Math.abs(Date.now()-Date.parse(event.at))>5000)return false;
  await pause(Math.max(0,600-(performance.now()-started)),undefined,{signal});
  if(!guard.allows()||signal.aborted)return false;
  const wav=await read('bogdan-wake-hit '+hit.id+' '+event.at,96044);
  if(!guard.allows()||signal.aborted)return false;
  const accepted=await verifier.verify(wav);
  if(typeof accepted!=='boolean')throw Error('Invalid wake verification verdict');
  return accepted&&guard.allows()&&!signal.aborted&&Date.now()-Date.parse(event.at)<15000;
}

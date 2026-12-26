import {spawn} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {homedir} from 'node:os';
import {sshArguments} from './wifi.mjs';
import {micGuard} from './mic-guard.mjs';
import {verifyMiniCandidate} from './verify-candidate.mjs';
import {clipVerifier} from './clip-verifier.mjs';

export async function awaitMiniWake(signal,config) {
  signal.throwIfAborted();
  config??=JSON.parse(readFileSync(homedir()+'/Library/Application Support/Yandex Mini Install/wifi/connection.json','utf8'));
  let verification,guard,fatal,child,exited,timer,cancel,verifierError;
  const verifier=await clipVerifier(signal,error=>{verifierError=error;fatal?.(error);});
  try {
    guard=await micGuard(config,signal,()=>verification?.abort(),error=>fatal?.(error));
    signal.throwIfAborted();if(verifierError)throw verifierError;
    child=spawn('/usr/bin/ssh',[...sshArguments(config),'bogdan-wake'],{stdio:['ignore','pipe','pipe']});
    exited=new Promise(resolve=>{child.once('exit',resolve);child.once('error',resolve);});
    await new Promise((resolve,reject)=>{
      let done=false,ready=false,buffer='';
      const finish=error=>{if(done)return;done=true;error?reject(error):resolve();};fatal=finish;
      const deadline=()=>{clearTimeout(timer);timer=setTimeout(()=>finish(Error('Mini wake connection timed out')),40000);};
      cancel=()=>finish(signal.reason??Error('Stopped'));
      signal.addEventListener('abort',cancel,{once:true});
      timer=setTimeout(()=>finish(Error('Mini wake did not become ready')),15000);
      child.once('error',()=>finish(Error('Mini wake SSH could not start')));
      child.once('exit',()=>finish(Error('Mini wake connection closed')));
      child.stderr.resume();child.stdout.setEncoding('utf8');
      child.stdout.on('data',data=>{
        if(done)return;
        try {
          buffer+=data;
          if(buffer.length>4096)throw Error('Invalid Mini wake buffer');
          let newline;
          while((newline=buffer.indexOf('\n'))!==-1) {
            const line=buffer.slice(0,newline).replace(/\r$/,'');buffer=buffer.slice(newline+1);
            if(!ready) {
              if(line!=='BOGDAN_WAKE_V1 '+config.installationId)throw Error('Invalid Mini wake identity');
              ready=true;deadline();
              console.log(JSON.stringify({at:new Date().toISOString(),stage:'waiting-for-wake',location:'Mini',candidateVerification:'private VPS',continuousRoomAudioForwarded:false}));
            }else if(line==='' || line===': ping')deadline();
            else {
              if(!line.startsWith('data: '))throw Error('Invalid Mini wake frame');
              let event;try{event=JSON.parse(line.slice(6));}catch{throw Error('Invalid Mini wake JSON');}
              if(!event || typeof event!=='object')throw Error('Invalid Mini wake event');
              if(event.word!=='богдан-проснись')continue;
              if(event.name!=='Богдан, проснись' || !Number.isFinite(event.score) || event.score<0 || event.score>1 ||
                !Array.isArray(event.actions) || event.actions.length || !Number.isFinite(Date.parse(event.at)))throw Error('Invalid Mini wake event');
              console.log(JSON.stringify({at:new Date().toISOString(),stage:'wake-candidate',ageMs:Date.now()-Date.parse(event.at)}));
              if(Math.abs(Date.now()-Date.parse(event.at))>5000)continue;
              if(verification||!guard.allows())continue;
              const controller=new AbortController();verification=controller;
              verifyMiniCandidate(config,event,controller.signal,guard,verifier).then(accepted=>{
                console.log(JSON.stringify({at:new Date().toISOString(),stage:'wake-verification',accepted}));
                if(!done&&accepted&&!controller.signal.aborted&&guard.allows())finish();
              },error=>{if(!controller.signal.aborted)finish(error);}).finally(()=>{if(verification===controller)verification=undefined;});
            }
          }
        }catch(error){finish(error);}
      });
      if(signal.aborted)cancel();
    });
  }finally {
    verification?.abort();guard?.close();verifier.close();
    clearTimeout(timer);signal.removeEventListener('abort',cancel);
    if(child && child.exitCode===null && child.signalCode===null) {
      child.kill('SIGTERM');const kill=setTimeout(()=>child.kill('SIGKILL'),1000);
      try{await exited;}finally{clearTimeout(kill);}
    }
  }
}

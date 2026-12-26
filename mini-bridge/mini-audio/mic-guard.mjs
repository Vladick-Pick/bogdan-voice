import {spawn} from 'node:child_process';
import {sshArguments} from './wifi.mjs';

// Mini 1 GPIO 414: measured 0 with the red indicator, 1 after unmuting.
export async function micGuard(config,signal=new AbortController().signal,onMuted,onError) {
  signal.throwIfAborted();
  const child=spawn('/usr/bin/ssh',[...sshArguments(config),'bogdan-mic-state'],{stdio:['ignore','pipe','pipe']});
  let allowed=false,ready=false,buffer='',timer,closed=false,lastUpdate=0,resolveReady,rejectReady;
  const started=new Promise((resolve,reject)=>{resolveReady=resolve;rejectReady=reject;});
  const fail=()=>{
    if(closed)return;
    allowed=false;rejectReady(Error('Mini microphone state unavailable'));onError(Error('Mini microphone state unavailable'));
    close();
  };
  const close=()=>{
    if(closed)return;closed=true;allowed=false;clearTimeout(timer);
    signal.removeEventListener('abort',fail);child.kill('SIGTERM');
    const kill=setTimeout(()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');},1000);kill.unref();
  };
  const deadline=ms=>{clearTimeout(timer);timer=setTimeout(fail,ms);};
  child.stderr.resume();child.stdout.setEncoding('utf8');
  child.on('error',fail);child.on('exit',fail);
  child.stdout.on('data',data=>{
    if(closed)return;
    buffer+=data;if(buffer.length>4096){fail();return;}
    let end;
    while((end=buffer.indexOf('\n'))>=0) {
      const line=buffer.slice(0,end).replace(/\r$/,'');buffer=buffer.slice(end+1);
      if(!ready) {
        if(line!=='BOGDAN_MIC_V1 '+config.installationId){fail();return;}
        ready=true;
      }else {
        if(line!=='0'&&line!=='1'){fail();return;}
        const wasAllowed=allowed;allowed=line==='1';lastUpdate=Date.now();deadline(1000);resolveReady();
        if(wasAllowed&&!allowed)onMuted();
      }
    }
  });
  signal.addEventListener('abort',fail,{once:true});deadline(15000);
  try {await started;signal.throwIfAborted();return {allows:()=>!closed&&allowed&&Date.now()-lastUpdate<1000,close};}
  catch(error){close();throw error;}
}

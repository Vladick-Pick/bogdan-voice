import {spawn} from 'node:child_process';
import {homedir} from 'node:os';
import {fileURLToPath} from 'node:url';
import {microphone} from './quasar.mjs';

export async function awaitWake(port,signal) {
  signal.throwIfAborted();
  const work=homedir()+'/Library/Application Support/Yandex Mini Install';
  const child=spawn(work+'/wake-venv/bin/python',['-I','-u',fileURLToPath(new URL('./wake.py',import.meta.url)),
    work+'/wake/vosk-model-small-ru-0.22'],{stdio:['pipe','pipe','pipe']});
  const exited=new Promise(resolve=>{child.once('exit',resolve);child.once('error',resolve);});
  let closeMicrophone,buffer='',done=false,readyTimer,aborted;
  try {
    await new Promise((resolve,reject)=>{
      const fail=error=>{if(!done){done=true;reject(error);}};
      aborted=()=>fail(signal.reason??Error('Stopped'));
      signal.addEventListener('abort',aborted,{once:true});
      readyTimer=setTimeout(()=>fail(Error('Local wake recognizer did not become ready')),15000);
      child.once('error',fail);
      child.once('exit',code=>fail(Error('Local wake recognizer stopped ('+code+')')));
      child.stdin.on('error',fail);child.stderr.resume();
      child.stdout.on('data',data=>{
        if(done)return;
        try {
          buffer+=data.toString();
          if(buffer.length>4096)throw Error('Invalid wake recognizer output');
          let newline;
          while((newline=buffer.indexOf('\n'))!==-1) {
            const message=JSON.parse(buffer.slice(0,newline));buffer=buffer.slice(newline+1);
            if(message.type==='ready' && !closeMicrophone) {
              clearTimeout(readyTimer);
              closeMicrophone=microphone(port,pcm=>{
                if(done)return;
                if(child.stdin.writableLength+pcm.length>32000){fail(Error('Local wake input is congested'));return;}
                child.stdin.write(pcm);
              },fail);
              console.log(JSON.stringify({at:new Date().toISOString(),stage:'waiting-for-wake',localOnly:true}));
            }else if(message.type==='wake' && closeMicrophone) {done=true;resolve();}
            else throw Error('Invalid wake recognizer state');
          }
        }catch(error){fail(error);}
      });
      if(signal.aborted)aborted();
    });
  }finally {
    clearTimeout(readyTimer);signal.removeEventListener('abort',aborted);
    closeMicrophone?.();child.stdin.end();child.kill('SIGTERM');
    const kill=setTimeout(()=>child.kill('SIGKILL'),1000);
    try{await exited;}finally{clearTimeout(kill);}
  }
}

import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {homedir} from 'node:os';

export async function clipVerifier(signal,onError) {
  signal.throwIfAborted();
  const work=homedir()+'/Library/Application Support/Yandex Mini Install';
  const python=process.platform==='linux'?'/opt/bogdan-voice/wake-venv/bin/python':work+'/wake-venv/bin/python';
  const model=process.platform==='linux'?'/opt/bogdan-voice/wake-model/vosk-model-small-ru-0.22':work+'/wake/vosk-model-small-ru-0.22';
  const child=spawn(python,['-I','-u',fileURLToPath(new URL('./wake.py',import.meta.url)),'--worker',model],{stdio:['pipe','pipe','pipe']});
  let closed=false,ready=false,buffer='',pending,timer,resolveReady,rejectReady;
  const started=new Promise((resolve,reject)=>{resolveReady=resolve;rejectReady=reject;});
  const close=()=>{
    if(closed)return;closed=true;clearTimeout(timer);signal.removeEventListener('abort',close);
    const error=Error('Wake verifier unavailable');rejectReady(error);pending?.reject(error);pending=undefined;
    child.kill('SIGTERM');
    const kill=setTimeout(()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');},1000);kill.unref();
  };
  const failed=()=>{if(closed)return;close();onError?.(Error('Wake verifier unavailable'));};
  const deadline=ms=>{clearTimeout(timer);timer=setTimeout(failed,ms);};
  child.on('error',failed);child.on('exit',failed);child.stdin.on('error',failed);child.stderr.resume();
  child.stdout.setEncoding('utf8');
  child.stdout.on('data',data=>{
    if(closed)return;buffer+=data;if(buffer.length>256){failed();return;}
    let end;
    while((end=buffer.indexOf('\n'))>=0) {
      const line=buffer.slice(0,end);buffer=buffer.slice(end+1);
      try {
        const value=JSON.parse(line);
        if(!value||Object.keys(value).length!==1)throw Error();
        if(!ready) {
          if(value.type!=='ready')throw Error();ready=true;clearTimeout(timer);resolveReady();
        }else {
          if(!pending||typeof value.wake!=='boolean')throw Error();
          const next=pending;pending=undefined;clearTimeout(timer);next.resolve(value.wake);
        }
      }catch{failed();return;}
    }
  });
  signal.addEventListener('abort',close,{once:true});deadline(15000);if(signal.aborted)close();
  try {await started;signal.throwIfAborted();}
  catch(error){close();throw error;}
  return {close,verify(wav){
    if(closed||pending)return Promise.reject(Error('Wake verifier unavailable'));
    if(!Buffer.isBuffer(wav)||wav.length<=44||wav.length>96044)return Promise.reject(Error('Invalid wake clip size'));
    return new Promise((resolve,reject)=>{
      pending={resolve,reject};deadline(10000);
      const header=Buffer.alloc(4);header.writeUInt32BE(wav.length);
      child.stdin.write(header);child.stdin.write(wav);
    });
  }};
}

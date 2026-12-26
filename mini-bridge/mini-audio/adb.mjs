import {spawn,execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {readFileSync} from 'node:fs';
import {homedir} from 'node:os';
import net from 'node:net';
import {setTimeout as pause} from 'node:timers/promises';

const work=homedir()+'/Library/Application Support/Yandex Mini Install';
const adb=work+'/runtime/platform-tools/adb';
const execute=promisify(execFile);
const env={...process.env,ADB_VENDOR_KEYS:work+'/keys/adbkey'};
delete env.ADB_SERVER_SOCKET;
function portOpen(port) {
  return new Promise(resolve=>{
    const socket=net.createConnection({host:'127.0.0.1',port});
    let done=false;
    const finish=value=>{if(done)return;done=true;socket.destroy();resolve(value);};
    socket.once('connect',()=>finish(true));socket.once('error',()=>finish(false));socket.setTimeout(500,()=>finish(false));
  });
}
export async function station(signal) {
  signal?.throwIfAborted();
  const state=JSON.parse(readFileSync(work+'/session.json','utf8'));
  if(state.state!=='root-verified' || typeof state.serial!=='string' || !state.serial) throw Error('Verified Mini installation missing');
  if(await portOpen(5037) || await portOpen(5038)) throw Error('An ADB server is already running; it was left untouched');
  signal?.throwIfAborted();
  const server=spawn(adb,['-L','tcp:localhost:5038','nodaemon','server'],{env,stdio:['ignore','ignore','pipe']});
  let closed=false;
  const close=()=>{
    if(closed)return;closed=true;server.kill('SIGTERM');
    signal?.removeEventListener('abort',close);
    for(const event of ['SIGINT','SIGTERM','exit'])process.off(event,close);
  };
  for(const event of ['SIGINT','SIGTERM','exit'])process.once(event,close);
  signal?.addEventListener('abort',close,{once:true});
  let startupError,diagnostic='';
  server.once('error',error=>{startupError=error;close();});
  server.once('exit',close);
  server.stderr.on('data',chunk=>{diagnostic=(diagnostic+chunk).slice(-2048);});
  // Numeric host makes this ADB client fail instead of auto-starting a replacement daemon.
  const client=['-H','127.0.0.1','-P','5038','-s',state.serial];
  const run=async(...args)=>{
    signal?.throwIfAborted();
    if(closed || server.exitCode!==null)throw Error('Owned ADB server is unavailable');
    const result=await execute(adb,[...client,...args],{env,signal,encoding:'utf8',timeout:args[0]==='wait-for-device'?120000:15000,maxBuffer:8192});
    return result.stdout;
  };
  try {
    for(let n=0;n<50 && !await portOpen(5038);n++) {
      if(closed || startupError || server.exitCode!==null) throw startupError??Error('Private ADB exited: '+diagnostic);
      await pause(100);
    }
    if(!await portOpen(5038)) throw Error('Private ADB startup timed out');
    await run('wait-for-device');
    if((await run('get-state')).trim()!=='device' || !(await run('shell','id')).includes('uid=0')) throw Error('Mini root is unavailable');
    const port=Number((await run('forward','tcp:0','tcp:9850')).trim());
    if(!Number.isInteger(port) || port<1 || port>65535) throw Error('Invalid IOHub forward port');
    return {
      port,
      run,
      play(){
        throw Error('This Mini firmware does not support raw USB playback; configure Wi-Fi audio');
      },
      close,
    };
  } catch(error) {close();throw error;}
}

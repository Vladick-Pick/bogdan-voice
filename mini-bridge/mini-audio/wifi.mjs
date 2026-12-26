import {spawn,execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {homedir,tmpdir} from 'node:os';
import {readFileSync,mkdtempSync,existsSync,rmSync} from 'node:fs';
import {join} from 'node:path';
import net from 'node:net';
import {setTimeout as pause} from 'node:timers/promises';
import {verifyMicrophone} from './quasar.mjs';

const work=homedir()+'/Library/Application Support/Yandex Mini Install/wifi';
const controls=new WeakMap();
// wavparse timestamps live PCM; the declared length covers the bounded 15-minute call.
const streamHeader=Buffer.alloc(44);
streamHeader.write('RIFF');streamHeader.writeUInt32LE(0x7ffff024,4);
streamHeader.write('WAVEfmt ',8);streamHeader.writeUInt32LE(16,16);
streamHeader.writeUInt16LE(1,20);streamHeader.writeUInt16LE(1,22);
streamHeader.writeUInt32LE(48000,24);streamHeader.writeUInt32LE(96000,28);
streamHeader.writeUInt16LE(2,32);streamHeader.writeUInt16LE(16,34);
streamHeader.write('data',36);streamHeader.writeUInt32LE(0x7ffff000,40);
// shortcut: one saved LAN IPv4; add discovery if DHCP address changes become frequent.
export function sshArguments(config) {
  const parts=typeof config?.host==='string'?config.host.split('.').map(Number):[];
  if(parts.length!==4 || !parts.every((n,i)=>Number.isInteger(n)&&n>=0&&n<=255&&String(n)===config.host.split('.')[i]) ||
    !(config.host==='127.0.0.1' || parts[0]===10 || parts[0]===192&&parts[1]===168 || parts[0]===172&&parts[1]>=16&&parts[1]<=31) ||
    !/^[a-f0-9-]{36}$/.test(config.installationId??''))throw Error('Invalid Mini Wi-Fi configuration');
  return ['-F','/dev/null','-T','-p','2222','-i',work+'/client-key','-o','BatchMode=yes','-o','IdentitiesOnly=yes',
    '-o','IdentityAgent=none','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile="'+work+'/known_hosts"',
    '-o','GlobalKnownHostsFile=/dev/null','-o','ConnectTimeout=8','-o','ConnectionAttempts=1',
    '-o','ServerAliveInterval=5','-o','ServerAliveCountMax=2','-o','ForwardAgent=no',
    ...(controls.has(config)?['-S',controls.get(config)]:[]),'root@'+config.host];
}
export async function openMiniConnection(signal,onError) {
  signal.throwIfAborted();
  const {host,installationId}=JSON.parse(readFileSync(work+'/connection.json','utf8'));
  const config={host,installationId},args=sshArguments(config);
  const folder=mkdtempSync(join(tmpdir(),'bogdan-ssh-')),path=folder+'/control';
  const child=spawn('/usr/bin/ssh',[...args.slice(0,-1),'-M','-S',path,'-N','-o','ControlPersist=no',args.at(-1)],{stdio:['ignore','ignore','pipe']});
  let closed=false,error;
  const close=()=>{
    if(closed)return;closed=true;controls.delete(config);signal.removeEventListener('abort',close);
    child.kill('SIGTERM');
    const kill=setTimeout(()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');},1000);kill.unref();
    rmSync(folder,{recursive:true,force:true});
  };
  const failed=()=>{if(closed)return;error=Error('Mini shared SSH connection closed');close();onError(error);};
  child.on('error',failed);child.on('exit',failed);child.stderr.resume();
  signal.addEventListener('abort',close,{once:true});
  try {
    for(let n=0;n<300;n++) {
      signal.throwIfAborted();if(closed)throw error??Error('Mini shared SSH connection stopped');
      if(existsSync(path)){controls.set(config,path);return {config,close};}
      await pause(50);
    }
    throw Error('Mini shared SSH connection timed out');
  }catch(error){close();throw error;}
}
async function availablePort() {
  const server=net.createServer();
  await new Promise((resolve,reject)=>{server.once('error',reject);server.listen(0,'127.0.0.1',resolve);});
  const port=server.address().port;await new Promise(resolve=>server.close(resolve));return port;
}
function portOpen(port) {
  return new Promise(resolve=>{const s=net.createConnection({host:'127.0.0.1',port});
    const end=value=>{s.destroy();resolve(value);};s.once('connect',()=>end(true));s.once('error',()=>end(false));s.setTimeout(300,()=>end(false));});
}
export async function wifiStation(config,signal) {
  signal?.throwIfAborted();
  const args=sshArguments(config);
  const checked=await promisify(execFile)('/usr/bin/ssh',[...args,'bogdan-check'],{signal,timeout:15000,maxBuffer:4096});
  if(checked.stdout.trim()!=='BOGDAN_WIFI_V1 '+config.installationId)throw Error('Mini Wi-Fi identity check failed');
  const port=await availablePort();signal?.throwIfAborted();
  // A multiplexed -N forward exits after registering; keep this tunnel independently owned.
  const tunnelArgs=sshArguments({...config});
  const tunnel=spawn('/usr/bin/ssh',[...tunnelArgs.slice(0,-1),'-N','-o','ExitOnForwardFailure=yes','-L',`127.0.0.1:${port}:127.0.0.1:9850`,tunnelArgs.at(-1)],{stdio:['ignore','ignore','pipe']});
  const players=new Set();let closed=false,error,diagnostic='',guard;
  const close=()=>{
    if(closed)return;closed=true;guard?.close();tunnel.kill('SIGTERM');for(const player of players)player.kill('SIGTERM');
    signal?.removeEventListener('abort',close);for(const event of ['SIGINT','SIGTERM','exit'])process.off(event,close);
  };
  signal?.addEventListener('abort',close,{once:true});
  for(const event of ['SIGINT','SIGTERM','exit'])process.once(event,close);
  tunnel.on('error',e=>{error=e;close();});tunnel.on('exit',close);
  tunnel.stderr.on('data',b=>{diagnostic=(diagnostic+b).slice(-2048);});
  try {
    guard=await (await import('./mic-guard.mjs')).micGuard(config,signal,close,close);
    if(!guard.allows()||closed)throw Error('Mini microphones are muted or unavailable');
    for(let n=0;n<100;n++) {
      signal?.throwIfAborted();
      if(closed || tunnel.exitCode!==null)throw error??Error('Mini Wi-Fi tunnel stopped: '+diagnostic);
      if(await portOpen(port)) {
        await verifyMicrophone(port,signal);
        if(closed || !guard.allows() || tunnel.exitCode!==null)throw Error('Mini Wi-Fi tunnel closed during verification');
        return {port,close,allowsMicrophone:()=>guard.allows(),play(){
        if(closed || tunnel.exitCode!==null)throw Error('Mini Wi-Fi tunnel is unavailable');
        const player=spawn('/usr/bin/ssh',[...args,'bogdan-play'],{stdio:['pipe','ignore','pipe']});
        players.add(player);player.once('exit',()=>players.delete(player));player.once('error',()=>players.delete(player));
        player.stdin.write(streamHeader);return player;
        }};
      }
      await pause(100);
    }
    throw Error('Mini Wi-Fi tunnel startup timed out');
  }catch(e){close();throw e;}
}

import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter,once} from 'node:events';
import {PassThrough} from 'node:stream';
import {promisify} from 'node:util';
import net from 'node:net';

test('Wi-Fi player frames PCM for wavparse and closes its owned transports',async()=>{
  const config={host:'192.168.0.42',installationId:'00000000-0000-4000-8000-000000000001'};
  const chunks=[];
  let server,player,device;
  const execute=()=>{};
  execute[promisify.custom]=async()=>({stdout:'BOGDAN_WIFI_V1 '+config.installationId+'\n'});
  mock.module('node:child_process',{namedExports:{execFile:execute,spawn:(_command,args)=>{
    const child=new EventEmitter();child.stderr=new PassThrough();child.exitCode=null;
    child.kill=()=>{child.killed=true;child.exitCode=0;if(args.includes('-N'))server.close();child.emit('exit',0);};
    if(args.includes('-N')){
      const forward=args[args.indexOf('-L')+1];
      server=net.createServer(socket=>socket.destroy());
      server.listen(Number(forward.split(':')[1]),'127.0.0.1');
    }else{
      assert.equal(args.at(-1),'bogdan-play');
      player=child;child.stdin=new PassThrough();child.stdin.on('data',b=>chunks.push(Buffer.from(b)));
    }
    return child;
  }}});
  mock.module('./quasar.mjs',{namedExports:{verifyMicrophone:async()=>{}}});
  mock.module('./mic-guard.mjs',{namedExports:{micGuard:async()=>({allows:()=>true,close(){}})}});
  try{
    const {wifiStation}=await import('./wifi.mjs?native-player-test');
    device=await wifiStation(config);
    const output=device.play(),pcm=Buffer.from([255,127,0,128]);
    output.stdin.write(pcm);
    const bytes=Buffer.concat(chunks);
    assert.equal(bytes.toString('ascii',0,4),'RIFF');
    assert.equal(bytes.toString('ascii',8,16),'WAVEfmt ');
    assert.equal(bytes.readUInt16LE(20),1);assert.equal(bytes.readUInt16LE(22),1);
    assert.equal(bytes.readUInt32LE(24),48000);assert.equal(bytes.readUInt32LE(28),96000);
    assert.equal(bytes.readUInt16LE(32),2);assert.equal(bytes.readUInt16LE(34),16);
    assert.equal(bytes.toString('ascii',36,40),'data');
    assert.ok(bytes.readUInt32LE(40)>15*60*96000);
    assert.equal(bytes.readUInt32LE(4),bytes.readUInt32LE(40)+36);
    assert.deepEqual(bytes.subarray(44),pcm);
    const closed=once(server,'close');device.close();await closed;
    assert.equal(player.killed,true);
  }finally{device?.close();if(server?.listening)await new Promise(resolve=>server.close(resolve));mock.restoreAll();}
});

import {test} from 'node:test';
import assert from 'node:assert/strict';
import {sshArguments,wifiStation} from './wifi.mjs';
import net from 'node:net';
import {verifyMicrophone,field} from './quasar.mjs';
import {homedir} from 'node:os';

const config={host:'192.168.0.42',installationId:'00000000-0000-4000-8000-000000000001'};
test('Wi-Fi SSH pins host identity and ignores unrelated user configuration',()=>{
  const args=sshArguments(config);
  assert.deepEqual(args.slice(0,3),['-F','/dev/null','-T']);
  for(const expected of ['BatchMode=yes','IdentitiesOnly=yes','IdentityAgent=none','StrictHostKeyChecking=yes','ForwardAgent=no'])assert.ok(args.includes(expected));
  assert.equal(args.find(a=>a.startsWith('UserKnownHostsFile=')),
    'UserKnownHostsFile="'+homedir()+'/Library/Application Support/Yandex Mini Install/wifi/known_hosts"');
  assert.equal(args.at(-1),'root@192.168.0.42');
  assert.equal(sshArguments({...config,host:'127.0.0.1'}).at(-1),'root@127.0.0.1');
});
test('invalid network destinations and cancelled startup never spawn SSH',async()=>{
  for(const host of ['8.8.8.8','192.168.0.42 -oProxyCommand=bad','192.168.000.28','192.168.0.256','127.0.0.2','example.com'])
    assert.throws(()=>sshArguments({...config,host}),/Invalid/);
  const abort=new AbortController();abort.abort();
  await assert.rejects(wifiStation(config,abort.signal),{name:'AbortError'});
});
test('an accepted local socket with a refused destination cannot pass audio verification',async()=>{
  const server=net.createServer(socket=>socket.destroy());
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  try{await assert.rejects(verifyMicrophone(server.address().port),/IOHub|ECONNRESET|EPIPE/);}
  finally{await new Promise(resolve=>server.close(resolve));}
});
test('a decoded PCM frame proves the destination and closes the verification capture',async()=>{
  const raw=Buffer.from([8,0,26,4,1,0,2,0,56,128,125]),body=field(158,field(1,raw));
  const header=Buffer.alloc(4);header.writeInt32LE(body.length);
  const server=net.createServer(socket=>socket.once('data',()=>socket.write(Buffer.concat([header,body]))));
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  try{await verifyMicrophone(server.address().port);}
  finally{await new Promise(resolve=>server.close(resolve));}
});

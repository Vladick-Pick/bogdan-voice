import {test,mock} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {PassThrough} from 'node:stream';
import {mkdtempSync,mkdirSync,writeFileSync,existsSync,statSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join,dirname} from 'node:path';

const root=mkdtempSync(join(tmpdir(),'bogdan-ssh-test-'));
const work=root+'/Library/Application Support/Yandex Mini Install/wifi';
const config={host:'127.0.0.1',installationId:'00000000-0000-4000-8000-000000000001'};
mkdirSync(work,{recursive:true});writeFileSync(work+'/connection.json',JSON.stringify({...config,controlPath:'/untrusted'}));
let child,args,spawns=0;
mock.module('node:os',{namedExports:{homedir:()=>root,tmpdir:()=>root}});
mock.module('node:child_process',{namedExports:{execFile(){},spawn:(command,value)=>{
  assert.equal(command,'/usr/bin/ssh');spawns++;args=value;
  child=new EventEmitter();child.stderr=new PassThrough();child.exitCode=null;child.signalCode=null;
  child.kill=signal=>{child.signalCode=signal;child.emit('exit',null,signal);};
  writeFileSync(args[args.indexOf('-S')+1],'');return child;
}}});
const {openMiniConnection,sshArguments}=await import('./wifi.mjs');

test('private owned master is reused only by its validated config object',async()=>{
  const controller=new AbortController();let failures=0;
  const connection=await openMiniConnection(controller.signal,()=>failures++);
  const path=args[args.indexOf('-S')+1];
  try {
    assert.equal(statSync(dirname(path)).mode&0o777,0o700);
    for(const option of ['-M','-N','ControlPersist=no','StrictHostKeyChecking=yes','IdentityAgent=none'])assert.ok(args.includes(option));
    assert.equal(args.at(-1),'root@127.0.0.1');
    const shared=sshArguments(connection.config);
    assert.equal(shared[shared.indexOf('-S')+1],path);
    assert.equal(sshArguments({...connection.config}).includes('-S'),false);
    assert.deepEqual(connection.config,config);
    connection.close();connection.close();
    assert.equal(child.signalCode,'SIGTERM');assert.equal(failures,0);
    assert.equal(existsSync(dirname(path)),false);assert.equal(sshArguments(connection.config).includes('-S'),false);
  }finally{connection.close();}
});
test('master loss fails once; abort removes its socket without reporting a failure',async()=>{
  let failures=0;
  let controller=new AbortController(),connection=await openMiniConnection(controller.signal,()=>failures++);
  let path=args[args.indexOf('-S')+1];
  child.exitCode=1;child.emit('exit',1);child.emit('error',Error('later'));
  assert.equal(failures,1);assert.equal(existsSync(dirname(path)),false);
  controller=new AbortController();connection=await openMiniConnection(controller.signal,()=>failures++);
  path=args[args.indexOf('-S')+1];controller.abort();
  assert.equal(failures,1);assert.equal(existsSync(dirname(path)),false);
  const before=spawns;await assert.rejects(openMiniConnection(controller.signal,()=>{}),{name:'AbortError'});
  assert.equal(spawns,before);
});
test.after(()=>{mock.restoreAll();rmSync(root,{recursive:true,force:true});});

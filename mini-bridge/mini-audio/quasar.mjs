// Quasar IOHub framing/protobuf fields documented by nyakokitsu/luna.
import net from 'node:net';
import {randomUUID} from 'node:crypto';

export function varint(value) {
  const out=[];
  do { const part=value%128; value=Math.floor(value/128); out.push(part+(value ? 128 : 0)); } while(value);
  return Buffer.from(out);
}
export function field(number, value) {
  return typeof value==='number'
    ? Buffer.concat([varint(number*8),varint(value)])
    : Buffer.concat([varint(number*8+2),varint(value.length),value]);
}
export function fields(data) {
  let pos=0;
  function read() {
    let value=0, scale=1;
    for(let n=0;n<8;n++) {
      if(pos===data.length) throw Error('Truncated protobuf varint');
      const byte=data[pos++]; value+=(byte%128)*scale;
      if(!Number.isSafeInteger(value)) throw Error('Oversized protobuf value');
      if(byte<128) return value;
      scale*=128;
    }
    throw Error('Oversized protobuf varint');
  }
  const result=[];
  while(pos<data.length) {
    const tag=read(), number=Math.floor(tag/8), wire=tag%8;
    if(!number) throw Error('Invalid protobuf field');
    let value;
    if(wire===0) value=read();
    else {
      const length=wire===2 ? read() : wire===1 ? 8 : wire===5 ? 4 : -1;
      if(length<0 || length>data.length-pos) throw Error('Invalid protobuf field length');
      value=data.subarray(pos,pos+length); pos+=length;
    }
    result.push({number,wire,value});
  }
  return result;
}
export function request(id, command) {
  const payload=field(command,Buffer.alloc(0));
  const body=Buffer.concat([field(1,Buffer.from(id)),field(252,payload),field(253,159),field(159,payload)]);
  const header=Buffer.alloc(4); header.writeInt32LE(body.length);
  return Buffer.concat([header,body]);
}
export function rawChannels(message) {
  const envelope=fields(message), lists=[];
  for(const f of envelope) if(f.number===158 && f.wire===2) lists.push([f.value,0]);
  if(envelope.some(f=>f.number===253 && f.value===158)) {
    const payload=envelope.find(f=>f.number===252 && f.wire===2);
    if(payload) lists.push([payload.value,1]);
  }
  const channels=[];
  for(const [list,kind] of lists) for(const entry of fields(list)) {
    if(entry.number!==1 || entry.wire!==2) continue;
    const channel=fields(entry.value);
    const get=(number,wire)=>channel.find(f=>f.number===number && f.wire===wire)?.value;
    if((get(1,0)??0)!==kind) continue;
    const data=get(3,2), rate=get(7,0);
    if(!data || data.length%2 || !Number.isInteger(rate) || rate<16000 || rate>192000 || rate%16000)
      throw Error('Unsupported microphone PCM');
    channels.push({data,rate});
  }
  return channels;
}
export function to16k({data,rate}) {
  const factor=rate/16000;
  if(!Number.isInteger(factor) || factor<1 || data.length%(factor*2)) throw Error('Incomplete PCM group');
  if(factor===1) return data;
  const out=Buffer.alloc(data.length/factor);
  for(let offset=0;offset<data.length;offset+=factor*2) {
    let total=0; for(let n=0;n<factor;n++) total+=data.readInt16LE(offset+n*2);
    out.writeInt16LE(Math.trunc(total/factor),offset/factor);
  }
  return out;
}
export function microphone(port,onPcm,onError) {
  const id='bogdan-'+randomUUID();
  const socket=net.createConnection({host:'127.0.0.1',port});
  let buffer=Buffer.alloc(0),stopped=false;
  socket.once('connect',()=>socket.write(request(id,2)));
  socket.setTimeout(10000,()=>socket.destroy(Error('IOHub stopped sending audio')));
  socket.on('data',chunk=>{
    try {
      if(chunk.length+buffer.length>10*1024*1024+4) throw Error('IOHub receive buffer exceeded');
      buffer=Buffer.concat([buffer,chunk]);
      while(buffer.length>=4) {
        const length=buffer.readInt32LE(0);
        if(length<0 || length>10*1024*1024) throw Error('Invalid IOHub frame size');
        if(buffer.length<length+4) break;
        const message=buffer.subarray(4,length+4); buffer=buffer.subarray(length+4);
        const channels=rawChannels(message);
        if(channels.length) onPcm(to16k(channels[0]));
      }
    } catch(error) { socket.destroy(error); }
  });
  socket.on('error',error=>{if(!stopped) onError(error);});
  socket.on('close',()=>{if(!stopped) onError(Error('IOHub disconnected'));});
  return ()=>{stopped=true;socket.end(request(id,6));setTimeout(()=>socket.destroy(),200).unref();};
}
export function verifyMicrophone(port,signal) {
  return new Promise((resolve,reject)=>{
    let stop,settled=false;
    const finish=error=>{
      if(settled)return;settled=true;clearTimeout(timer);stop?.();signal?.removeEventListener('abort',aborted);
      error?reject(error):resolve();
    };
    const aborted=()=>finish(signal.reason??Error('Stopped'));
    const timer=setTimeout(()=>finish(Error('No microphone PCM through the Wi-Fi tunnel')),5000);
    if(signal?.aborted){aborted();return;}
    stop=microphone(port,pcm=>{if(pcm.length)finish();},finish);
    signal?.addEventListener('abort',aborted,{once:true});
  });
}

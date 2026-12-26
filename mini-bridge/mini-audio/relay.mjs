// shortcut: half-duplex with a 500ms tail; tune on hardware before adding interruptions.
export class Relay {
  input=Buffer.alloc(0);
  pending=null;
  prefill=Buffer.alloc(0);
  prefillAudible=false;
  playUntil=0;
  blockedUntil=0;
  constructor(send,write,now=()=>performance.now()) {this.send=send;this.write=write;this.now=now;}
  microphone(pcm) {
    if(this.now()<this.blockedUntil){this.input=Buffer.alloc(0);return;}
    // Network batches must not replay stale speech or terminate an otherwise healthy call.
    this.input=Buffer.concat([this.input,pcm]).subarray(-9600);
  }
  tick() {
    if(this.now()<this.blockedUntil){this.input=Buffer.alloc(0);return;}
    if(this.input.length<640)return;
    this.send(this.input.subarray(0,640));this.input=this.input.subarray(640);
  }
  metadata(message) {
    if(this.pending || message.format!=='pcm_s16le' || message.sampleRate!==48000 || message.channels!==1 || message.route!=='original' ||
      typeof message.streamId!=='string' || !message.streamId || message.streamId.length>80 ||
      !Number.isInteger(message.byteLength) || message.byteLength<=0 || message.byteLength>96000 || message.byteLength%2)
      throw Error('Unsupported or unpaired output audio');
    this.pending=message.byteLength;
  }
  output(pcm) {
    if(pcm.length!==this.pending)throw Error('Output PCM does not match its metadata');
    this.pending=null;
    const now=this.now();
    let audible=false;
    for(let p=0;p<pcm.length;p+=2)if(Math.abs(pcm.readInt16LE(p))>64){audible=true;break;}
    let output=pcm,gate=audible;
    if(this.prefill!==null){
      // Start with 300ms queued so live packet jitter cannot immediately starve ALSA.
      this.prefill=Buffer.concat([this.prefill,pcm]);
      this.prefillAudible||=audible;gate=this.prefillAudible;
      this.playUntil=now+this.prefill.length/96;
      output=this.prefill.length>=28800?this.prefill:null;
      if(output)this.prefill=null;
    }else this.playUntil=Math.max(now,this.playUntil)+pcm.length/96;
    if(this.playUntil-now>2000)throw Error('Speaker queue exceeded two seconds');
    if(gate){this.blockedUntil=this.playUntil+500;this.input=Buffer.alloc(0);}
    if(output)this.write(output);
    return audible;
  }
}

"""Offline wake-word detection. Never print recognized text or save microphone audio."""
import json
import sys
import array
import io
import wave


def amplify(pcm):
    samples=array.array('h',pcm)
    # RAW Mini is quiet; leave loud blocks alone instead of clipping speech.
    peak=max(map(abs,samples),default=0)
    gain=min(16,max(1,24000//max(1,peak)))
    return array.array('h',(value*gain for value in samples)).tobytes()


def is_wake(result):
    words=result.get('result', [])
    return any(first.get('word') == 'богдан' and second.get('word') == 'проснись'
               and min(first.get('conf',0),second.get('conf',0)) >= 0.85
               for first,second in zip(words,words[1:]))


def verify_clip(data, recognizer):
    if not 44 < len(data) <= 96044:
        raise ValueError('Invalid wake clip size')
    with wave.open(io.BytesIO(data), 'rb') as clip:
        if (clip.getnchannels(), clip.getsampwidth(), clip.getframerate(), clip.getcomptype()) != (1, 2, 16000, 'NONE'):
            raise ValueError('Invalid wake clip format')
        if not 16000 <= clip.getnframes() <= 48000:
            raise ValueError('Invalid wake clip duration')
        pcm = clip.readframes(48000)
        if len(pcm) != clip.getnframes() * 2:
            raise ValueError('Truncated wake clip')
    for offset in range(0, len(pcm), 2560):
        if recognizer.AcceptWaveform(amplify(pcm[offset:offset+2560])) and is_wake(json.loads(recognizer.Result())):
            return True
    return is_wake(json.loads(recognizer.FinalResult()))


def serve_clips(source, output, new_recognizer):
    print(json.dumps({'type': 'ready'}), file=output, flush=True)
    while header := source.read(4):
        if len(header) != 4:
            raise ValueError('Truncated wake frame')
        size = int.from_bytes(header, 'big')
        if not 44 < size <= 96044:
            raise ValueError('Invalid wake frame size')
        data = source.read(size)
        if len(data) != size:
            raise ValueError('Truncated wake frame')
        print(json.dumps({'wake': verify_clip(data, new_recognizer())}), file=output, flush=True)


def main():
    from vosk import Model, KaldiRecognizer, SetLogLevel
    SetLogLevel(-1)
    # A two-word phrase rejects the single-word confusions observed on this Mini.
    finite = sys.argv[1] == '--clip'
    worker = sys.argv[1] == '--worker'
    model = Model(sys.argv[2] if finite or worker else sys.argv[1])
    def new_recognizer():
        result = KaldiRecognizer(model, 16000, '["богдан проснись","банан проснись","алиса проснись","[unk]"]')
        result.SetWords(True)
        return result
    if worker:
        serve_clips(sys.stdin.buffer, sys.stdout, new_recognizer)
        return
    recognizer = new_recognizer()
    if finite:
        print(json.dumps({'wake': verify_clip(sys.stdin.buffer.read(96045), recognizer)}), flush=True)
        return
    print(json.dumps({'type': 'ready'}), flush=True)
    while data := sys.stdin.buffer.read(2560):
        if recognizer.AcceptWaveform(amplify(data)) and is_wake(json.loads(recognizer.Result())):
            print(json.dumps({'type': 'wake'}), flush=True)
            return


if __name__ == '__main__':
    main()

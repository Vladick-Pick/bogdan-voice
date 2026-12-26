import unittest
import array
import io
import json
import wave
from wake import is_wake, amplify, verify_clip, serve_clips


class WakeWordTests(unittest.TestCase):
    def test_confident_exact_phrase(self):
        self.assertTrue(is_wake({'result': [{'word': 'богдан', 'conf': 0.95},
                                            {'word': 'проснись', 'conf': 0.95}]}))

    def test_other_or_uncertain_speech_stays_local(self):
        for word, confidence in [('богдан', 0.4), ('богдана', 1), ('алиса', 1), ('[unk]', 1)]:
            self.assertFalse(is_wake({'result': [{'word': word, 'conf': confidence}]}))
        self.assertFalse(is_wake({}))
        self.assertFalse(is_wake({'result': [{'word': 'богдан', 'conf': 1}]}))
        self.assertFalse(is_wake({'result': [{'word': 'проснись', 'conf': 1},
                                            {'word': 'богдан', 'conf': 1}]}))
        self.assertFalse(is_wake({'result': [{'word': 'богдан', 'conf': 1},
                                            {'word': 'проснись', 'conf': 0.4}]}))

    def test_quiet_mini_pcm_is_amplified_without_integer_overflow(self):
        for before,after in [([0,100,-100],[0,1600,-1600]),
                             ([3000,-3000],[24000,-24000]),
                             ([32767,-32768],[32767,-32768])]:
            self.assertEqual(list(array.array('h',amplify(array.array('h',before).tobytes()))),after)
        with self.assertRaises(ValueError):
            amplify(b'\0')

    def test_bounded_clip_flushes_last_phrase_and_rejects_invalid_audio(self):
        class Recognizer:
            def AcceptWaveform(self, data):
                return False
            def FinalResult(self):
                return json.dumps({'result': [{'word': 'богдан', 'conf': .99}, {'word': 'проснись', 'conf': .99}]})
        data = io.BytesIO()
        with wave.open(data, 'wb') as clip:
            clip.setparams((1, 2, 16000, 0, 'NONE', ''))
            clip.writeframes(b'\0' * 96000)
        self.assertTrue(verify_clip(data.getvalue(), Recognizer()))
        for invalid in [b'', data.getvalue()[:-2], data.getvalue()+b'\0']:
            with self.assertRaises(ValueError):
                verify_clip(invalid, Recognizer())
        bad_rate = bytearray(data.getvalue());bad_rate[24:28] = (48000).to_bytes(4, 'little')
        with self.assertRaises(ValueError):
            verify_clip(bytes(bad_rate), Recognizer())

    def test_worker_frames_reset_recognizer_and_emit_only_verdicts(self):
        data = io.BytesIO()
        with wave.open(data, 'wb') as clip:
            clip.setparams((1, 2, 16000, 0, 'NONE', ''))
            clip.writeframes(b'\0' * 32000)
        wav = data.getvalue()
        created = []
        class Recognizer:
            def AcceptWaveform(self, data):
                return False
            def FinalResult(self):
                return json.dumps({'result': [{'word': 'богдан', 'conf': 1}, {'word': 'проснись', 'conf': 1}]} if len(created) == 1 else {})
        def new_recognizer():
            created.append(True)
            return Recognizer()
        frame = len(wav).to_bytes(4, 'big') + wav
        output = io.StringIO()
        serve_clips(io.BytesIO(frame + frame), output, new_recognizer)
        self.assertEqual(len(created), 2)
        self.assertEqual([json.loads(line) for line in output.getvalue().splitlines()], [{'type': 'ready'}, {'wake': True}, {'wake': False}])
        for invalid in [b'\0', (0).to_bytes(4, 'big'), (96045).to_bytes(4, 'big'), frame[:-1]]:
            with self.assertRaises(ValueError):
                serve_clips(io.BytesIO(invalid), io.StringIO(), new_recognizer)


if __name__ == '__main__':
    unittest.main()

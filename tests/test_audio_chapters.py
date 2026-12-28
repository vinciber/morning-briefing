import importlib.util
import json
import math
import struct
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from audio_chapters import make_it_chapters, sanitize_audio_text, validate_narrative


def test_sanitize_audio_text_fixes_gold_and_calendar_dates():
    italian = "L’orologio di oro è in calo. Mercoledì 16/09 – Tasso Fed Funds."
    assert sanitize_audio_text(italian) == "L'oro è in calo. Mercoledì 16 settembre – Tasso Fed Funds."
    assert sanitize_audio_text("The gold clock is down on 16/09.", 'en') == \
        "The gold is down on September 16."


def test_make_and_translate_chapters_keep_sanitized_audio_text():
    chapters = make_it_chapters(
        {'chapters_it': {'apertura': 'Buongiorno', 'asia': 'L’orologio di oro, 16/09.'}},
        {'crypto': 'Cripto'},
        {'close': 'Fine'},
    )
    asia = next(chapter for chapter in chapters if chapter['id'] == 'asia')
    assert asia['text'] == "L'oro, 16 settembre."

    translated = validate_narrative(
        [dict(chapter, text='The gold clock, 16/09.') for chapter in chapters], 'en')
    translated_asia = next(chapter for chapter in translated if chapter['id'] == 'asia')
    assert translated_asia['text'] == 'The gold, September 16.'


def test_wrapped_finance_and_deterministic_translation_identity():
    chapters = make_it_chapters({'chapters_it': {'apertura': 'Buongiorno', 'asia': 'Asia'}},
                               {'crypto': 'Cripto'}, {'close': 'Fine'})
    assert [c['id'] for c in chapters] == ['intro', 'asia', 'crypto', 'close']
    translated = [dict(c, text='English', title='Untrusted title') for c in reversed(chapters)]
    result = validate_narrative(translated, 'en', [c['id'] for c in chapters])
    assert [c['id'] for c in result] == [c['id'] for c in chapters]
    assert result[0]['title'] == 'Opening'
    assert validate_narrative(translated[:-1], 'en', [c['id'] for c in chapters]) == []


@pytest.fixture
def tts(monkeypatch, tmp_path):
    voice_module = types.ModuleType('piper.voice')
    class Voice:
        texts = []
        @classmethod
        def load(cls, path): return cls()
        def synthesize(self, text, wav, length_scale):
            self.texts.append(text)
            wav.setparams((1, 2, 16000, 0, 'NONE', 'not compressed'))
            count = int(16000 * length_scale)
            wav.writeframes(b''.join(struct.pack('<h', int(3000 * math.sin(i / 7))) for i in range(count)))
    voice_module.PiperVoice = Voice
    monkeypatch.setitem(sys.modules, 'piper', types.ModuleType('piper'))
    monkeypatch.setitem(sys.modules, 'piper.voice', voice_module)
    spec = importlib.util.spec_from_file_location('review_tts', Path(__file__).resolve().parents[1] / 'src/tts.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.INPUT_PATH = tmp_path / 'briefing.json'
    module.OUTPUT_DIR = tmp_path / 'audio'
    module.MODEL_DIR = tmp_path / 'models'
    module.MODEL_DIR.mkdir()
    for name in ('it_IT-paola-medium.onnx', 'en_US-amy-medium.onnx'):
        (module.MODEL_DIR / name).touch()
    script = {'date': '2026-09-09'}
    for lang in ('it', 'en'):
        script[f'audio_narrative_{lang}'] = [
            {'id': 'finance', 'title': 'Markets', 'text': 'BTC +2%'},
            {'id': 'crypto', 'title': 'Crypto', 'text': 'ETH'},
            {'id': 'close', 'title': 'Close', 'text': 'Fine'}]
        script[f'audio_script_{lang}'] = 'BTC +2%\n\nETH\n\nFine'
    module.INPUT_PATH.write_text(json.dumps(script))
    return module


def test_real_mp3_offsets_pauses_and_language_normalization(tts):
    assert len(tts.run()) == 2
    result = json.loads(tts.INPUT_PATH.read_text())
    it, en = result['audio_manifest_it'], result['audio_manifest_en']
    assert it['chapters'][1]['start_ms'] == 1700
    assert en['chapters'][1]['start_ms'] == 1600
    assert it['duration_ms'] > en['duration_ms']
    assert 'Bitcoin' in tts.PiperVoice.texts[0]
    assert 'percento' in tts.PiperVoice.texts[0]
    assert all(c['end_ms'] <= it['duration_ms'] for c in it['chapters'])
    # Narrative survives a retry; each artifact is exported once, then measured.
    assert len(tts.run()) == 2
    assert json.loads(tts.INPUT_PATH.read_text())['audio_narrative_it']


def test_failed_export_never_persists_fresh_manifest(tts, monkeypatch):
    def fail(*a, **kw): raise OSError('synthetic export failure')
    monkeypatch.setattr(tts.AudioSegment, 'export', fail)
    assert tts.run() == []
    result = json.loads(tts.INPUT_PATH.read_text())
    assert 'audio_manifest_it' not in result and 'audio_manifest_en' not in result
    assert result['audio_narrative_it'][0]['text'] == 'BTC +2%'

def test_actual_text_before_synthesis(tts):
    for lang, source, expected in (
        ('it', 'ETF −13,2 milioni, −0,05% BCE CPI $+12.6M', ('meno 13 virgola 2', 'percento', 'Banca centrale europea')),
        ('en', 'ETF −13.2 million, −0.05% ECB CPI $+12.6M', ('minus 13 point 2', 'percent', 'European Central Bank')),
    ):
        tts.PiperVoice.texts.clear()
        tts.assemble_audio(tts.PiperVoice(), [{'id': 'crypto', 'title': '', 'text': source}], lang)
        spoken = tts.PiperVoice.texts[0]
        assert all(part in spoken for part in expected)
        from voice_text import voice_issues
        assert not voice_issues(spoken, lang)


def test_duration_limit_boundary(tts):
    tts.enforce_duration_limit(240_000)
    with pytest.raises(ValueError, match='Audio duration exceeds four minutes'):
        tts.enforce_duration_limit(240_001)


def test_overlong_assembled_episode_never_exports_or_publishes_manifest(tts, monkeypatch):
    failures = []
    monkeypatch.setattr(tts, 'record_failure', failures.append)
    monkeypatch.setattr(tts, 'assemble_audio', lambda *args: (tts.AudioSegment.silent(duration=240_001), []))
    def fail_if_exported(*args, **kwargs):
        pytest.fail('overlong audio must not be exported')
    monkeypatch.setattr(tts.AudioSegment, 'export', fail_if_exported)
    assert tts.run() == []
    result = json.loads(tts.INPUT_PATH.read_text())
    assert 'audio_manifest_it' not in result and 'audio_manifest_en' not in result
    assert result['audio_narrative_it'][0]['text'] == 'BTC +2%'
    assert failures == ['semantic:tts:it:Audio duration exceeds four minutes',
                        'semantic:tts:en:Audio duration exceeds four minutes']


def test_mp3_padding_cannot_exceed_duration_limit(tts, monkeypatch):
    failures = []
    monkeypatch.setattr(tts, 'record_failure', failures.append)
    monkeypatch.setattr(tts, 'assemble_audio', lambda *args: (tts.AudioSegment.silent(duration=240_000), []))
    monkeypatch.setattr(tts.AudioSegment, 'export', lambda self, path, **kwargs: Path(path).write_bytes(b'synthetic'))
    monkeypatch.setattr(tts.AudioSegment, 'from_mp3', lambda *args: tts.AudioSegment.silent(duration=240_001))
    assert tts.run() == []
    result = json.loads(tts.INPUT_PATH.read_text())
    assert 'audio_manifest_it' not in result and 'audio_manifest_en' not in result
    assert not list(tts.OUTPUT_DIR.glob('*.mp3'))
    assert len(failures) == 2 and all('duration exceeds four minutes' in f for f in failures)

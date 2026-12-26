"""Offline reproduction of the 26 Dec news translation gate (not a raw LLM transcript)."""
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from chapter_translation import TranslationError, translate_chapters
from numeric_guard import translation_quantities_match
from voice_text import prepare_voice_text, voice_issues


def chapter(cid, text):
    return {'id': cid, 'title': cid, 'text': text}


@pytest.mark.parametrize('italian,english', [
    ('680 miliardi di dollari', '$680bn'),
    ('680 miliardi di dollari', '$680 billion'),
    ('2,5 miliardi di dollari', '$2.5bn'),
    ('1.234,5 milioni di dollari', '$1,234.5 million'),
    ('1.234 dollari', '$1,234'),
    ('12,6 milioni di dollari', 'USD 12.6 million'),
    ('un aumento di +12,6 milioni di dollari', 'an increase of +$12.6mn'),
    ('-12,6 milioni di dollari', '-$12.6m'),
    ('1,2 bilioni di dollari', '$1.2tn'),
    ('0 dollari', '$0'),
])
def test_money_notation_equivalence(italian, english):
    assert translation_quantities_match(italian, english)


@pytest.mark.parametrize('italian,english', [
    ('680 miliardi di dollari', '$680 million'),
    ('680 miliardi di dollari', '$68bn'),
    ('1.234,5 milioni di dollari', '$234.5 million'),
    ('-12,6 milioni di dollari', '$12.6mn'),
    ('12,6 milioni di dollari', '$12.6bn'),
    ('1,2 bilioni di dollari', '$1.2 billion'),
    ('1234 dollari', '$1.234'),
    ('12,6 milioni di dollari', 'dollars'),
    ('12,6 milioni di dollari', '$12.6mn and $12.6mn'),
    ('1.2.3 milioni di dollari', '$1.2.3 million'),
])
def test_real_changes_still_refused(italian, english):
    assert not translation_quantities_match(italian, english)


@pytest.mark.parametrize('text,expected', [
    ('$680bn', '680 billion dollars'),
    ('$680 billion', '680 billion dollars'),
    ('$1,234.5 million', '1234 point 5 million dollars'),
    ('USD 12.6 million', '12 point 6 million dollars'),
    ('$1.2tn', '1 point 2 trillion dollars'),
])
def test_money_speech_preserves_scale(text, expected):
    actual = prepare_voice_text(text, 'en')
    assert actual == expected
    assert not voice_issues(actual, 'en')


def test_parity_preserves_good_news_without_retries():
    source = [chapter('notizie', 'Il costo è di 680 miliardi di dollari.')]
    calls = []
    def call(chapters):
        calls.append(chapters)
        return {'audio_chapters_en': [chapter('notizie', 'The cost is $680bn.')]}
    result = translate_chapters(call, source, {})
    assert len(calls) == 1
    assert '$680bn' in result[0]['text']
    assert '680 miliardi' in source[0]['text']


def test_genuine_mismatch_removes_numeric_sentences_in_both_languages():
    source = [chapter('notizie', 'Il costo è di 680 miliardi di dollari. I mercati attendono aggiornamenti.'),
              chapter('close', 'Grazie.')]
    calls = []
    en = {'notizie': 'The cost is $680 million. Markets await updates.', 'close': 'Thank you.'}
    def call(chapters):
        calls.append([c['id'] for c in chapters])
        return {'audio_chapters_en': [chapter(c['id'], en[c['id']]) for c in chapters]}
    result = translate_chapters(call, source, {})
    assert calls == [['notizie','close'], ['notizie'], ['notizie']]
    assert [c['id'] for c in result] == ['notizie','close']
    assert '680' not in source[0]['text'] and '680' not in result[0]['text']
    assert 'I mercati attendono aggiornamenti.' in source[0]['text']
    assert 'Markets await updates.' in result[0]['text']
    assert 'omessi' in source[0]['text'] and 'omitted' in result[0]['text']
    assert translation_quantities_match(source[0]['text'], result[0]['text'])
    assert result[1]['text'] == 'Thank you.'


@pytest.mark.parametrize('english', ['The cost is $680 million.',
                                  'The cost is $680 million. The rest is unknown.'])
def test_empty_or_unaligned_news_is_explicitly_unavailable(english):
    source = [chapter('notizie', 'Il costo è di 680 miliardi di dollari.')]
    result = translate_chapters(lambda _: {'audio_chapters_en': [chapter('notizie', english)]}, source, {})
    assert 'non ha superato' in source[0]['text']
    assert 'did not pass' in result[0]['text']
    assert '680' not in source[0]['text'] + result[0]['text']
    assert translation_quantities_match(source[0]['text'], result[0]['text'])


def test_missing_translation_is_not_mislabeled_as_numeric_omission():
    source = [chapter('notizie', 'Il costo è di 680 miliardi di dollari.')]
    with pytest.raises(TranslationError) as error:
        translate_chapters(lambda _: {'audio_chapters_en': []}, source, {})
    assert error.value.fingerprint == 'transient:translation:notizie=missing'
    assert '680' in source[0]['text']


def test_saturday_pipeline_replays_numeric_mismatch_without_live_services(monkeypatch, tmp_path):
    import summarizer
    class Saturday(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 26, 6, 45, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)
    monkeypatch.setattr(summarizer, 'datetime', Saturday)
    monkeypatch.setattr(summarizer, 'briefing_date', lambda: '2026-12-26')
    monkeypatch.setattr(summarizer, 'Groq', lambda **_: object())
    monkeypatch.setattr(summarizer, 'GROQ_API_KEYS', [('SYNTHETIC', 'not-a-key')])
    monkeypatch.setattr(summarizer, 'GEMINI_API_KEYS', [])
    monkeypatch.setattr(summarizer, 'ROOT', tmp_path)
    monkeypatch.setattr(summarizer, 'record_failure', lambda reason: pytest.fail(reason))
    for name in ('INPUT_PATH', 'MARKET_DATA_PATH', 'HISTORY_PATH', 'OUTPUT_PATH'):
        monkeypatch.setattr(summarizer, name, tmp_path / f'{name}.json')
    summarizer.INPUT_PATH.write_text(json.dumps([{'title': 'Synthetic trade-cost article', 'snippet': '',
        'source': 'Synthetic', 'category': 'mercati', 'relevance_score': 1}]))
    summarizer.MARKET_DATA_PATH.write_text(json.dumps({
        'btc_etf_data': {'status': 'unverified', 'fallbacks': []},
        'sp500': {'change': '+0.82%', 'change_period': 'vs_previous_close', 'session_date': '2026-12-24'},
        'crypto': {'prices': {'BTC': {'change': '-2.53%', 'change_period': '24h'}}}}))
    translations = []
    def model(*args, purpose, **kwargs):
        if purpose == 'analysis':
            data = {'sentiment': {'label': 'neutral', 'reason_it': 'Mercati.', 'reason_en': 'Markets.'}}
        elif purpose == 'article_impacts':
            data = {'article_impacts': []}
        elif purpose.startswith('audio_it_finance'):
            data = {'apertura': 'Buongiorno.', 'chiusure': 'Seduta regolare.',
                    'notizie': 'Il costo è di 680 miliardi di dollari. I mercati attendono aggiornamenti.',
                    'macro': 'Dati in aggiornamento.'}
        elif purpose == 'audio_it_crypto':
            data = {'crypto': 'Passiamo ora alle criptovalute.'}
        elif purpose == 'audio_it_close':
            data = {'close': 'Grazie.'}
        else:
            source = json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            translations.append([c['id'] for c in source])
            english = {'intro': 'Good morning.', 'chiusure': 'Regular session.',
                       'notizie': 'The cost is $680 million. Markets await updates.',
                       'macro': 'Data being updated.', 'crypto': 'Now to cryptocurrency.', 'close': 'Thank you.'}
            data = {'audio_chapters_en': [dict(c,text=english[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])
    monkeypatch.setattr(summarizer, 'complete_with_morning_fallback', model)
    result = summarizer.run()
    assert result is not None and summarizer.OUTPUT_PATH.exists()
    assert len(translations) == 3 and translations[1:] == [['notizie'], ['notizie']]
    assert '680' not in result['audio_script_it'] + result['audio_script_en']
    assert 'omessi' in result['audio_script_it'] and 'omitted' in result['audio_script_en']
    assert [c['id'] for c in result['audio_narrative_it']] == [c['id'] for c in result['audio_narrative_en']]
    assert result['market_data_raw']['btc_etf_status']['status'] == 'unverified'
    assert 'ETF flow' not in result['audio_script_en']

import json
import sys
import types
from datetime import date
from types import SimpleNamespace

import pytest

from chapter_translation import TranslationError, translate_chapters
from claim_guard import clean_claims, evidence, sentence_issue
from numeric_guard import (clean_market_sentences, label_market_periods, script_market_issues,
                           translation_quantities_match)
from voice_text import prepare_voice_text, voice_issues

FT = 'Bank of England to raise rates in February and at least once more in 2027 in a central scenario.'
# Published on 24 December 2026.
BAD_IT = 'La decisione della Banca d’Italia di aumentare i tassi a febbraio segna un nuovo passo.'
BAD_EN = 'The Bank of Italy’s decision to raise rates in February marks a new step.'


@pytest.mark.parametrize('sentence', [
    BAD_IT, BAD_EN,
    'La Bank of England ha deciso di alzare i tassi a febbraio.',
    'La BCE ha deciso di alzare i tassi.',
    'È consigliabile rivedere le strategie di allocazione.',
])
def test_unsupported_claims_are_removed(sentence):
    assert sentence_issue(sentence, evidence([FT]))
    assert clean_claims(f'{sentence} Mercati aperti.', evidence([FT])) == 'Mercati aperti.'


def test_attributed_forecast_and_non_rate_statements_pass():
    supported = evidence([FT])
    for sentence in ('Secondo il Financial Times, la Bank of England potrebbe alzare i tassi a febbraio.',
                     'La Bank of England alzerà i tassi a febbraio, secondo il Financial Times.',
                     'La Banca d’Italia taglia le stime del PIL.'):
        assert sentence_issue(sentence, supported) is None


def test_official_rate_cards_prove_a_decision_and_disprove_no_change():
    market = {'macro_calendar_eu': {'ecb_rate': {'value': '2.75%', 'previous': '2.50%',
                                                'changed_on': '2026-12-23'}}}
    supported = evidence([], market, date(2026, 12, 24))
    assert sentence_issue('La BCE ha alzato i tassi.', supported) is None
    assert sentence_issue('Tassi BCE senza variazioni recenti.', supported)
    assert sentence_issue('La BCE ha tagliato i tassi.', supported)


def test_quantities_accept_common_translation_forms():
    assert translation_quantities_match('3,5 miliardi di dollari', '$3.5 billion')
    assert translation_quantities_match('lo 0,5 per cento', '0.5%')
    assert translation_quantities_match('tra 3,50%-3,75%', 'between 3.50% and 3.75%')
    assert not translation_quantities_match('‑0,15%', '0.15%')


def test_unlabelled_verified_figures_keep_the_chapter_alive():
    market = {'sp500': {'change': '+0.8%', 'change_period': 'vs_previous_close'}}
    text = 'Il S&P\u202f500 è in rialzo dello 0,8\u202f%.'
    assert not clean_market_sentences(text, market)  # what emptied chapters before
    labelled = label_market_periods(text, market, 'it')
    assert 'chiusura precedente' in labelled
    assert clean_market_sentences(labelled, market) == labelled
    wrong = 'Il S&P 500 è in rialzo dello 1,8%.'
    assert label_market_periods(wrong, market, 'it') == wrong
    assert script_market_issues('Il BTP decennale è stabile.', {'btp_10y': {'change': 'N/A'}})


@pytest.mark.parametrize('language,text', [
    ('it', 'un calo di -1,2 punti'), ('it', 'spread a +3 punti base'), ('it', 'a 1.234,56 punti'),
    ('it', 'guadagno di +120 punti'), ('en', 'a move of +3 basis points'), ('en', 'down -1.2 points'),
    ('en', 'at 1,234.56 points'), ('it', 'variazione del ‑0,4 %'),
    ('it', 'Il dollaro è a 104,73.'), ('en', 'The index is at 104.73.'),
    ('it', 'un calo di -1,432.4 milioni.'),
])
def test_speech_notation_that_crashed_piper(language, text):
    assert not voice_issues(prepare_voice_text(text, language), language)


def test_english_thousands_are_not_read_as_decimals():
    assert prepare_voice_text('gold at $4,703', 'en') == 'gold at 4703 dollars'


def chapter(cid, text):
    return {'id': cid, 'title': cid, 'text': text}


SOURCE = [chapter('asia', 'Il mercato sale del 1%.'), chapter('crypto', 'Cripto.'), chapter('close', 'Fine.')]
GOOD = {'asia': 'The market is up 1%.', 'crypto': 'Crypto.', 'close': 'End.'}


def test_only_the_bad_chapter_is_retried():
    calls = []

    def call(chapters):
        calls.append([c['id'] for c in chapters])
        texts = dict(GOOD, asia='The market is up 2%.') if len(calls) == 1 else GOOD
        return {'audio_chapters_en': [chapter(c['id'], texts[c['id']]) for c in chapters]}

    result = translate_chapters(call, SOURCE, {})
    assert calls == [['asia', 'crypto', 'close'], ['asia']]
    assert [c['id'] for c in result] == ['asia', 'crypto', 'close']


def test_unreadable_response_is_a_transient_failure():
    with pytest.raises(TranslationError) as error:
        translate_chapters(lambda chapters: {'audio_chapters_en': 'not json'}, SOURCE, {})
    assert error.value.fingerprint.startswith('transient:translation:')


@pytest.mark.parametrize('response', [
    {},
    {'audio_chapters_en': [chapter('asia', GOOD['asia']), chapter('asia', GOOD['asia'])]},
])
def test_incomplete_translation_never_passes_and_retries_are_bounded(response):
    calls = []
    with pytest.raises(TranslationError) as error:
        translate_chapters(lambda chapters: calls.append(1) or response, SOURCE, {})
    assert len(calls) == 4
    assert error.value.fingerprint.startswith('transient:translation:')


def test_full_summary_run_with_fake_models(monkeypatch, tmp_path):
    groq = types.ModuleType('groq')
    groq.Groq = lambda **_: object()
    sys.modules.setdefault('groq', groq)
    import summarizer
    from datetime import datetime, timezone
    class FixtureClock(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 24, 7, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)
    monkeypatch.setattr(summarizer, 'datetime', FixtureClock)
    monkeypatch.setattr(summarizer, 'Groq', lambda **_: object())
    monkeypatch.setattr(summarizer, 'GROQ_API_KEYS', [('SYNTHETIC', 'x')])
    monkeypatch.setattr(summarizer, 'GEMINI_API_KEYS', [])
    monkeypatch.setattr(summarizer, 'ROOT', tmp_path)
    for name in ('INPUT_PATH', 'MARKET_DATA_PATH', 'HISTORY_PATH', 'OUTPUT_PATH'):
        monkeypatch.setattr(summarizer, name, tmp_path / f'{name}.json')
    summarizer.INPUT_PATH.write_text(json.dumps([{
        'title': FT, 'snippet': '', 'source': 'FT', 'category': 'mercati', 'relevance_score': 1}]))
    summarizer.MARKET_DATA_PATH.write_text(json.dumps({
        'btc_etf_data': {'status': 'unverified', 'fallbacks': []},
        'nikkei': {'change': '+1.0%', 'change_period': 'vs_previous_close', 'session_date': '2026-12-23'},
        'sp500': {'change': '+0.82%', 'change_period': 'vs_previous_close', 'session_date': '2026-12-23'},
        'crypto': {'prices': {'BTC': {'change': '-2.53%', 'change_period': '24h'}}}}))

    def model(*args, purpose, **kwargs):
        if purpose == 'analysis':
            data = {'sentiment': {'reason_it': BAD_IT, 'reason_en': BAD_EN}}
        elif purpose == 'article_impacts':
            data = {'article_impacts': []}
        elif purpose.startswith('audio_it_finance'):
            data = {key: f'Il Nikkei sale del 1,0%. {BAD_IT} Seduta regolare.' for key in
                    ('apertura', 'asia', 'occidente', 'geopolitica', 'macro', 'chiusure',
                     'notizie', 'wall_street', 'europa', 'commodities')}
        elif purpose == 'audio_it_crypto':
            data = {'crypto': 'Passiamo ora alle criptovalute.'}
        elif purpose == 'audio_it_close':
            data = {'close': 'Grazie.'}
        else:
            source = json.loads(kwargs['messages'][1]['content'].split(':\n\n', 1)[1].split('\n\nREQUISITO')[0])
            data = {'audio_chapters_en': [
                dict(c, text='Nikkei up 1.0% versus the previous close. Regular session.'
                     if 'Nikkei' in c['text'] else 'Regular session.') for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])

    monkeypatch.setattr(summarizer, 'complete_with_morning_fallback', model)
    result = summarizer.run()
    assert result is not None
    published = json.dumps(result, ensure_ascii=False)
    assert 'Banca d’Italia' not in published and 'Bank of Italy' not in published
    assert 'ETF degli' not in result['audio_script_it'] and 'ETF flow' not in result['audio_script_en']
    assert result['market_data_raw']['btc_etf_flow'] == {'value': 'N/A', 'change': 'Dato ETF non verificato'}
    assert result['date'] == summarizer.briefing_date()
    assert 'btc_etf_data' not in result['market_data_raw']
    assert result['market_data_raw']['btc_etf_status']['status'] == 'unverified'
    assert [c['id'] for c in result['audio_narrative_it']] == [c['id'] for c in result['audio_narrative_en']]


def test_jobless_claims_day_moves_before_a_holiday():
    groq = types.ModuleType('groq')
    groq.Groq = object
    sys.modules.setdefault('groq', groq)
    from summarizer import jobless_claims_day
    assert jobless_claims_day(date(2026, 12, 24)) == date(2026, 12, 24)
    assert jobless_claims_day(date(2026, 11, 26)) == date(2026, 11, 25)


def test_normalizer_does_not_reintroduce_blocked_acronyms(monkeypatch):
    voice = types.ModuleType('piper.voice')
    voice.PiperVoice = object
    package = types.ModuleType('piper')
    package.voice = voice
    monkeypatch.setitem(sys.modules, 'piper', package)
    monkeypatch.setitem(sys.modules, 'piper.voice', voice)
    monkeypatch.delitem(sys.modules, 'tts', raising=False)
    import tts
    assert tts.briefing_to_text({'audio_script_it': 'Il TLT sale. Il CPI rallenta.'}, 'it')
    monkeypatch.delitem(sys.modules, 'tts')

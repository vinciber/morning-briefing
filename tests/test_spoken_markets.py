"""The dated 28 December incident, plus tamper and boundary fixtures."""
import pytest
from chapter_completion import complete_chapters
from numeric_guard import script_market_issues
from spoken_markets import final_market_issues, render_groups, notable_crypto
from voice_text import prepare_voice_text


def daily(change, day):
    return {'change': change, 'change_period': 'vs_previous_close', 'session_date': day}


def crypto(change):
    return {'change': change, 'change_period': '24h'}


MARKET = {
    'nikkei': daily('-0.49%', '2026-12-28'), 'shanghai': daily('-0.25%', '2026-12-28'),
    'hang_seng': daily('-1.18%', '2026-12-28'), 'sp500': daily('+0.71%', '2026-12-24'),
    'nasdaq': daily('+0.63%', '2026-12-24'), 'stoxx_600': daily('+0.93%', '2026-12-23'),
    'ftse_mib': daily('+1.10%', '2026-12-23'),
    'crypto': {'prices': {'BTC': crypto('-2.20%'), 'ETH': crypto('-2.24%'),
                          'SOL': crypto('-1.86%'), 'BNB': crypto('-2.43%')}}}


def chapter(cid, text):
    return {'id': cid, 'title': cid, 'text': text}


def test_28_december_replay_from_actual_values():
    it, en, missing = complete_chapters(
        [chapter('asia', 'I futures indicano un avvio positivo.'),
         chapter('crypto', 'Passiamo ora alle criptovalute. Nessun movimento rilevante è stato osservato su altre altcoin. Il sentiment è a 13.')],
        [chapter('asia', 'Futures indicate a positive start.'),
         chapter('crypto', 'Now to cryptocurrencies. No significant movement has been observed on other altcoins. Sentiment is at 13.')], MARKET)
    assert not missing
    a, w, c = [x['text'] for x in it]
    assert a.count('28 dicembre') == 1 and a.count('chiusura precedente') == 1
    assert all(v in a for v in ('0,49%', '0,25%', '1,18%'))
    assert w.count('24 dicembre') == w.count('23 dicembre') == 1
    assert w.count('chiusura precedente') == 2
    assert 'ETF EXSA che replica lo STOXX 600' in w
    assert c.index('Bitcoin') < c.index('sentiment')
    assert 'Nessun movimento' not in c and 'No significant' not in en[-1]['text']
    assert all(v in c for v in ('Bitcoin', '2,2%', 'Ethereum', '2,24%', 'BNB', '2,43%'))
    assert 'Solana' not in c
    for lang, chapters in (('it', it), ('en', en)):
        for item in chapters:
            assert not final_market_issues(item['text'], MARKET, language=lang)
            assert 'meno ' not in prepare_voice_text(item['text'], lang) if lang == 'it' else 'minus ' not in prepare_voice_text(item['text'], lang)


@pytest.mark.parametrize('tamper', [
    lambda x: x.replace('28 dicembre', '27 dicembre'),
    lambda x: x.replace('perde', 'guadagna'),
    lambda x: x.replace('0,49%', '0,48%'),
    lambda x: x.replace('0,49%', '0,25%').replace('cede lo 0,25%', 'cede lo 0,49%'),
    lambda x: x.replace('Shanghai', 'Il Nikkei'),
    lambda x: x.replace('Shanghai', 'Un indice sconosciuto'),
    lambda x: x.replace('0,49%', '-0,49%'),
    lambda x: x.replace('rispetto alla chiusura precedente', 'nella settimana'),
])
def test_group_tamper_refused(tamper):
    original, _ = render_groups(('nikkei', 'shanghai', 'hang_seng'), MARKET, 'vs_previous_close')
    assert not final_market_issues(original, MARKET, 'it')
    assert final_market_issues(tamper(original), MARKET, 'it')
    # The model is still forbidden to output multi-instrument sentences.
    assert script_market_issues(original, MARKET)


def test_date_mixing_is_not_accepted():
    actual, _ = render_groups(('sp500', 'stoxx_600'), MARKET, 'vs_previous_close')
    wrong = actual.split('.')[0] + '; L’ETF EXSA che replica lo STOXX 600 guadagna lo 0,93%.'
    assert final_market_issues(wrong, MARKET, 'it')


def test_missing_or_malformed_daily_date_excluded():
    feed = {'sp500': daily('+0.71%', None), 'nasdaq': daily('about +0.63%', '2026-12-24')}
    assert render_groups(('sp500', 'nasdaq'), feed, 'vs_previous_close') == ('', '')


def test_unchanged_and_negative_24h_period_rules():
    feed = {'crypto': {'prices': {'BTC': crypto('0%'), 'ETH': crypto('-2.00%'),
                                  'BNB': crypto('-2.01%'), 'SOL': {'change': '+99%', 'change_period': 'weekly'}}}}
    assert notable_crypto(feed) == ('BNB',)
    it, en = render_groups(('BTC', 'BNB'), feed, '24h')
    assert '0%' in it and 'invariato' in it and '2,01%' in it
    assert not final_market_issues(it, feed, 'it')
    assert not final_market_issues(en, feed, 'en')
    assert final_market_issues(en, feed, 'it')
    assert script_market_issues('BNB rises 2.01% over 24 hours.', feed)


def test_crypto_existing_bitcoin_remains_and_missing_altcoin_added():
    it, en, _ = complete_chapters([chapter('crypto', 'Bitcoin perde il 2,2% nelle 24 ore.')],
        [chapter('crypto', 'Bitcoin falls 2.2% over 24 hours.')], MARKET)
    assert it[-1]['text'].count('Bitcoin') == 1
    assert 'Ethereum' in it[-1]['text'] and 'BNB' in it[-1]['text']
    assert not final_market_issues(it[-1]['text'], MARKET, 'it')


def test_spoken_etf_article_agrees_with_expansion():
    assert prepare_voice_text('L’ETF EXSA guadagna.', 'it') == 'Il fondo negoziato in borsa EXSA guadagna.'
    assert prepare_voice_text("l'ETF EXSA guadagna.", 'it') == 'il fondo negoziato in borsa EXSA guadagna.'


def test_stock_sentiment_uses_same_reading_in_both_languages():
    feed = {**MARKET, 'crypto': {**MARKET['crypto'], 'fear_greed': {'value': '13', 'class': 'Extreme Fear'}}}
    it, en, missing = complete_chapters(
        [chapter('crypto', 'Il sentiment di mercato è marcato da un valore di 13, classificato come paura estrema.')],
        [chapter('crypto', 'Market sentiment is marked by a value of 13, classified as Extreme Fear.')], feed)
    assert not missing
    assert 'L’indice di paura e avidità è a 13, in zona di paura estrema.' in it[-1]['text']
    assert 'The Fear and Greed Index is at 13, in the extreme fear range.' in en[-1]['text']
    assert it[-1]['text'].index('Bitcoin') < it[-1]['text'].index('indice di paura')


def test_stock_sentiment_without_feed_is_not_invented():
    it, en, _ = complete_chapters([chapter('crypto', 'Il sentiment di mercato è marcato da un valore di 13.')],
        [chapter('crypto', 'Market sentiment is marked by a value of 13.')], MARKET)
    assert 'in zona di' not in it[-1]['text'] and 'in the extreme fear range' not in en[-1]['text']


def test_full_monday_pipeline_rebuilds_invalid_model_prose(monkeypatch, tmp_path):
    import json
    from datetime import datetime, timezone
    from types import SimpleNamespace
    import summarizer
    class Monday(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 28, 6, 45, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz else value.replace(tzinfo=None)
    monkeypatch.setattr(summarizer, 'datetime', Monday)
    monkeypatch.setattr(summarizer, 'briefing_date', lambda: '2026-12-28')
    monkeypatch.setattr(summarizer, 'Groq', lambda **_: object())
    monkeypatch.setattr(summarizer, 'GROQ_API_KEYS', [('SYNTHETIC', 'not-a-key')])
    monkeypatch.setattr(summarizer, 'GEMINI_API_KEYS', [])
    monkeypatch.setattr(summarizer, 'ROOT', tmp_path)
    monkeypatch.setattr(summarizer, 'record_failure', lambda reason: pytest.fail(reason))
    for name in ('INPUT_PATH', 'MARKET_DATA_PATH', 'HISTORY_PATH', 'OUTPUT_PATH'):
        monkeypatch.setattr(summarizer, name, tmp_path / f'{name}.json')
    summarizer.INPUT_PATH.write_text(json.dumps([{'title': 'Synthetic market article', 'snippet': '',
        'source': 'Synthetic', 'category': 'mercati', 'relevance_score': 1}]))
    feed = {**MARKET, 'crypto': {**MARKET['crypto'], 'fear_greed': {'value': '13', 'class': 'Extreme Fear'}},
            'btc_etf_data': {'status': 'unverified', 'fallbacks': []}}
    summarizer.MARKET_DATA_PATH.write_text(json.dumps(feed))
    def model(*args, purpose, **kwargs):
        if purpose == 'analysis':
            data = {'sentiment': {'label': 'neutral', 'reason_it': 'Mercati.', 'reason_en': 'Markets.'}}
        elif purpose == 'article_impacts':
            data = {'article_impacts': []}
        elif purpose.startswith('audio_it_finance'):
            data = {'apertura': 'Buongiorno.', 'asia': 'Nikkei e Shanghai salgono del 9% rispetto alla chiusura precedente.',
                    'occidente': 'S&P 500 e Nasdaq salgono del 9% rispetto alla chiusura precedente.', 'macro': 'Dati in aggiornamento.'}
        elif purpose == 'audio_it_crypto':
            data = {'crypto': 'Passiamo ora alle criptovalute. Nessun movimento rilevante è stato osservato su altre altcoin. Il sentiment di mercato è marcato da un valore di 13, classificato come Extreme Fear.'}
        elif purpose == 'audio_it_close':
            data = {'close': 'Grazie.'}
        else:
            source = json.loads(kwargs['messages'][1]['content'].split(':\n\n',1)[1].split('\n\nREQUISITO')[0])
            english = {'intro': 'Good morning.', 'macro': 'Data being updated.',
                       'crypto': 'Now to cryptocurrencies. No significant movement has been observed on other altcoins. Market sentiment is marked by a value of 13, classified as Extreme Fear.',
                       'close': 'Thank you.'}
            data = {'audio_chapters_en': [dict(c, text=english[c['id']]) for c in source]}
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(data)))])
    monkeypatch.setattr(summarizer, 'complete_with_morning_fallback', model)
    result = summarizer.run()
    assert result is not None and summarizer.OUTPUT_PATH.exists()
    assert [c['id'] for c in result['audio_narrative_it']] == [c['id'] for c in result['audio_narrative_en']]
    for lang in ('it', 'en'):
        assert '9%' not in result['audio_script_'+lang].replace('0,49%', '').replace('0.49%', '')
        assert not final_market_issues(result['audio_script_'+lang], feed, lang)
    assert result['audio_script_it'].count('rispetto alla chiusura precedente') == 3
    assert 'BNB' in result['audio_script_it'] and 'Nessun movimento rilevante' not in result['audio_script_it']
    assert 'in zona di paura estrema' in result['audio_script_it']
    assert result['market_data_raw']['btc_etf_status']['status'] == 'unverified'

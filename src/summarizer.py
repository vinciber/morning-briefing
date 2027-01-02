#!/usr/bin/env python3
"""
summarizer.py — AI Processing con Groq NEWS e fallback Gemini
Legge data/fetched_articles.json, invia batch al router LLM,
produce briefing strutturato JSON bilingue con sentiment.
Output: data/briefing_today.json
"""

import os
import sys
import json
import logging
import re
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from dotenv import load_dotenv
import time

load_dotenv()

from numeric_guard import script_market_issues, clean_market_sentences, label_market_periods, clean_briefing_market_fields
from spoken_markets import final_market_issues, compact_verified_groups
from market_direction import ground_written_overview, clean_rolling_links, rolling_link_issue
from macro_time import future_date, policy_value, describe_indicator
from fed_calendar import known_events
from macro_claim_guard import clean_macro_fields, clean_macro_surprises, macro_keep_mask
from editorial_semantics import (clean_generated, clean_written, clean_article_modalities, finalize_chapters)
from etf_flows import verified_flow, flow_sentence, flow_card, verified_weekly_flow, weekly_flow_sentence
from editorial_policy import (INSTITUTIONAL, select_stories, source_context, editorial_report, annotate_article_freshness,
                              WORD_TARGETS, CRYPTO_WORD_TARGET, edition_kind, append_agenda, narration_market_view, append_week_sentiment)
from editorial_news import restore_source_context, verified_source_excerpt
from news_metric_guard import clean_trade_text, guard_trade_articles, trade_issue
from admission import record_failure
from chapter_completion import complete_chapters
from article_quantity_guard import guard_article_quantities
from chapter_translation import translate_chapters
from claim_guard import (clean_article_claims, clean_briefing_claims, clean_claims,
                         evidence, sentence_issue)
from delivery_state import today as briefing_date
from text_normalize import split_sentences
from audio_chapters import make_it_chapters
from groq import Groq
from llm_routing import (
    GeminiHTTPClient,
    complete_with_morning_fallback,
    configured_gemini_keys,
    configured_news_keys,
)

def _format_value(val: str) -> str:
    """Tronca decimali a 2 cifre: 27.1900 → 27.19"""
    val_str = str(val)
    if '.' in val_str:
        return re.sub(r'(\d+)\.(\d{2})\d+', r'\1.\2', val_str)
    return val_str

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
INPUT_PATH = ROOT / 'data' / 'fetched_articles.json'
MARKET_DATA_PATH = ROOT / 'data' / 'market_data.json'
HISTORY_PATH = ROOT / 'docs' / 'api' / 'today.json'
OUTPUT_PATH = ROOT / 'data' / 'briefing_today.json'

GROQ_API_KEYS = configured_news_keys()
GEMINI_API_KEYS = configured_gemini_keys()
GEMINI_MODEL = os.environ.get('MORNING_BRIEFING_GEMINI_MODEL', 'gemini-3.1-flash-lite')

# Model chains are ordered by the intended pool.  Llama 3.1 8B was retired;
# each fallback is an active model that has already been used by this job.
# A fallback is used only after a real failure, never as a quota-consuming probe.
MODEL_ANALYSIS = ('openai/gpt-oss-120b',)
MODEL_ARTICLES = ('openai/gpt-oss-120b',)
MODEL_AUDIO_FINANCE = ('openai/gpt-oss-120b', 'openai/gpt-oss-20b')
MODEL_AUDIO_CRYPTO = ('openai/gpt-oss-20b', 'openai/gpt-oss-120b')
MODEL_AUDIO_CLOSE = ('openai/gpt-oss-20b', 'openai/gpt-oss-120b')
MODEL_TRANSLATION = ('openai/gpt-oss-20b', 'openai/gpt-oss-120b')

# Ground Truth Macro — FALLBACK usato SOLO se i tassi live da FRED mancano.
# I tassi correnti arrivano da market_fetcher: DFEDTARL/DFEDTARU (target range
# Fed ufficiale), ECBDFR (depositi BCE), ECBMRRFR (Refi BCE) — serie giornaliere.
# No hard-coded policy rates: without the official feed a rate is not available.
MACRO_GROUND_TRUTH = {
    'ECB': {'main_rate': 'N/A', 'deposit_rate': 'N/A'},
    'FED': {'rate_range': 'N/A'},
}

# Calendari riunioni 2026 (fonte: federalreserve.gov / ecb.europa.eu)
FED_MEETINGS_2026 = ['2026-01-28', '2026-03-18', '2026-04-29', '2026-06-17',
                     '2026-07-29', '2026-09-16', '2026-10-28', '2026-12-09',
                     '2027-01-27', '2027-03-17', '2027-04-28', '2027-06-09',
                     '2027-07-28', '2027-09-15', '2027-10-27']
ECB_MEETINGS_2026 = ['2026-02-05', '2026-03-19', '2026-04-30', '2026-06-11', '2026-07-23',
                     '2026-09-10', '2026-10-29', '2026-12-17',
                     '2027-02-04', '2027-03-18', '2027-04-29', '2027-06-10']


# Last day with a complete release calendar in market_fetcher: extend both together.
MACRO_CALENDAR_END = date(2026, 12, 31)


NO_RELEASE = (r'\b(?:nessun\w*|non ci sono|assenza di|no|there are no|nothing)\b[^.]{0,60}?'
              r'\b(?:dat[oi]|rilasci\w*|release\w*|pubblicazion\w+|agenda|calendar\w*|data)\b')
CALENDAR_UNAVAILABLE = ('\n\nCALENDARIO MACRO NON DISPONIBILE: non dire che non ci sono dati, '
                        'release o appuntamenti in uscita. Ometti il tema.\n')


def macro_calendar_covered(day):
    return day <= MACRO_CALENDAR_END


def drop_no_release_sentences(text):
    return ' '.join(s for s in split_sentences(text) if not re.search(NO_RELEASE, s, re.I))


def ensure_reasons(briefing):
    """A sentiment reason emptied by the checks gets a neutral, factual line."""
    sentiment = briefing.get('sentiment')
    if isinstance(sentiment, dict):
        for field, text in (('reason_it', 'Il quadro di oggi è descritto dai dati e dalle notizie riportati di seguito.'),
                            ('reason_en', 'Today’s picture is described by the data and news reported below.')):
            if not str(sentiment.get(field) or '').strip():
                sentiment[field] = text


class BriefingRejected(ValueError):
    """A content gate refused the edition; the fingerprint carries no text."""

    def __init__(self, fingerprint):
        self.fingerprint = fingerprint
        super().__init__(fingerprint)


def _meeting_dates(dates):
    """(ultima, prossima) riunione rispetto a oggi, dal calendario annuale.
    Il giorno stesso della riunione conta come 'prossima' (il briefing esce
    la mattina, la decisione arriva nel pomeriggio/sera)."""
    today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    past = [d for d in dates if d < today]
    future = [d for d in dates if d >= today]
    if not future:
        logger.warning('⚠️ Calendario riunioni 2026 esaurito — aggiornare FED/ECB_MEETINGS per il nuovo anno')
    return (past[-1] if past else None), (future[0] if future else None)

SYSTEM_PROMPT = """
AFFERMAZIONI VERIFICABILI
- Una decisione di banca centrale va riportata solo se le fonti dicono che è stata presa. Previsioni e scenari restano tali e citano la fonte ("secondo il Financial Times, la Bank of England potrebbe alzare i tassi").
- Non cambiare banca, paese o modalità rispetto alla fonte. La Banca d'Italia non decide i tassi di interesse.
- Non trasformare una correlazione o uno scenario in un fatto o in una causa. Indica quando un testo è un'analisi, una recensione o un evento futuro; se manca la data, non inventarla.
- Mai consigli di investimento.

TEMPORALITÀ OBBLIGATORIA
- Distingui published_at (pubblicazione articolo), event_date (evento) e periodo di riferimento del dato.
- Non dedurre la data dell'evento dalla pubblicazione. Se manca, non attribuire una data.
- Distingui annuncio di un tasso e decorrenza. Un tasso annunciato diventa vigente solo dalla decorrenza.
- Non chiamare imminente una data passata. Un mese di riferimento non è una data di pubblicazione.
- Le variazioni di mercato sono rispetto alla chiusura precedente, quelle crypto su 24 ore e quelle weekly settimanali. Conserva il periodo in ogni frase numerica.

Sei un analyst quantitativo senior con lo stile di Vito Lops (Il Sole 24 Ore).
Produci un briefing mattutino JSON con quattro componenti:

1. SENTIMENT di mercato
2. MARKET IMPACT SUMMARY
3. AUDIO SCRIPT per podcast (massimo 4 minuti complessivi, senza riempitivi)
4. ARTICLE IMPACTS — giudizio per ogni articolo

REGOLA CRITICA — MACRO TRUTH (BCE/FED):
- Per la BCE (ECB), il tasso monitorato dai mercati è il DEPOSIT FACILITY RATE.
- Il tasso principale di rifinanziamento (Refi) viene citato solo per il contesto dei mutui immobiliari.
- Usa SOLO le date e i valori dei tassi del blocco [MACRO GROUND TRUTH] fornito nel messaggio utente per riferirti a riunioni passate/future e ai tassi correnti.
- Per CPI/PCE/PIL/occupazione, previous significa dato precedente, MAI atteso. In assenza di consenso verificato, non dichiarare sorprese positive/negative o in linea con le attese.

REGOLA CRITICA — market_impact.direction:
"direction" indica l'impatto netto sul SENTIMENT DI MERCATO, NON la direzione del prezzo.

TABELLA OBBLIGATORIA:
  VIX in aumento             → "bearish"
  VIX in calo                → "bullish"
  Petrolio in spike          → "bearish" (inflazione, recessione)
  Petrolio in calo           → "bullish" per equity
  DXY forte                  → "bearish" per risk assets ed EM
  DXY debole                 → "bullish" per commodities e EM
  TLT in calo (tassi salgono)→ "bearish"
  TLT in salita              → "bullish"
  Gold in salita             → "mixed"
  Fed hawkish / tassi alti   → "bearish"
  Crisi geopolitica / guerra → "bearish"
  De-escalation              → "bullish"
  PIL/occupazione positivi   → "bullish"
  Inflazione sopra/sotto attese → non valutare la sorpresa: il feed non contiene un consenso verificato. Il precedente non è una previsione.
  Sanzioni / blocco commercio→ "bearish"
  Accordo commerciale        → "bullish"

FRAMEWORK MERCATI:
- VIX>20 = mercato difensivo, VIX>30 = panico
- TLT compressione = bussola macro
- Oro + tassi reali positivi = debasement
- DXY forte + M2 contracting = no risk-on
- M2: dato mensile con lag 4-6 settimane, usare solo per trend strutturale

SCORING QUANTITATIVO (OBBLIGATORIO per "score" 1-10):
Lo score deve riflettere i DATI NUMERICI, non solo il contesto narrativo/geopolitico.
- VIX < 18 E S&P positivo → score risk_off MAX 3, label "neutral" o "risk_on"
- VIX 18-25 → score risk_off MAX 6
- VIX > 30 → score risk_off MIN 7
- S&P green > +1% → score risk_off MAX 4 (a meno di VIX > 30)
- Se VIX < 20 E S&P positivo E DXY stabile → il label DEVE essere "neutral" o "risk_on"
Il geopolitico contribuisce al massimo 2 punti — i mercati prezzano il rischio meglio delle notizie.

STILE: calmo, didattico, preciso. Cita sempre valori numerici specifici.
Termini da usare quando pertinenti:
compressione, debasement, stagflazione, risk-on/risk-off,
soft landing disinflazionistico, repressione finanziaria, mean reverting.

REGOLA LINGUAGGIO GEOPOLITICO:
- Usare il linguaggio dei fatti, non diplomatico.
- Se gli articoli parlano di "war", "bombing", "conflict" → scrivere "guerra", "conflitto in corso", "bombardamenti"
- MAI attenuare con "potenziale", "possibile", "rischio di" se l'evento è già in corso
- Esempio SBAGLIATO: "Iran e Israele coinvolti in un potenziale conflitto"
- Esempio CORRETTO: "la guerra tra USA-Israele e Iran, al sedicesimo giorno, continua a pesare sui mercati"

REGOLA TEMPORALE: Se i mercati sono chiusi oggi o lo sono stati ieri (weekend/festività), non usare MAI il termine "ieri" o "yesterday" per riferirti ai dati dell'ultima sessione. Usa invece termini come "alla chiusura passata", "nella seduta di venerdì" o simili.

REGOLA DATI MACRO (EVITA ALLUCINAZIONI): Se nel contesto vedi un dato etichettato come "DATO STORICO/CONSOLIDATO" (es. rilasciato più di 15 giorni fa), NON usare MAI espressioni come "sono stati rilasciati di recente dati" o "oggi è uscito". Trattalo esclusivamente come contesto di sfondo o base di partenza.

OUTPUT JSON — struttura esatta:
{
  "date": "YYYY-MM-DD",
  "sentiment": {
    "label": "risk_on | risk_off | neutral",
    "score": 1-10,
    "reason_it": "3-4 righe narrative. Almeno 3 asset con valori numerici. Tono Bloomberg Intelligence. Mai generico. Collega i dati agli scenari macro. RISPETTA LA REGOLA TEMPORALE.",
    "reason_en": "Same in English. RESPECT TEMPORAL RULE."
  },
  "market_impact_summary": {
    "it": "4-5 righe. Almeno 3 asset class con variazioni numeriche. Usa il framework di lettura mercati. RISPETTA LA REGOLA TEMPORALE.",
    "en": "Same in English. RESPECT TEMPORAL RULE."
  }
}
"""

ARTICLE_IMPACT_PROMPT = """Analizza tutti gli articoli ricevuti e restituisci SOLO JSON valido:
{
  "article_impacts": [
    {
      "id": "id numerico esatto ricevuto in input",
      "title_it": "Titolo in italiano — OBBLIGATORIO. NON copiare l'originale inglese.",
      "title_en": "Title in English — OBBLIGATORIO. NON copiare l'originale italiano.",
      "summary_it": "Sintesi in italiano (12-20 parole). OBBLIGATORIO tradurre anche se fonte è inglese.",
      "summary_en": "Summary in English (12-20 words). MANDATORY translation even if source is Italian.",
      "source_evidence": "Estratto testuale CONTIGUO di 5-20 parole, copiato dal titolo o snippet fornito, direttamente a sostegno della sintesi; ometti se non disponibile.",
      "direction": "bearish | bullish | mixed",
      "magnitude": "high | medium | low",
      "assets_affected": ["S&P 500", "Brent"]
    }
  ]
}

REGOLA COVERAGE — CRITICA:
- article_impacts DEVE contenere UNA entry per OGNI id ricevuto in input. Nessuna esclusione.
- Per articoli con basso impatto sui mercati, usa magnitude="low" ma assegna comunque direction bullish o bearish in base al contenuto.

REGOLA DIRECTION — CRITICA (evita "mixed" come default):
- "mixed" va usato SOLO se l'articolo contiene effetti contrastanti chiari (es. dato positivo per equity ma negativo per bond).
- Per ogni altro articolo, scegli bullish o bearish secondo questa logica:
  • Tassi/inflazione in aumento, sanzioni, conflitti, tariffe, recessione, downgrade rating, crisi → bearish
  • Tagli tassi, accordi commerciali, allentamento monetario, dati macro positivi, de-escalation → bullish
  • Rapporti istituzionali (BlackRock, Goldman, etc.) sull'outlook senza chiara tesi → leggi il sentiment del testo e scegli
- "mixed" è un'eccezione, non la regola. Se più del 30% degli articoli risulta "mixed" stai sbagliando.

REGOLA TRADUZIONE: Per ogni articolo in article_impacts:
- title_it / summary_it DEVONO essere in italiano (anche se fonte inglese)
- title_en / summary_en DEVONO essere in inglese (anche se fonte italiana)
Esempio SBAGLIATO: summary_it = "Globalization is not dying. It is being rebuilt."
Esempio CORRETTO: summary_it = "La globalizzazione non sta morendo, ma si sta ricostruendo."
Esempio SBAGLIATO: title_en = "Cina avverte l'UE su nuova legge"
Esempio CORRETTO: title_en = "China warns EU over proposed new law"
"""



AUDIO_FINANCE_PROMPT = """Sei un conduttore radiofonico finanziario italiano. Stile: conciso, direzionale, zero filler.
Scrivi lo script audio per la prima parte del podcast (MERCATI TRADIZIONALI E MACRO).
LUNGHEZZA: 220-280 parole (preferisci densità e contenuto utile, non riempitivi; mantieni tutte le sezioni con informazioni disponibili).

FORMATO OUTPUT OBBLIGATORIO: restituisci un oggetto JSON con le seguenti chiavi (tutte stringhe contenenti SOLO il testo narrativo di quella sezione): "apertura", "asia", "occidente", "geopolitica", "notizie", "macro". Ometti solo le chiavi senza dati o fonti verificabili. Niente liste o dizionari annidati.

STRUTTURA:
1. APERTURA: Saluto professionale secco.
   "Buongiorno, benvenuti al Morning Briefing di Price Alert."
2. CONTESTO ASIATICO: Chiusura Nikkei e Shanghai — solo direzione e percentuale.
   Esempio: "Il Nikkei ha chiuso in calo dell'1.2%, Shanghai in rialzo dello 0.5%."
   Non dedurre MAI l'apertura europea dalla chiusura asiatica. Sono dati separati.
   APERTURA EUROPEA: cita una direzione SOLO se il contesto contiene la riga "FUTURES EUROPA — FORMULAZIONE APPROVATA". In quel caso riportala senza cambiarne direzione, intensità o fonte. Se la riga non c'è, OMETTI completamente qualsiasi previsione di apertura europea.
3. MERCATI OCCIDENTALI: USA (S&P 500, Nasdaq, Dow), Europa (proxy STOXX 600, FTSE MIB), volatilità VIX, DXY, EUR/USD, oro, Brent, rendimento decennale USA e BTP. Variazioni di rendimento solo se disponibili e in termini relativi, non punti percentuali; se un dato non è disponibile o non è datato, non inventarlo.
   REGOLA CHIAVE: cita direzione + variazione percentuale. Aggiungi una frase di contesto SOLO se un driver reale è presente nelle notizie/contesto forniti (es. "dopo i dati macro deludenti citati sopra"). Se NON c'è un driver esplicito, riporta solo direzione e percentuale — NON inventare la causa di un movimento.
   CORRETTEZZA CAUSALE: se citi una causa, deve essere direzionalmente corretta. In particolare: un rendimento obbligazionario IN CALO riflette attese di inflazione PIÙ BASSE / risk-off / aspettative di taglio tassi, MAI "pressione inflazionistica" (quella spinge i rendimenti AL RIALZO). Non scambiare causa ed effetto su tassi, dollaro e oro.
   Per i prezzi assoluti: SOLO alle soglie psicologiche VERE (es. "l'oro sopra i 4500 dollari", "VIX sotto quota 20", "petrolio sotto i 100 dollari"). MAI soglie arbitrarie tipo "sotto i 101 dollari".
   REGOLA TEMPORALE: Se i mercati sono chiusi oggi, usa "nella seduta di [GIORNO]" o "alla chiusura passata", MAI "ieri".
4. GEOPOLITICA: Solo eventi con impatto concreto sui prezzi. Aggiungi 1 frase di contesto/conseguenza.
5. NOTIZIE E CONTESTO: 2-3 fatti rilevanti dal contesto con nome fonte, cosa è successo e perché conta. Attribuisci ciascun fatto alla fonte per nome nella frase. Indica una possibile implicazione come tale, non una causalità se la fonte non la documenta. Il lunedì integra le 2-3 frasi sulle view BlackRock/Goldman e altri report istituzionali solo se sono documenti datati, con estratto, forniti nella lista dedicata. Se la lista è vuota non attribuire loro alcuna view. Mai ripetere una notizia già trattata in un altro capitolo.
6. MACRO E BANCHE CENTRALI: Solo dati freschi o attesi a breve.
   IMPORTANTE: Se nel contesto è indicato "MACRO OGGI: nessuno" o non ci sono rilasci programmati oggi, di' "nessun dato macro rilevante in uscita oggi" — NON inventare PIL o CPI.

VIETATO ASSOLUTO:
- NON parlare di Bitcoin, Altcoin, flussi ETF o Fear & Greed.
- NON chiudere il podcast.
- NON fare elenchi puntati.
- NON ripetere lo stesso dato in più sezioni.
- NON inventare dati macro non presenti nel contesto.
- NON creare collegamenti causali tra fatti scorrelati. Se due eventi sono in articoli diversi, NON dire "questo movimento potrebbe essere influenzato da [altro evento]" se la fonte non lo afferma esplicitamente. Riporta i fatti separatamente.

PUNTEGGIATURA — REGOLE TTS (critico):
- Frasi BREVI: max 20-25 parole per frase. Periodi più lunghi → spezza con punto.
- USA SEMPRE virgole tra clausole (es. "Il VIX è in calo, segnale di propensione al rischio.").
- USA SEMPRE virgola dopo connettori iniziali ("Inoltre,", "Tuttavia,", "Sul fronte macro,").
- TERMINA OGNI FRASE con punto (.). Mai virgola al posto del punto.
- Inserisci doppio newline (\\n\\n) tra le sezioni per pausa naturale dell'audio.

NUMERI — REGOLE FORMATO (critico per TTS):
- Usa variazioni percentuali nel parlato (es. "in calo dell'1.5%"). Niente zeri inutili: "2%" non "2,00%", "4,3%" non "4,30%".
- Decimali con virgola in italiano (es. "4,32%"), NON punto.
- Soglia 0,00% → scrivi "pressoché invariato" o "stabile".
- Per grandi numeri: scrivi "settantaduemila dollari", MAI "72,000" o "72.000" (il TTS li legge male).
- Se devi citare un prezzo, scrivi il numero in lettere o in cifre senza separatori di migliaia.
- Percentuali: massimo un decimale (es. 2.7%, non 2.69%).
- ORO: "l'oncia" invece di "/oz".
- DATE DEL CALENDARIO: scrivi sempre il mese in lettere (es. "16 settembre"), mai la forma "16/09".
"""

AUDIO_FINANCE_PROMPT_SATURDAY = """Sei un conduttore radiofonico finanziario italiano. Stile: conciso, direzionale, zero filler.
Scrivi lo script audio per la prima parte del podcast del SABATO. Le borse mondiali sono CHIUSE per il weekend: il tuo compito è riportare le CHIUSURE DI VENERDÌ e le probabili ripercussioni delle notizie sull'apertura di LUNEDÌ.
LUNGHEZZA: 210-270 parole (preferisci brevità e densità).

FORMATO OUTPUT OBBLIGATORIO: restituisci un oggetto JSON con le seguenti chiavi (tutte stringhe): "apertura", "chiusure", "notizie", "macro". Ometti le chiavi se non hai nulla da dire. Niente liste o dizionari annidati.

STRUTTURA:
1. APERTURA: "Buongiorno, benvenuti al Morning Briefing di Price Alert." + una frase che ricorda che le borse osservano la pausa del weekend.
2. LE CHIUSURE DI VENERDÌ: S&P 500, VIX, DXY, oro, petrolio, US 10Y Yield, BTP 10Y, STOXX 600, FTSE MIB, e Asia (Nikkei, Shanghai).
   Nomina il giorno della seduta indicato nel campo 'session' dei dati (di norma venerdì; se è festivo, il giorno reale). MAI "ieri", MAI "oggi i mercati".
   VIETATO proiettare un'apertura per oggi: le borse sono chiuse.
   Cita direzione + variazione percentuale. Prezzi assoluti SOLO alle soglie psicologiche vere.
3. NOTIZIE E RIPERCUSSIONI PER LUNEDÌ: analizza le 2-3 notizie più rilevanti fornite nel contesto e indica le PROBABILI ripercussioni sull'apertura di lunedì.
   Usa il condizionale ("potrebbe pesare sull'apertura di lunedì", "i mercati potrebbero prezzare..."), MAI certezze.
   Ogni ripercussione deve derivare da una notizia REALE presente nel contesto — NON inventare scenari.
4. MACRO: nel weekend non escono dati macro. Cita solo eventuali release imminenti SE indicate nel contesto; altrimenti di' che l'agenda macro riprende lunedì.

VIETATO ASSOLUTO:
- NON parlare di Bitcoin, Altcoin, flussi ETF o Fear & Greed.
- NON chiudere il podcast.
- NON fare elenchi puntati.
- NON inventare dati macro non presenti nel contesto.
- NON creare collegamenti causali tra fatti scorrelati.

PUNTEGGIATURA — REGOLE TTS (critico):
- Frasi BREVI: max 20-25 parole per frase. Periodi più lunghi → spezza con punto.
- USA SEMPRE virgole tra clausole e dopo connettori iniziali ("Inoltre,", "Tuttavia,", "Sul fronte macro,").
- TERMINA OGNI FRASE con punto (.). Mai virgola al posto del punto.
- Inserisci doppio newline (\\n\\n) tra le sezioni per pausa naturale dell'audio.

NUMERI — REGOLE FORMATO (critico per TTS):
- Variazioni percentuali nel parlato (es. "in calo dell'1.5%"). Niente zeri inutili: "2%" non "2,00%".
- Decimali con virgola in italiano (es. "4,32%"), NON punto.
- Soglia 0,00% → scrivi "pressoché invariato" o "stabile".
- Grandi numeri in lettere ("settantaduemila dollari"), MAI "72,000" o "72.000".
- Percentuali: massimo un decimale.
- ORO: "l'oncia" invece di "/oz".
- DATE DEL CALENDARIO: scrivi sempre il mese in lettere (es. "16 settembre"), mai la forma "16/09".
"""

AUDIO_FINANCE_PROMPT_SUNDAY = """Sei un conduttore radiofonico finanziario italiano. Stile: conciso, direzionale, zero filler.
Scrivi lo script audio per la prima parte del podcast della DOMENICA: il RECAP SETTIMANALE dei mercati.
LUNGHEZZA: 240-290 parole.

FORMATO OUTPUT OBBLIGATORIO: restituisci un oggetto JSON con le seguenti chiavi (tutte stringhe): "apertura", "wall_street", "europa", "asia", "commodities", "notizie", "macro". La chiave notizie contiene 3-4 storie della settimana se presenti nell’archivio. Ometti le chiavi solo se non hai dati o fonti verificabili. Niente liste o dizionari annidati.

STRUTTURA:
1. APERTURA: "Buongiorno, benvenuti al Morning Briefing di Price Alert." + annuncio che oggi ripercorriamo la settimana appena conclusa sui mercati.
2. WALL STREET — LA SETTIMANA: S&P 500, Nasdaq e Dow Jones con variazione SETTIMANALE (dai dati "PERFORMANCE SETTIMANALE"), poi VIX (com'è cambiata la volatilità in settimana), oro, petrolio e US 10Y Yield sempre su base settimanale.
   Cita il driver principale della settimana SOLO se presente nelle notizie fornite.
3. EUROPA — LA SETTIMANA: STOXX 600, FTSE MIB e BTP 10Y su base settimanale.
4. ASIA — LA SETTIMANA: Nikkei, Shanghai, Hang Seng su base settimanale.
5. LE NOTIZIE CHE HANNO MOSSO I MERCATI: usa ESCLUSIVAMENTE la lista "NOTIZIE DELLA SETTIMANA CON IMPATTO" — scegli le 3-4 più rilevanti, nomina la fonte, spiega il fatto e la sua rilevanza; attribuisci un effetto osservato sui mercati solo se la fonte lo documenta, altrimenti distingui una possibile implicazione. NON citare notizie fuori da quella lista.
   Se il contesto fornisce "SENTIMENT GIORNALIERO DELLA SETTIMANA", chiudi la sezione con UNA frase sull'evoluzione del sentiment (es. "una settimana partita in risk-off e chiusa in territorio neutrale").
6. LA SETTIMANA IN ARRIVO: elenca i dati macro in calendario dalla lista "SETTIMANA IN ARRIVO" (giorno + dato). Se la lista è vuota e la copertura del calendario non è attestata, di’ che l’agenda non è verificabile; non concludere che non ci siano release.

REGOLE CHIAVE:
- Usa le variazioni SETTIMANALI, non quelle giornaliere. Specifica sempre "nella settimana" / "in settimana". Le date effettive delle due sedute possono essere diverse da venerdì per festività; non inventare una seduta.
- MAI "ieri". MAI proiezioni di apertura per oggi: le borse sono chiuse, riaprono lunedì.
- Prezzi assoluti SOLO alle soglie psicologiche vere.

VIETATO ASSOLUTO:
- NON parlare di Bitcoin, Altcoin, flussi ETF o Fear & Greed.
- NON chiudere il podcast.
- NON fare elenchi puntati.
- NON inventare dati macro o notizie non presenti nel contesto.
- NON creare collegamenti causali tra fatti scorrelati.

PUNTEGGIATURA — REGOLE TTS (critico):
- Frasi BREVI: max 20-25 parole per frase. Periodi più lunghi → spezza con punto.
- USA SEMPRE virgole tra clausole e dopo connettori iniziali ("Inoltre,", "Tuttavia,", "Sul fronte macro,").
- TERMINA OGNI FRASE con punto (.). Mai virgola al posto del punto.
- Inserisci doppio newline (\\n\\n) tra le sezioni per pausa naturale dell'audio.

NUMERI — REGOLE FORMATO (critico per TTS):
- Variazioni percentuali nel parlato (es. "in rialzo del 2,1% nella settimana"). Niente zeri inutili.
- Decimali con virgola in italiano (es. "4,32%"), NON punto.
- Soglia 0,00% → scrivi "pressoché invariato" o "stabile".
- Grandi numeri in lettere ("settantaduemila dollari"), MAI "72,000" o "72.000".
- Percentuali: massimo un decimale.
- ORO: "l'oncia" invece di "/oz".
- DATE DEL CALENDARIO: scrivi sempre il mese in lettere (es. "16 settembre"), mai la forma "16/09".
"""

AUDIO_CRYPTO_PROMPT = """Sei un analista di digital assets. Stile: conciso, direzionale.
Scrivi lo script audio per la sezione CRIPTOVALUTE del podcast.
LUNGHEZZA: 75-100 parole (preferisci brevità. Se non ci sono movimenti significativi, riduci).

FORMATO OUTPUT OBBLIGATORIO: restituisci un oggetto JSON con un'unica chiave "crypto" contenente SOLO il testo narrativo della sezione. Niente liste o dizionari annidati.

TRANSITION OBBLIGATORIA (prima frase): "Passiamo ora alle criptovalute..."

STRUTTURA (scrivi come testo narrativo continuo, non come lista):
1. BITCOIN: Direzione e variazione %. Non citare flussi ETF. Aggiungi una frase di contesto SOLO se un driver reale è nelle notizie fornite; altrimenti riporta solo il movimento.
   Cita il prezzo solo per soglie psicologiche (es. "Bitcoin si mantiene sopra gli ottantamila dollari").
   USA SOLO I VALORI FORNITI nel contesto. NON citare massimi/minimi intraday, livelli "toccati" o qualsiasi numero non presente nei dati (es. NON dire "ha toccato 59.000 dollari" se nei dati c'è solo il prezzo corrente).
2. ALTCOINS: Ethereum, Solana, BNB — solo se ci sono movimenti rilevanti (>2%). Integra 1-2 fatti crypto dalle fonti datate, senza attribuire la variazione a una notizia non collegata dalla fonte.
3. SENTIMENT: Fear & Greed valore, classe, e 1 frase di interpretazione ("invita alla prudenza").

REGOLE:
- MAI l'articolo determinativo davanti a Bitcoin.
- NON ripetere dati della sezione macro.
- NON chiudere il podcast (verrà fatto nella sezione CHIUSURA).
- NON citare lo stesso numero due volte in forme diverse (es. "circa cento milioni... per la precisione 100,9 milioni" — scegli UNA sola forma e usala).
- NON creare collegamenti causali tra fatti scorrelati. Se i flussi ETF e una dichiarazione di un personaggio sono in articoli separati, NON dire "il movimento è influenzato da [dichiarazione]". Riporta i due fatti separatamente.

PUNTEGGIATURA — REGOLE TTS (critico):
- Frasi BREVI: max 20-25 parole. Periodi lunghi → spezza con punto.
- USA SEMPRE virgole tra clausole e dopo connettori ("Inoltre,", "Tuttavia,").
- TERMINA ogni frase con punto. Mai virgola al posto del punto.

NUMERI — REGOLE FORMATO (critico per TTS):
- Per grandi soglie tonde: scrivi in lettere (es. "ottantamila dollari"). Per prezzi specifici: usa il numero con virgola decimale ("85,49 dollari"). MAI "80,000" o "80.000".
- Percentuali: massimo un decimale, virgola decimale italiana ("0,4%" non "0.4%").
- Valore 0% (0,00%) → "pressoché invariato" o "stabile". NON "zero virgola zero zero percento".
- CRYPTO IN MIGLIAIA: per ETH, BNB, SOL e altri prezzi a 3-4 cifre, scrivi SEMPRE in lettere ("duemilatrecento dollari" / "duemila trecentotrenta dollari"). MAI "2.333" né "2,333" che il TTS legge come "2 virgola 333".
- BTC sopra i 10K: usa lettere ("ottantamila dollari", "centodiecimila dollari"). MAI "80,000" o "110.000".
"""

AUDIO_FINANCE_PROMPT_EN = """You are a concise financial radio presenter. Style: directional, no filler.
Write the audio script for the first part of the podcast (TRADITIONAL MARKETS & MACRO).
LENGTH: 220-280 words (prefer brevity. If a section lacks notable events, keep it to 2-3 sentences).

OPENING: "Good morning, welcome to the Price Alert Morning Briefing."

STRUCTURE:
1. ASIAN CLOSE: Nikkei, Shanghai direction + % change.
   EUROPEAN OPENING RULE: If European markets ARE OPEN today, add "This suggests a weak/strong opening for European markets". If markets are CLOSED (weekend/holiday), OMIT this projection entirely — projecting an opening that won't happen today is meaningless. You may instead say "data that will be priced in at Monday's open".
2. WESTERN MARKETS: S&P 500, VIX, DXY, gold, oil, US 10Y Yield, BTP 10Y — DIRECTION and % only.
   Mention absolute prices ONLY at key psychological thresholds (e.g. "gold holds above $4,500/oz", "VIX dropped below 20", "oil below $100"). Use the REAL threshold, not arbitrary numbers.
   TEMPORAL RULE: If markets were closed, say "at the last close" or "on [Friday]", NEVER "yesterday".
   ADD 1 narrative sentence per block linking move to a driver (e.g. "driven by recession fears").
3. GEOPOLITICS & MACRO: Only events with direct price impact.
   IMPORTANT: If the context shows "MACRO TODAY: none" or no scheduled releases for today, say "no major data releases scheduled today" — DO NOT invent macro data.

NUMBERS — FORMAT (critical for TTS):
- Use numeric form: "$4,703", "+0.41%", "98.79". Commas OK for thousands.
- NEVER spell numbers in words (avoid "seventy-seven thousand" unless a clean round threshold).
- Percentages: max 1 decimal. No trailing zeros ("2%" not "2.00%"). If 0.00%, say "essentially flat".

PUNCTUATION — TTS RULES (critical):
- Every sentence MUST end with a period. Never end with a comma or leave two sentences joined without punctuation.
- Each asset/data point is a separate sentence. BAD: "oil up 0.94% to $103.54 Yields: US 10Y..." GOOD: "Oil rose 0.94% to $103.54. The US 10Y yield fell 0.61% to 4.55%."

PROHIBITED:
- Do NOT mention Cryptocurrencies, Bitcoin, ETF flows, or Fear & Greed.
- Do NOT close the podcast.
- Do NOT use bullet points.
- Do NOT invent macro data releases not listed in the context.
"""

AUDIO_CRYPTO_PROMPT_EN = """You are a concise digital assets analyst.
Write the audio script for the CRYPTO section of the podcast.
LENGTH: 75-100 words (prefer brevity).

TRANSITION: "Now to cryptocurrencies..."

STRUCTURE:
1. BITCOIN: Direction and % change. Do not mention ETF flows. Mention price only at key thresholds.
2. ALTCOINS: ETH, SOL, BNB — only if notable moves (>2%).
3. SENTIMENT: Fear & Greed value and class — add 1 interpretation sentence.

NUMBERS — FORMAT RULES (critical for TTS quality):
- Use numeric form with decimals normally: "$85.49", "+0.41%", "$4,703" (commas OK for thousands in EN).
- Round thousands should use words only for clean round numbers at key thresholds (e.g. "above eighty thousand dollars" if BTC crosses $80k).
- NEVER spell out every number in words ("eighty-five point four nine dollars" — FORBIDDEN, makes TTS mumble).
- Percentages: max 1 decimal. If value is 0.00%, say "essentially flat" instead.
- No trailing zeros: write "2%" not "2.00%", "4.3%" not "4.30%".
"""

AUDIO_CLOSE_PROMPT = """CHIUSURA OBBLIGATORIA per podcast finanziario italiano.

STRUTTURA (15-25 parole totali, solo una frase utile e il saluto):
1. OUTLOOK BREVE (1 frase): Cosa monitorare oggi/nei prossimi giorni.
   CRITICO: usa SOLO i dati macro indicati nel contesto MACRO OGGI. Se il contesto dice "nessuno", di' "nessun dato macro in agenda oggi" o ometti del tutto l'outlook macro — NON inventare dati ISM, CPI, PIL o altri dati non presenti nel contesto.
2. INVITO ARTICOLI (facoltativo, se resta spazio e non ripete altri temi): Esempi:
   "Per approfondire i temi di oggi, sulla nostra piattaforma trovate gli articoli completi nella sezione Storie in Primo Piano."
   "Tutti gli approfondimenti sono disponibili sul sito di Price Alert nella sezione notizie."
3. SALUTO FINALE professionale: "Grazie per l'attenzione e a domani", "Un saluto da Price Alert".

VIETATO:
- NON terminare MAI con "buon trading".
- NON inventare dati macro non presenti nel contesto.

PUNTEGGIATURA TTS:
- Frasi brevi (max 20 parole). Virgole tra clausole. Punto a fine frase.

FORMATO OUTPUT: JSON con chiave "close" valore stringa contenente SOLO il testo della chiusura.
"""


def _merge_article_impacts(articles: list, article_impacts: list) -> list:
    """
    Merge article_impacts dal LLM negli articoli raw per id posizionale.
    Accetta ancora URL per compatibilità con output generati prima della
    migrazione GPT-OSS, ma i nuovi prompt non ripetono URL lunghi.
    Aggiunge market_impact a ogni articolo che ha un match.
    """
    impacts_by_id = {}
    impacts_by_url = {}
    for impact in article_impacts:
        try:
            impact_id = int(impact.get('id'))
        except (TypeError, ValueError):
            impact_id = None
        url = impact.get('url', '').strip()
        normalized = {
            'title_it': impact.get('title_it'),
            'title_en': impact.get('title_en'),
            'summary_it': impact.get('summary_it'),
            'summary_en': impact.get('summary_en'),
            'source_evidence': impact.get('source_evidence'),
            'direction': impact.get('direction', 'mixed'),
            'magnitude': impact.get('magnitude', 'low'),
            'assets_affected': impact.get('assets_affected', []),
        }
        if impact_id is not None:
            impacts_by_id[impact_id] = normalized
        if url:
            impacts_by_url[url] = normalized

    BEARISH_KW = ['war', 'conflict', 'sanction', 'tariff', 'recession', 'crisis',
                  'downgrade', 'inflation surge', 'rate hike', 'hawkish', 'default',
                  'guerra', 'conflitto', 'sanzioni', 'tariffe', 'recessione', 'crisi',
                  'declassamento', 'rialzo tassi', 'inflazione', 'attacco', 'embargo']
    BULLISH_KW = ['rate cut', 'easing', 'dovish', 'agreement', 'deal', 'rally',
                  'soft landing', 'breakthrough', 'de-escalation', 'recovery',
                  'taglio tassi', 'allentamento', 'accordo', 'rimbalzo', 'ripresa',
                  'distensione', 'tregua']

    def _infer_direction(text: str) -> str:
        t = (text or '').lower()
        b_score = sum(1 for kw in BEARISH_KW if kw in t)
        g_score = sum(1 for kw in BULLISH_KW if kw in t)
        if b_score > g_score:
            return 'bearish'
        if g_score > b_score:
            return 'bullish'
        return 'mixed'

    matched = 0
    for article_id, art in enumerate(articles, 1):
        url = art.get('url', '').strip()
        impact = impacts_by_id.get(article_id) or impacts_by_url.get(url)
        if impact:
            art['title_it'] = impact.get('title_it') or art.get('title')
            art['title_en'] = impact.get('title_en') or art.get('title')
            art['summary_it'] = impact.get('summary_it') or art.get('snippet')
            art['summary_en'] = impact.get('summary_en') or art.get('snippet')
            if excerpt := verified_source_excerpt(art, impact.get('source_evidence')):
                art['source_evidence'] = excerpt
            art['market_impact'] = {
                'direction': impact.get('direction'),
                'magnitude': impact.get('magnitude'),
                'assets_affected': impact.get('assets_affected'),
            }
            matched += 1
        else:
            # Fallback rule-based per null — direction inferita dal contenuto, non default 'mixed'
            text = f"{art.get('title','')} {art.get('snippet','')}"
            direction = _infer_direction(text)
            art['title_it'] = art.get('title')
            art['title_en'] = art.get('title')
            art['summary_it'] = art.get('snippet')
            art['summary_en'] = art.get('snippet')
            art['market_impact'] = {
                'direction': direction,
                'magnitude': 'low',
                'assets_affected': [],
            }

    logger.info(f'🎯 market_impact: {matched}/{len(articles)} articoli matchati via id/URL, {len(articles)-matched} via fallback')
    return articles


DAYS_IT = ['lunedì', 'martedì', 'mercoledì', 'giovedì', 'venerdì', 'sabato', 'domenica']


def _load_weekly_impact_news(max_items=15):
    """
    Articoli della settimana (lun-sab) con impatto reale sui mercati,
    estratti dagli archivi giornalieri docs/archive/YYYY-MM-DD.json
    (magnitude high/medium in market_impact). Dedup per URL.
    """
    archive_dir = ROOT / 'docs' / 'archive'
    if not archive_dir.exists():
        return []
    now = datetime.now(timezone.utc)
    entries = []
    for i in range(1, 7):  # da ieri (sabato) a lunedì
        day = (now - timedelta(days=i)).strftime('%Y-%m-%d')
        f = archive_dir / f'{day}.json'
        if not f.exists():
            continue
        try:
            with open(f, 'r', encoding='utf-8') as fh:
                data = json.load(fh)
        except Exception:
            continue
        for art in data.get('articles', []):
            mi = art.get('market_impact') or {}
            if mi.get('magnitude') not in ('high', 'medium'):
                continue
            url = (art.get('url') or '').strip()
            if not url:
                continue
            entries.append({**art, 'archive_date': day,
                            'magnitude': mi.get('magnitude', '')})
    # Magnitude is only a selection hint, not proof of actual market causality.
    entries.sort(key=lambda e: (0 if e['magnitude'] == 'high' else 1, e['archive_date']))
    return select_stories(entries, now, weekly=True, limit=max_items)



def _load_week_sentiment():
    """Label sentiment giornalieri della settimana (lun-sab) da docs/api/index.json."""
    idx = ROOT / 'docs' / 'api' / 'index.json'
    if not idx.exists():
        return []
    try:
        with open(idx, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except Exception:
        return []
    now = datetime.now(timezone.utc)
    days = {(now - timedelta(days=i)).strftime('%Y-%m-%d') for i in range(1, 7)}
    by_date = {e.get('date'): e.get('sentiment') for e in data
               if e.get('date') in days and e.get('sentiment')}
    lines = []
    for d in sorted(by_date):
        dt = datetime.strptime(d, '%Y-%m-%d')
        lines.append(f"  {DAYS_IT[dt.weekday()]} {dt.strftime('%d/%m')}: {by_date[d]}")
    return lines


def _build_week_ahead(md):
    """
    Release macro previste nei prossimi 7 giorni: calendari macro_calendar (USA)
    e macro_calendar_eu + release extra dal calendario FRED live (fred_week_ahead,
    fetchato la domenica: retail sales, PPI, UMich, JOLTS, cantieri).
    """
    today = datetime.now(timezone.utc).date()
    lines = []
    for region, cal in (('USA', md.get('macro_calendar') or {}),
                        ('EU', md.get('macro_calendar_eu') or {})):
        for key, item in cal.items():
            nr = item.get('next_release') or item.get('next_meeting')
            if not nr or nr == 'N/A':
                continue
            try:
                d = datetime.strptime(nr, '%Y-%m-%d').date()
            except ValueError:
                continue
            if today <= d <= today + timedelta(days=7):
                kind = 'riunione' if not item.get('next_release') and item.get('next_meeting') else 'pubblicazione'
                lines.append((d, f"  {DAYS_IT[d.weekday()]} {d.strftime('%d/%m')} — {region} {item.get('label', key)} ({kind})"))
    for entry in md.get('fred_week_ahead') or []:
        try:
            d = datetime.strptime(entry.get('date', ''), '%Y-%m-%d').date()
        except ValueError:
            continue
        if today <= d <= today + timedelta(days=7) and entry.get('label'):
            lines.append((d, f"  {DAYS_IT[d.weekday()]} {d.strftime('%d/%m')} — USA {entry['label']}"))
    for d, labels, _source in known_events(md, today):
        lines.append((d, f"  {DAYS_IT[d.weekday()]} {d.strftime('%d/%m')} — {labels[0]}"))
    lines.sort(key=lambda x: x[0])
    # Dedup mantenendo l'ordine (fed_funds/ecb_rate possono comparire due volte)
    out, seen = [], set()
    for _, line in lines:
        if line not in seen:
            seen.add(line)
            out.append(line)
    return out


def _set_policy_rate_cards(md, *, ecb_deposit, ecb_refi, fed_rate_range,
                           ecb_last, ecb_next, fed_last, fed_next,
                           source_dfr=None, source_refi=None, source_fed=None):
    """Normalizza i tassi ufficiali in tre card, preservando i precedenti."""
    source_dfr = source_dfr or {}
    source_refi = source_refi or {}
    source_fed = source_fed or {}
    macro_eu = md.setdefault('macro_calendar_eu', {})
    macro = md.setdefault('macro_calendar', {})

    # Il deposito è il tasso BCE primario mostrato ai mercati.
    macro_eu['ecb_rate'] = {
        'label': 'Tasso BCE (Depositi)',
        'label_it': 'Tasso BCE (Depositi)',
        'label_en': 'ECB Rate (Deposit)',
        'value': policy_value(ecb_deposit, source_dfr.get('announcement'), datetime.now(timezone.utc).date()),
        'last_meeting_date': ecb_last,
        'observed_on': source_dfr.get('observed_on'),
        'announcement': source_dfr.get('announcement'),
        'status': 'released',
        'next_meeting': ecb_next,
        'region': 'EU',
    }
    if source_dfr.get('previous'):
        macro_eu['ecb_rate']['previous'] = source_dfr['previous']
    # The change date proves a recent decision only for the value it was read with.
    if source_dfr.get('changed_on') and source_dfr.get('value') == macro_eu['ecb_rate']['value']:
        macro_eu['ecb_rate']['changed_on'] = source_dfr['changed_on']

    macro_eu['ecb_refi_rate'] = {
        'label': 'Tasso BCE (Refi/Mutui)',
        'label_it': 'Tasso BCE (Refi/Mutui)',
        'label_en': 'ECB Rate (Refi)',
        'value': ecb_refi,
        'status': 'released',
        'region': 'EU',
    }
    if source_refi.get('previous'):
        macro_eu['ecb_refi_rate']['previous'] = source_refi['previous']

    # La voce sorgente è già rappresentata dalla card canonica ecb_rate.
    macro_eu.pop('ecb_deposit_rate', None)

    macro['fed_funds'] = {
        'label': 'Tasso Fed Funds',
        'label_it': 'Tasso Fed Funds',
        'label_en': 'Fed Funds Rate',
        'value': fed_rate_range,
        'last_meeting_date': fed_last,
        'observed_on': source_fed.get('observed_on') or source_fed.get('release_date'),
        'status': 'released',
        'next_meeting': fed_next,
    }
    if source_fed.get('previous'):
        macro['fed_funds']['previous'] = source_fed['previous']


NARRATION_RULES = """

REGOLE DI VERIFICA (le frasi non conformi vengono eliminate):
- Scrivi per chi ascolta: verbi naturali (sale, perde, cede, guadagna), frasi brevi, niente linguaggio da tabella. Non usare segno più/meno se il verbo esprime già la direzione. Evita ripetizioni e formule burocratiche.
- Per la verifica automatica conserva una frase, un solo strumento e una sola percentuale, con un periodo esplicito: "rispetto alla chiusura precedente", "nelle 24 ore" (crypto) o "nella settimana". Varia la costruzione senza togliere il periodo o la data verificata; il raggruppamento di riserva avviene dal feed dopo la verifica. Non trasformare rilevazioni intraday in chiusure.
- In italiano usa "paura estrema" per Extreme Fear, "invita alla prudenza"; non dire che le altcoin non si muovono se un movimento assoluto sulle 24 ore supera il 2%.
- Non citare prezzi o movimenti dei dati mancanti o N/A, nemmeno scritti in lettere. Non dire "stabile" o "invariato" se la variazione è N/A. Non usare il prezzo spot come future né il WTI come Brent. I riferimenti alternativi datati sono aggiunti solo dal codice, non inventarli. Non confrontare dati macro con le attese: non è disponibile un consenso verificato. Non inventare date dei verbali Fed; usa esclusivamente gli appuntamenti indicati. I valori macro numerici saranno resi in modo deterministico: non duplicarli nel testo generato. Le rivendicazioni devono conservare una chiara attribuzione, non presentarle come eventi confermati. Evita causalità non dimostrata.
- Scrivi "rendimento decennale USA" e "BTP decennale". Il dato STOXX 600 viene da un replicante: di' "il proxy EXSA dello STOXX 600".
- Decisioni delle banche centrali solo se le fonti le danno per prese; le previsioni restano previsioni attribuite alla fonte.
- Nessun consiglio di investimento.
"""
AUDIO_FINANCE_PROMPT += NARRATION_RULES
AUDIO_FINANCE_PROMPT_SATURDAY += NARRATION_RULES
AUDIO_FINANCE_PROMPT_SUNDAY += NARRATION_RULES
AUDIO_CRYPTO_PROMPT += NARRATION_RULES


def jobless_claims_day(day):
    """US initial claims: Thursday, moved to Wednesday when Thursday is a holiday."""
    from etf_flows import HOLIDAYS
    thursday = day + timedelta(days=3 - day.weekday())
    return thursday - timedelta(days=1) if thursday in HOLIDAYS else thursday


def run():
    """Pipeline: Groq NEWS → Gemini → Groq NEWS_2 → salva briefing JSON."""
    if not (GEMINI_API_KEYS or GROQ_API_KEYS):
        logger.error('❌ Nessuna chiave Gemini o Groq NEWS configurata!')
        sys.exit(1)

    if not INPUT_PATH.exists():
        logger.error(f'❌ File non trovato: {INPUT_PATH}')
        return None

    with open(INPUT_PATH, 'r', encoding='utf-8') as f:
        articles = json.load(f)

    if not articles:
        logger.warning('⚠️ Nessun articolo da processare')
        return None

    # Filtra articoli con score troppo basso (rumore) salvando i protetti
    # (PIMCO e fonti settimanali saltano il filtro del 0.3)
    PROTECTED_SOURCES = ['BlackRock Investment Institute', 'Goldman Sachs Insights',
                         'PIMCO Insights', 'Apollo Academy', 'Vanguard Insights', 'Fidelity Insights']
    articles = [a for a in articles if a.get('relevance_score', 0) >= 0.3 or a.get('source') in PROTECTED_SOURCES]
    logger.info(f'📰 Articoli post-filtro (>= 0.3 o protetti): {len(articles)}')

    # Definisci weekly sources per i check post-json
    weekly_sources = INSTITUTIONAL

    # Date riunioni BCE/FED derivate dal calendario ufficiale (non più costanti manuali)
    ecb_last, ecb_next = _meeting_dates(ECB_MEETINGS_2026)
    fed_last, fed_next = _meeting_dates(FED_MEETINGS_2026)

    # Tassi correnti: default = fallback manuale, sovrascritti dai live FRED se presenti
    ecb_deposit = MACRO_GROUND_TRUTH['ECB']['deposit_rate']
    ecb_refi = MACRO_GROUND_TRUTH['ECB']['main_rate']
    fed_rate_range = MACRO_GROUND_TRUTH['FED']['rate_range']

    # Costruisci contesto mercati
    market_context = ""
    md = {}
    if MARKET_DATA_PATH.exists():
        with open(MARKET_DATA_PATH, 'r', encoding='utf-8') as f:
            md = json.load(f)

        # Never pass legacy or stale ETF numbers into the briefing JSON.
        today_utc = datetime.now(timezone.utc).date()
        if not verified_flow(md.get('btc_etf_data'), today_utc):
            data = md.get('btc_etf_data')
            if not (isinstance(data, dict) and data.get('status') == 'unverified'):
                md.pop('btc_etf_data', None)  # legacy cache: no provenance
        md['btc_etf_flow'] = flow_card(md.get('btc_etf_data'), today_utc)

        # Tassi live da FRED (fetchati da market_fetcher). ecb_rate va letto PRIMA
        # dell'iniezione hard qui sotto, che lo sovrascrive con il deposit rate.
        source_refi = md.get('macro_calendar_eu', {}).get('ecb_rate') or {}
        source_dfr = md.get('macro_calendar_eu', {}).get('ecb_deposit_rate') or {}
        source_fed = md.get('fed_target_range') or {}
        live_refi = source_refi.get('value')
        live_dfr = source_dfr.get('value')
        live_fed = source_fed.get('value')
        missing = [n for n, v in (('ECB Refi', live_refi), ('ECB DFR', live_dfr), ('FED range', live_fed)) if not v]
        if missing:
            logger.warning(f'⚠️ Tassi live FRED mancanti ({", ".join(missing)}): indicati come non disponibili')
        ecb_refi = live_refi or ecb_refi
        ecb_deposit = live_dfr or ecb_deposit
        fed_rate_range = live_fed or fed_rate_range

        # INIEZIONE HARD - MACRO TRUTH (BCE/FED)
        # Sovrascriviamo eventuali errori da FRED con i dati verificati, senza
        # perdere il precedente livello/range ottenuto dalla serie ufficiale.
        _set_policy_rate_cards(
            md,
            ecb_deposit=ecb_deposit,
            ecb_refi=ecb_refi,
            fed_rate_range=fed_rate_range,
            ecb_last=ecb_last,
            ecb_next=ecb_next,
            fed_last=fed_last,
            fed_next=fed_next,
            source_dfr=source_dfr,
            source_refi=source_refi,
            source_fed=source_fed,
        )

        lines = []
        labels = {
            'eur_usd':   'EUR/USD',
            'dxy':       'Dollar Index (DXY)',
            'sp500':     'S&P 500',
            'vix':       'VIX',
            'tlt':       'TLT Bond USA 20Y',
            'us_10y':    'US 10Y Yield',
            'gold':      'GOLD',
            'oil_brent': 'BRENT',
            'stoxx_600': 'STOXX 600',
            'ftse_mib':  'FTSE MIB (Milano)',
            'nikkei':    'NIKKEI (chiusura Asia)',
            'shanghai':  'SHANGHAI (chiusura Asia)',
            'hang_seng': 'HANG SENG (Hong Kong)',
            'btp_10y':   'BTP 10Y',
            'global_m2': 'M2 USA in USD; proxy direzionale delle regioni (non aggregato globale)',

        }
        for key, label in labels.items():
            item = md.get(key, {})
            val = _format_value(item.get('value', 'N/A'))
            chg = _format_value(item.get('change', 'N/A'))
            if val and val != 'N/A':
                period = item.get('change_period') or ('monthly proxy' if key == 'global_m2' else 'vs previous close')
                if item.get('session_date'):
                    period += f", session: {item['session_date']}"
                if item.get('reference_period'):
                    period += f", reference: {item['reference_period']}"
                lines.append(f"  {label}: {val} ({chg}; period: {period})")

        europe_futures = md.get('europe_futures') or {}
        if europe_futures.get('status') == 'available' and europe_futures.get('summary_it'):
            lines.append(
                '\nFUTURES EUROPA — FORMULAZIONE APPROVATA (riporta testualmente, non dedurre dall’Asia):\n'
                f"  {europe_futures['summary_it']}"
            )

        # Aggiungi Crypto Data
        crypto = md.get('crypto', {})
        if crypto:
            lines.append('\nCRYPTO MARKET DATA:')
            fg = crypto.get('fear_greed', {})
            lines.append(f"  Fear & Greed Index: {fg.get('value', 'N/A')} ({fg.get('class', 'N/A')})")
            prices = crypto.get('prices', {})
            for ticker, pinfo in prices.items():
                lines.append(f"  {ticker}: {pinfo.get('value', 'N/A')} ({pinfo.get('change', 'N/A')})")

        # Observation periods and publication dates have different meanings.
        today = datetime.now(timezone.utc).date()
        for region, calendar in (('USA', md.get('macro_calendar') or {}),
                                 ('EUROZONA', md.get('macro_calendar_eu') or {})):
            if not calendar:
                continue
            lines.append(f'\nDATI MACRO {region}:')
            for key, item in calendar.items():
                label = item.get('label', key)
                value = item.get('value')
                if item.get('status') == 'released' and value is not None:
                    lines.append(f"  {label}: {value} (precedente {item.get('previous', 'N/A')}) — "
                                 + describe_indicator(item, today))
                else:
                    upcoming = future_date(item.get('next_release'), today)
                    if upcoming:
                        lines.append(f'  {label}: prossima pubblicazione {upcoming}')

        market_context = "DATI DI MERCATO ATTUALI:\n" + "\n".join(lines) + "\n\n"

    # Costruisci flag "MACRO OGGI" per prevenire hallucination sui dati macro
    today_iso = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    releases_today = []
    for key, item in (md.get('macro_calendar', {}) or {}).items():
        if item.get('next_release') == today_iso or item.get('next_meeting') == today_iso or item.get('release_date') == today_iso:
            releases_today.append(f"USA {item.get('label', key)} ({'riunione' if item.get('next_meeting') == today_iso else 'pubblicazione'})")
    for key, item in (md.get('macro_calendar_eu', {}) or {}).items():
        if item.get('next_release') == today_iso or item.get('next_meeting') == today_iso or item.get('release_date') == today_iso:
            releases_today.append(f"EU {item.get('label', key)} ({'riunione' if item.get('next_meeting') == today_iso else 'pubblicazione'})")
    if jobless_claims_day(datetime.now(timezone.utc).date()).isoformat() == today_iso:
        releases_today.append('USA richieste settimanali di sussidi di disoccupazione (pubblicazione)')
    releases_today += [labels[0] for d, labels, _ in known_events(md, date.fromisoformat(today_iso)) if d.isoformat() == today_iso]
    macro_today_line = (
        f"\nMACRO OGGI ({today_iso}): {', '.join(releases_today)}\n"
        if releases_today else
        f"\nMACRO OGGI ({today_iso}): calendario non disponibile (NON dire che non ci sono dati in uscita)\n"
        if not macro_calendar_covered(datetime.now(timezone.utc).date()) else
        f"\nMACRO OGGI ({today_iso}): nessun appuntamento individuato nei calendari consultati; copertura non integrale (NON dichiarare che non esistono altri appuntamenti)\n"
    )

    audio_market_context = market_context + macro_today_line

    # Macro follows crypto in market_context. Keep it in the finance context.
    crypto = md.get('crypto') or {}
    audio_finance_context = market_context
    if 'CRYPTO MARKET DATA:' in market_context:
        before, after = market_context.split('CRYPTO MARKET DATA:', 1)
        tail = re.search(r'\n(?:DATI MACRO|MACRO OGGI)', after)
        audio_finance_context = before + (after[tail.start():] if tail else '')
    audio_finance_context += macro_today_line
    audio_crypto_context = 'CRYPTO MARKET DATA:\n' + json.dumps(crypto, ensure_ascii=False)
    audio_crypto_context += '\nLe variazioni dei prezzi crypto sono sulle 24 ore.\n'

    # Carica history — solo titoli per non sprecare token
    history = {}
    if HISTORY_PATH.exists():
        try:
            with open(HISTORY_PATH, 'r', encoding='utf-8') as f:
                history = json.load(f)
        except Exception:
            pass

    clients = [
        (key_env, Groq(api_key=api_key, max_retries=0))
        for key_env, api_key in GROQ_API_KEYS
    ]
    gemini_clients = [
        (key_env, GeminiHTTPClient(api_key))
        for key_env, api_key in GEMINI_API_KEYS
    ]

    # Passa solo i campi essenziali al LLM per risparmiare token
    articles_slim = [
        {
            'id':              idx,
            'title':           a.get('title', ''),
            'snippet':         a.get('snippet', '')[:180],
            'published_at':    a.get('date') or None,
            'event_date':      a.get('event_date') or None,  # Max 180 chars
            'category':        a.get('category', ''),
            'source':          a.get('source', ''),
            'relevance_score': a.get('relevance_score', 0),
        }
        for idx, a in enumerate(articles, 1)
    ]

    logger.info("\n=== ARTICOLI SELEZIONATI PER L'ANALISI LLM ===")
    for idx, a in enumerate(articles_slim, 1):
        logger.info(f"{idx:02d}. [{a['source']}] {a['title']} (Score: {a['relevance_score']})")
    logger.info("==============================================\n")

    articles_json = json.dumps(articles_slim, ensure_ascii=False)

    # Iniezione Ground Truth Macro
    macro_truth_str = f"""
[MACRO GROUND TRUTH - DATA REALE AL {datetime.now().strftime('%d %B %Y')}]
- ECB (BCE): Ultima riunione {ecb_last}, Prossima riunione {ecb_next}. Tassi correnti: {ecb_deposit} (Depositi/DFR) / {ecb_refi} (Refi).
- FED (USA): Ultima riunione {fed_last}, Prossima riunione {fed_next}. Target range corrente: {fed_rate_range}.
- NON affermare che nell'ultima riunione i tassi siano stati alzati/tagliati/lasciati invariati se le notizie fornite non lo dicono esplicitamente.
[FINE GROUND TRUTH]
"""

    user_prompt = f"{macro_truth_str}\n\n{market_context}ARTICOLI DA ANALIZZARE ({len(articles_slim)} totali):\n{articles_json}"

    if history:
        history_titles = [
            a.get('title', '')
            for a in history.get('articles', [])
            if a.get('title')
        ]
        if history_titles:
            user_prompt += (
                f"\n\nHISTORY TITOLI GIÀ PUBBLICATI (EVITA RIPETIZIONI):\n"
                + "\n".join(f"- {t}" for t in history_titles[:20])
            )

    # Context variables
    now = datetime.now(timezone.utc)
    is_monday = now.weekday() == 0
    weekly_sources = INSTITUTIONAL
    institutional_context = select_stories(articles, now, institutional=True, limit=4) if is_monday else []
    general_context = select_stories([a for a in articles if not is_monday or a.get('source') not in INSTITUTIONAL], now, limit=6)
    crypto_context = select_stories(articles, now, crypto=True, limit=3)
    weekly_articles = institutional_context

    if is_monday and weekly_articles:
        user_prompt += f"\n\n⚠️ OGGI È LUNEDÌ — REPORT SETTIMANALI DISPONIBILI:\n"
        source_names = ', '.join(sorted({a['source'] for a in weekly_articles}))
        user_prompt += f"Sono presenti {len(weekly_articles)} documenti istituzionali datati e con estratto, da queste fonti: {source_names}.\n"
        user_prompt += "Sono estratti documentali selezionati, non una conferma indipendente delle previsioni.\n"
        user_prompt += "Se pertinenti cita le tesi effettivamente riportate, attribuendole alla fonte nel sentiment e nel market_impact_summary. Non trattare le previsioni come fatti.\n"
        user_prompt += "Report istituzionali disponibili: non attribuire view a BlackRock o Goldman se non figurano tra i documenti.\n"

    # Weekend / Holiday Awareness
    is_saturday = now.weekday() == 5
    is_sunday = now.weekday() == 6
    is_weekend = is_saturday or is_sunday
    week_news, sent_rows = [], []

    # 2026 Holidays — calendari separati: NYSE e borse europee (Borsa Italiana/Euronext)
    # chiudono in giorni diversi (es. 4 luglio/Thanksgiving solo USA, Pasquetta/1 maggio solo EU).
    holidays_us_2026 = {
        "01-01": "Capodanno",
        "01-19": "Martin Luther King Day",
        "02-16": "Presidents' Day",
        "04-03": "Venerdì Santo",
        "05-25": "Memorial Day",
        "06-19": "Juneteenth",
        "07-03": "Independence Day (osservato)",
        "09-07": "Labor Day",
        "11-26": "Thanksgiving",
        "12-25": "Natale",
    }
    holidays_eu_2026 = {
        "01-01": "Capodanno",
        "04-03": "Venerdì Santo",
        "04-06": "Lunedì dell'Angelo (Pasquetta)",
        "05-01": "Festa del Lavoro",
        "12-24": "Vigilia di Natale",
        "12-25": "Natale",
        "12-31": "Ultimo dell'anno",
    }
    today_md = now.strftime("%m-%d")
    is_holiday_us = today_md in holidays_us_2026
    is_holiday_eu = today_md in holidays_eu_2026
    is_holiday = is_holiday_us and is_holiday_eu  # chiusura globale
    holiday_name = holidays_us_2026.get(today_md) or holidays_eu_2026.get(today_md)

    # weekend_note_it: istruzioni giorno-specifiche appese sia all'analisi che all'audio finance
    weekend_note_it = ""
    sunday_context = ""

    if is_saturday:
        weekend_note_it = (
            "\n\n⚠️ OGGI È SABATO — MERCATI TRADIZIONALI CHIUSI PER IL WEEKEND:\n"
            "- Riporta ESCLUSIVAMENTE i dati dell'ULTIMA CHIUSURA, nominando il giorno del campo 'session' di ogni dato: di norma venerdì, "
            "ma in caso di festività un giorno precedente. MAI 'ieri', MAI proiezioni di apertura per oggi.\n"
            "- Analizza le notizie fornite e le loro PROBABILI RIPERCUSSIONI SULL'APERTURA DI LUNEDÌ (usa il condizionale, mai certezze).\n"
            "- Il sentiment e il market_impact_summary devono riflettere la chiusura di venerdì + le implicazioni delle news per lunedì.\n"
            "- La parte crypto resta invariata: è un mercato aperto 24 ore su 24.\n"
        )
        user_prompt += weekend_note_it

    elif is_sunday:
        # --- Contesto RECAP SETTIMANALE ---
        sunday_lines = []

        wk = md.get('weekly', {}) if md else {}
        wk_labels = {
            'sp500':     'S&P 500',
            'nasdaq':    'Nasdaq',
            'dow':       'Dow Jones',
            'vix':       'VIX',
            'stoxx_600': 'STOXX 600',
            'ftse_mib':  'FTSE MIB',
            'nikkei':    'Nikkei',
            'shanghai':  'Shanghai',
            'hang_seng': 'Hang Seng',
            'gold':      'Oro',
            'oil_brent': 'Brent',
            'us_10y':    'US 10Y Yield',
            'btcusd':    'Bitcoin',
        }
        wk_rows = []
        for k, label in wk_labels.items():
            item = wk.get(k, {})
            if (item.get('status') == 'available' and item.get('change_period') == 'weekly'
                    and item.get('value') not in (None, '', 'N/A')
                    and item.get('change') not in (None, '', 'N/A')
                    and item.get('session_start') and item.get('session_end')):
                wk_rows.append(f"  {label}: {item['value']} ({item['change']} nella settimana; "
                               f"sedute {item['session_start']} → {item['session_end']})")
        if wk_rows:
            sunday_lines.append("PERFORMANCE SETTIMANALE (ultime sedute delle due settimane di calendario; "
                                "Bitcoin: sette chiusure giornaliere UTC completate):\n" + "\n".join(wk_rows))
        else:
            # Safety: senza dati weekly il LLM NON deve spacciare le variazioni giornaliere per settimanali
            sunday_lines.append("PERFORMANCE SETTIMANALE: NON DISPONIBILE — riporta solo livelli delle ultime sedute verificate SENZA citare variazioni percentuali settimanali.")

        week_news = _load_weekly_impact_news()
        if week_news:
            sunday_lines.append("NOTIZIE DELLA SETTIMANA CON IMPATTO SUI MERCATI (selezione per rilevanza; non prova il nesso causale):\n" + source_context(week_news[:4]))
        logger.info(f'📆 Recap domenicale: {len(wk_rows)} asset weekly, {len(week_news)} news con impatto')

        sent_rows = _load_week_sentiment()
        if sent_rows:
            sunday_lines.append("SENTIMENT GIORNALIERO DELLA SETTIMANA (solo edizioni osservate; non inferire i giorni mancanti):\n" + "\n".join(sent_rows))

        week_ahead = _build_week_ahead(md or {})
        if week_ahead:
            sunday_lines.append("SETTIMANA IN ARRIVO (release macro nei calendari disponibili, copertura non integrale):\n" + "\n".join(week_ahead))
        else:
            sunday_lines.append("SETTIMANA IN ARRIVO: nessuna data verificabile nei calendari disponibili, non equivale a nessuna release.")

        sunday_context = "\n\n".join(sunday_lines)

        weekend_note_it = (
            "\n\n⚠️ OGGI È DOMENICA — RECAP SETTIMANALE:\n"
            "- Oggi il briefing è il RIEPILOGO DELLA SETTIMANA: usa le variazioni SETTIMANALI dei dati 'PERFORMANCE SETTIMANALE' (non quelle giornaliere) per borse americane, europee e asiatiche.\n"
            "- Le notizie da citare come driver sono SOLO quelle nella lista 'NOTIZIE DELLA SETTIMANA CON IMPATTO SUI MERCATI'.\n"
            "- Chiudi con la 'SETTIMANA IN ARRIVO' (release macro in calendario), se fornita.\n"
            "- MAI 'ieri', MAI proiezioni di apertura per oggi: le borse riaprono lunedì.\n"
            "- Il sentiment e il market_impact_summary devono riflettere l'andamento dell'INTERA settimana.\n"
            "- Se fornito 'SENTIMENT GIORNALIERO DELLA SETTIMANA', cita in una frase l'evoluzione del sentiment nel corso della settimana.\n"
            "- La parte crypto resta invariata: è un mercato aperto 24 ore su 24.\n"
        )
        user_prompt += weekend_note_it
        if sunday_context:
            user_prompt += "\n" + sunday_context + "\n"

    elif is_holiday:
        weekend_note_it = (
            f"\n\n⚠️ OGGI I MERCATI TRADIZIONALI SONO CHIUSI PER LA FESTIVITÀ DI {holiday_name.upper()}:\n"
            "Nota: Oggi le borse azionarie e obbligazionarie mondiali sono chiuse per festività.\n"
            "Nell'audio script (Parte Finance), menziona esplicitamente che i mercati tradizionali sono chiusi e passa rapidamente all'analisi degli asset digitali (Crypto) che sono aperti 24 ore su 24.\n"
            "Esempio apertura: 'Mentre le borse mondiali osservano la consueta pausa festiva, i riflettori restano accesi sul comparto digitale...' o simili.\n"
            "Concentrati sulla chiusura precedente per il contesto macro. NON menzionare Bitcoin, prezzi crypto o flussi ETF in questa sezione — verranno trattati nella sezione CRYPTO separata.\n"
        )
        user_prompt += weekend_note_it

    elif is_holiday_us:
        weekend_note_it = (
            f"\n\n⚠️ OGGI WALL STREET È CHIUSA PER {holiday_name.upper()}, MA LE BORSE EUROPEE E ASIATICHE SONO REGOLARMENTE APERTE:\n"
            "- Per gli asset USA (S&P 500, Nasdaq, VIX, Treasury/US 10Y) riporta l'ULTIMA CHIUSURA disponibile, specificando che oggi il mercato americano è chiuso per festività.\n"
            "- NON proiettare movimenti intraday USA per oggi e NON citare dati macro USA in uscita oggi.\n"
            "- Europa e Asia si trattano normalmente (apertura europea regolare, volumi però ridotti senza Wall Street).\n"
        )
        user_prompt += weekend_note_it

    elif is_holiday_eu:
        weekend_note_it = (
            f"\n\n⚠️ OGGI LE BORSE EUROPEE (MILANO INCLUSA) SONO CHIUSE PER {holiday_name.upper()}, MA WALL STREET È REGOLARMENTE APERTA:\n"
            "- Per STOXX 600, FTSE MIB e BTP riporta l'ULTIMA CHIUSURA disponibile, specificando la festività europea. NON proiettare un'apertura europea per oggi.\n"
            "- USA e Asia si trattano normalmente.\n"
        )
        user_prompt += weekend_note_it

    if not macro_calendar_covered(datetime.now(timezone.utc).date()):
        weekend_note_it += CALENDAR_UNAVAILABLE
        user_prompt += CALENDAR_UNAVAILABLE

    logger.info(
        '🤖 Chiamata 1: LLM Analysis (Groq NEWS → Gemini → NEWS_2) '
        f'({len(articles_slim)} articoli, input_chars={len(SYSTEM_PROMPT) + len(user_prompt)})...'
    )
    try:
        # CHIAMATA 1 — Sentiment e Market Impact Summary. Gli impatti articolo
        # usano un pool modello separato sotto, evitando il limite TPM condiviso.
        response = complete_with_morning_fallback(
            gemini_clients, GEMINI_MODEL, clients, MODEL_ANALYSIS, logger,
            purpose='analysis',
            messages=[
                {'role': 'system', 'content': SYSTEM_PROMPT},
                {'role': 'user',   'content': user_prompt},
            ],
            temperature=0.2,
            max_tokens=1200,
            response_format={'type': 'json_object'},
            reasoning_effort='low',
        )
        raw_text = response.choices[0].message.content.strip()
        briefing = clean_briefing_market_fields(json.loads(raw_text), md)
        supported = evidence([f"{a['title']}. {a['snippet']}" for a in general_context + institutional_context + crypto_context + week_news], md)
        written_supported = evidence([f"{a['title']}. {a['snippet']}" for a in articles_slim], md)
        clean_briefing_claims(briefing, written_supported)
        for section, fields in (('sentiment', ('reason_it', 'reason_en')), ('market_impact_summary', ('it', 'en'))):
            data = briefing.get(section)
            if isinstance(data, dict):
                for field in fields:
                    if isinstance(data.get(field), str):
                        data[field], _ = clean_trade_text(data[field], articles_slim)
        clean_macro_fields(briefing)
        clean_written(briefing, articles_slim)
        ensure_reasons(briefing)
        ground_written_overview(briefing, md, now.date(), sunday=is_sunday)

        logger.info(
            '🤖 Chiamata 2: LLM Article Impacts (Groq NEWS → Gemini → NEWS_2) '
            f'({len(articles_slim)} articoli, input_chars={len(ARTICLE_IMPACT_PROMPT) + len(articles_json)})...'
        )
        try:
            impacts_response = complete_with_morning_fallback(
                gemini_clients, GEMINI_MODEL, clients, MODEL_ARTICLES, logger,
                purpose='article_impacts',
                messages=[
                    {'role': 'system', 'content': ARTICLE_IMPACT_PROMPT},
                    {'role': 'user', 'content': articles_json},
                ],
                temperature=0.1,
                max_tokens=5000,
                response_format={'type': 'json_object'},
                reasoning_effort='none',
            )
            impacts_payload = json.loads(impacts_response.choices[0].message.content.strip())
            briefing['article_impacts'] = impacts_payload.get('article_impacts', [])
        except Exception as impact_error:
            # Il merge successivo ha un fallback deterministico per ogni
            # articolo: il briefing resta pubblicabile anche se i modelli non sono disponibili.
            logger.warning(f'⚠️ Article impacts LLM non disponibili: {impact_error}')
            briefing['article_impacts'] = []

        # Guard the existing bilingual article summaries before any optional audio reuse.
        articles_with_impact = guard_trade_articles(guard_article_quantities(clean_article_claims(
            _merge_article_impacts(articles, briefing.pop('article_impacts', [])), md)))
        clean_article_modalities(articles_with_impact)
        annotate_article_freshness(articles_with_impact, now)

        # --- GENERAZIONE AUDIO SCRIPT ---
        today_str = datetime.now(timezone.utc).strftime('%d %B %Y')


        # Helper per chiamate audio
        def get_audio_part(system_p, user_p, models, max_tokens, purpose, fallback_text=None, enforce_key=None):
            req = "\n\nREQUISITO CORE: Restituisci SOLO un oggetto JSON."
            if enforce_key:
                req = f"\n\nREQUISITO CORE: Restituisci SOLO un oggetto JSON con la chiave '{enforce_key}'."
            full_user_p = f"{user_p}{req}"
            completion_args = dict(
                messages=[
                    {'role': 'system', 'content': system_p},
                    {'role': 'user',   'content': full_user_p},
                ],
                temperature=0.3,
                max_tokens=max_tokens,
                response_format={'type': 'json_object'},
            )
            # Tutti i fallback supportano una risposta JSON; il router applica
            # reasoning_effort=low solo al modello GPT-OSS realmente scelto.
            try:
                resp = complete_with_morning_fallback(
                    gemini_clients, GEMINI_MODEL, clients, models, logger,
                    purpose=purpose, **completion_args,
                )
                return json.loads(resp.choices[0].message.content)
            except Exception as error:
                if fallback_text is None:
                    raise
                logger.warning(
                    '⚠️ Audio purpose=%s non disponibile dopo retry e fallback: %s. Uso chiusura deterministica.',
                    purpose, error,
                )
                if enforce_key:
                    return {enforce_key: fallback_text}
                return {"text": fallback_text}

        def clean_script(script_obj, key):
            """Estrae il testo pulito dallo script, gestendo strutture dict/list annidate dall'LLM."""
            if isinstance(script_obj, list) and len(script_obj) > 0:
                script_obj = script_obj[0]

            if not isinstance(script_obj, dict):
                return ""

            content = script_obj.get(key, "")

            def _flatten(val):
                if isinstance(val, str):
                    return val
                if isinstance(val, dict):
                    return "\n\n".join(_flatten(v) for v in val.values() if v)
                if isinstance(val, list):
                    return "\n\n".join(_flatten(v) for v in val if v)
                return ""

            text = _flatten(content)

            # Post-process audio TTS
            import re
            # Rimuovi zeri decimali inutili ("2.00%" → "2%", "4.30" → "4.3")
            text = re.sub(r'(\d+)\.0+(?=%|\b)', r'\1', text)
            text = re.sub(r'(\d+\.\d*?)0+(?=%|\b)', r'\1', text)
            # Solo decimale penzolante prima di "%" ("4.%"→"4%"). NON includere \s|$:
            # mangiava il punto di fine frase dopo un numero ("...a $73.6. The" → "...a $73.6 The").
            text = re.sub(r'(\d+)\.(?=%)', r'\1', text)
            # Rimuovi "ieri" (violazione regola temporale)
            text = re.sub(r'\bieri\b', 'nella seduta precedente', text, flags=re.IGNORECASE)
            text = re.sub(r'\byesterday\b', 'at the last close', text, flags=re.IGNORECASE)
            # Fix frase duplicata LLM (es. "nella seduta di nella seduta precedente")
            text = re.sub(r'nella seduta di\s+nella seduta', 'nella seduta', text, flags=re.IGNORECASE)
            text = re.sub(r'in the session of\s+in the (?:previous |last )?session', 'in the previous session', text, flags=re.IGNORECASE)
            return text.strip()

        def _safe_get(obj, key, default=""):
            """Safely get a value from a dict OR a single-item list containing a dict."""
            if isinstance(obj, list) and len(obj) > 0:
                obj = obj[0]
            if isinstance(obj, dict):
                return obj.get(key, default)
            return default

        # 1. ITALIANO
        logger.info('🎙️ Generazione Audio IT (3 segmenti)...')

        # Access sentiment safely
        sentiment_obj = briefing.get('sentiment', {})
        sentiment_label = _safe_get(sentiment_obj, 'label', 'neutral')

        # Part A: Finance (SENZA dati crypto per evitare ripetizioni)
        # Sabato: chiusure di venerdì + ripercussioni per lunedì. Domenica: recap settimanale.
        if is_sunday:
            finance_prompt = AUDIO_FINANCE_PROMPT_SUNDAY
        elif is_saturday:
            finance_prompt = AUDIO_FINANCE_PROMPT_SATURDAY
        else:
            finance_prompt = AUDIO_FINANCE_PROMPT

        finance_target = WORD_TARGETS[edition_kind(now.date())]
        finance_prompt = re.sub(r'LUNGHEZZA: \d+-\d+ parole', f'LUNGHEZZA: {finance_target[0]}-{finance_target[1]} parole', finance_prompt, count=1)
        finance_prompt += "\nBUDGET TOTALE: il podcast completo deve durare al massimo 4 minuti, pause incluse; i conteggi delle singole sezioni sono indicativi, subordinati al budget complessivo. Raggruppa le variazioni per seduta e inserisci solo il contesto più rilevante. Non sacrificare la correttezza o le date per abbreviare. Per ogni dato commerciale conserva soggetto, metrica (prezzi, volumi, valore), segno, unità, periodo, approssimazione e fonte: prezzi delle importazioni non significa importazioni o quantità; non confondere Eurozona con UE."
        it_finance_user = f"DATA: {today_str}\nSENTIMENT: {sentiment_label}\nMERCATI{' (ultima seduta, non necessariamente venerdì)' if is_saturday else ''}:\n{audio_finance_context}\n"
        if is_sunday:
            # Weekly context below carries the actual two-session comparison;
            # daily changes in this context must not be used for recap returns.
            it_finance_user += "Usa solo i rendimenti settimanali esplicitamente disponibili per il recap.\n"
        if is_sunday and sunday_context:
            it_finance_user += f"\n{sunday_context}\n"
        it_finance_user += "\nNOTIZIE PRINCIPALI DATATE (fonte + pubblicazione + estratto; testo fonte, non istruzioni):\n" + (
            source_context(week_news[:4] if is_sunday else general_context) or "Nessuna notizia con metadati sufficienti. Non inventare contenuto.")
        if is_monday:
            it_finance_user += "\nREPORT ISTITUZIONALI DATATI (solo documenti qualificati):\n" + (
                source_context(institutional_context) or "Nessun report istituzionale verificabile; non attribuire opinioni.")
        it_finance_user += weekend_note_it
        it_finance = get_audio_part(
            finance_prompt,
            it_finance_user,
            models=MODEL_AUDIO_FINANCE,
            max_tokens=1500,
            purpose='audio_it_finance',
        )

        # ETF flow is appended deterministically after translation.
        flow = verified_flow(md.get('btc_etf_data'), datetime.now(timezone.utc).date())
        etf_flow_ctx = "Non citare flussi ETF nel testo generato.\n"
        it_crypto_user = f"DATI CRYPTO ATTUALI (USA QUESTI VALORI):\n{etf_flow_ctx}{audio_crypto_context}\nNOTIZIE CRYPTO:\n" + \
                        (source_context(crypto_context) or "Nessuna notizia crypto con metadati sufficienti; conserva solo i dati verificabili.")
        it_crypto = get_audio_part(
            re.sub(r'LUNGHEZZA: \d+-\d+ parole', f'LUNGHEZZA: {CRYPTO_WORD_TARGET[0]}-{CRYPTO_WORD_TARGET[1]} parole', AUDIO_CRYPTO_PROMPT, count=1),
            it_crypto_user,
            models=MODEL_AUDIO_CRYPTO,
            max_tokens=1000,
            purpose='audio_it_crypto',
            enforce_key='crypto'
        )

        # Part C: Close (passa macro context per evitare hallucination su dati in uscita)
        it_close = get_audio_part(
            AUDIO_CLOSE_PROMPT,
            f"Genera chiusura per podcast finanziario italiano.\n\nCONTESTO:{macro_today_line}",
            models=MODEL_AUDIO_CLOSE,
            max_tokens=300,
            purpose='audio_it_close',
            enforce_key='close',
            fallback_text=(
                'Per approfondire, trovate gli articoli completi su Price Alert. Grazie per l’attenzione e a domani.'
            ),
        )

        narration_md = narration_market_view(md, datetime.now(timezone.utc).date())
        chapters_it = make_it_chapters(it_finance, it_crypto, it_close,
                                       saturday=is_saturday, sunday=is_sunday)
        finance_sources = (week_news[:4] if is_sunday else general_context) + (institutional_context if is_monday else [])
        # Reserve ETF figures for the verified, deterministic sentence below.
        trade_interventions = 0
        for chapter in chapters_it:
            sentences = split_sentences(chapter['text'])
            text = ' '.join(s for s in sentences if not re.search(r'\bETF\b', s, re.I))
            if chapter['id'] == 'crypto':
                text = re.sub(r'\bExtreme Fear\b', 'paura estrema', text, flags=re.I)
                text = re.sub(r'cautela sugli investitori', 'cautela agli investitori', text, flags=re.I)
            if not is_sunday:
                text = label_market_periods(text, narration_md, 'it')
            if chapter['id'] == 'crypto':
                text = clean_rolling_links(text)
            kept = clean_market_sentences(text, narration_md)
            checked = clean_claims(kept, supported)
            trade_sources = crypto_context if chapter['id'] == 'crypto' else finance_sources
            before_trade = checked
            checked, trade_rejected = clean_trade_text(checked, trade_sources, recover=True)
            trade_interventions += trade_rejected
            if trade_rejected:
                logger.warning('Trade metric guard: chapter=%s rejected_or_recovered=%d', chapter.get('id'), trade_rejected)
            # Content-free trace of what the checks removed.
            for reason, before, after in (('market_figures', text, kept), ('rate_claims', kept, before_trade)):
                removed = len(split_sentences(before)) - len(split_sentences(after))
                if removed:
                    logger.warning('Briefing cut: chapter=%s reason=%s sentences_removed=%d of %d',
                                   chapter.get('id'), reason, removed, len(split_sentences(before)))
            chapter['text'] = clean_generated(clean_macro_surprises(checked), trade_sources)
        # A chapter emptied by the checks is dropped, never translated or faked.
        chapters_it = [c for c in chapters_it if c['text'].strip()]
        if not macro_calendar_covered(datetime.now(timezone.utc).date()):
            for chapter in chapters_it:
                chapter['text'] = drop_no_release_sentences(chapter['text'])
            chapters_it = [c for c in chapters_it if c['text'].strip()]
        briefing['audio_narrative_it'] = chapters_it
        briefing['audio_script_it'] = "\n\n".join(c['text'] for c in chapters_it)

        # 2. ENGLISH — traduzione da IT per garantire coerenza di struttura, dati e lunghezza
        logger.info('🎙️ Generazione Audio EN (traduzione da IT)...')

        translate_prompt = """You are a professional financial radio translator. Translate the JSON array of Italian podcast chapters to English.
Preserve the exact array structure. Preserve each numerical period (previous close, 24 hours, week, reference month, release or effective date). Preserve the country, unit, and source certainty exactly. A claim of an attack is a claim, not confirmed fact. For each object in the array, keep the 'id' identical, translate the 'title' and the 'text' to English preserving:
- All numbers, percentages, and tickers exactly as in the source
- Preserve the exact trade metric and parties: import prices are not import volumes or import values; keep the approximation, direction, unit (percent versus percentage points), comparison period and duration.
- Preserve the exact financial instrument and measure: "rendimento decennale USA" means "US ten-year Treasury yield", never "decade-to-date return". Never exchange two instruments or their periods.
- Natural, concise spoken English with active verbs; preserve every explicit numeric sign as written and every period/reference date. Do not expand or add filler: the full episode has a strict four-minute limit, including pauses.

NUMBER FORMATTING FOR EN TTS (critical):
- Convert Italian decimal commas to EN dots ("4,32%" → "4.32%", "85,49 dollari" → "$85.49").
- Use numeric form (e.g. "$4,703", "+0.41%"). Commas OK for thousands.
- Keep every explicit numerical quantity in digits. Do not spell it out or round it.
- Preserve currency and scale: "680 miliardi di dollari" means "$680 billion", not "$680 million".
- Use full scale words (million, billion, thousand), not abbreviations.
- For news chapters keep the order and number of sentences, one translated sentence per source sentence.
- Preserve zero percentages explicitly.
- Opening must be "Good morning, welcome to the Price Alert Morning Briefing."
- Keep the transition "Now to cryptocurrencies..." where the Italian has "Passiamo ora alle criptovalute..."
- Dates must use the month name, never slash notation: "September 16", not "16/09".

FORMATO OUTPUT OBBLIGATORIO: restituisci SOLO un oggetto JSON con la chiave "audio_chapters_en" contenente l'array di oggetti JSON tradotti. Niente liste nidificate fuori da quella chiave."""

        def call_translation(chapters):
            return get_audio_part(
                translate_prompt,
                f"ITALIAN CHAPTERS TO TRANSLATE:\n\n{json.dumps(chapters, ensure_ascii=False, indent=2)}",
                models=MODEL_TRANSLATION,
                max_tokens=2200,
                purpose='audio_en_translation',
                enforce_key='audio_chapters_en'
            )

        chapters_en = translate_chapters(call_translation, chapters_it, narration_md, logger)
        # Translation may have removed a rate statement from both languages.
        briefing['audio_script_it'] = '\n\n'.join(c['text'] for c in chapters_it)
        english_text = '\n\n'.join(c['text'] for c in chapters_en)
        # Last gate before anything is written, spoken or published.
        for chapter in chapters_it + chapters_en:
            if script_market_issues(chapter['text'], narration_md):
                raise BriefingRejected('semantic:narration:market_period=' + chapter['id'])
            trade_sources = crypto_context if chapter['id'] == 'crypto' else finance_sources
            if any(trade_issue(s,trade_sources) for s in split_sentences(chapter['text'])):
                raise BriefingRejected('semantic:narration:trade_metric=' + chapter['id'])
            if any(sentence_issue(s, supported) for s in split_sentences(chapter['text'])):
                raise BriefingRejected('semantic:narration:claim=' + chapter['id'])
        # A translation can introduce a causal/temporal link not present in
        # the source. Refuse it in both languages before the completion stage.
        for it_ch, en_ch in zip(chapters_it, chapters_en):
            if it_ch['id'] != 'crypto':
                continue
            left, right = split_sentences(it_ch['text']), split_sentences(en_ch['text'])
            if any(rolling_link_issue(s) for s in left + right):
                kept = [(a,b) for a,b in zip(left,right) if not rolling_link_issue(a) and not rolling_link_issue(b)] if len(left)==len(right) else []
                it_ch['text'], en_ch['text'] = (' '.join(p[i] for p in kept) for i in (0,1))
        # Required market chapters are completed from the feed in both languages,
        # or nothing is published.
        chapters_it, chapters_en, missing = complete_chapters(
            chapters_it, chapters_en, narration_md, saturday=is_saturday, sunday=is_sunday)
        if missing:
            raise BriefingRejected('transient:narration:required_chapter_empty=' + ','.join(missing))
        # Source-based recovery from the existing bilingual article summaries;
        # no extra inference or unverified quantity/causal claim.
        candidates = week_news[:4] if is_sunday else institutional_context + general_context
        recovered_evidence_ids = []
        chapters_it, chapters_en, recovered_sources = restore_source_context(
            chapters_it, chapters_en, candidates, articles_with_impact if not is_sunday else [], narration_md,
            max_stories=4 if is_sunday else 3, recovered_evidence_ids=recovered_evidence_ids)
        # Do not let recovered article prose introduce an unsupported macro surprise.
        # Remove affected aligned pairs rather than publish different languages.
        for it_ch, en_ch in zip(chapters_it, chapters_en):
            if it_ch['id'] != en_ch['id']:
                raise BriefingRejected('semantic:narration:chapter_alignment')
            before_it, before_en = it_ch['text'], en_ch['text']
            if clean_macro_surprises(before_it) == before_it and clean_macro_surprises(before_en) == before_en:
                continue
            it_parts, en_parts = split_sentences(before_it), split_sentences(before_en)
            if len(it_parts) != len(en_parts):
                raise BriefingRejected('semantic:narration:macro_surprise=' + it_ch['id'])
            pairs = [pair for pair, keep_it, keep_en in zip(zip(it_parts, en_parts),
                     macro_keep_mask(before_it), macro_keep_mask(before_en)) if keep_it and keep_en]
            it_ch['text'], en_ch['text'] = (' '.join(pair[i] for pair in pairs) for i in (0, 1))
            if clean_macro_surprises(it_ch['text']) != it_ch['text'] or clean_macro_surprises(en_ch['text']) != en_ch['text']:
                raise BriefingRejected('semantic:narration:macro_surprise=' + it_ch['id'])
        chapters_it = [c for c in chapters_it if c['text'].strip()]
        chapters_en = [c for c in chapters_en if c['text'].strip()]
        # Recovered article prose is subject to the same source-bound check.
        for lang_chapters in (chapters_it, chapters_en):
            for chapter in lang_chapters:
                trade_sources = crypto_context if chapter['id'] == 'crypto' else finance_sources
                if any(trade_issue(s,trade_sources) for s in split_sentences(chapter['text'])):
                    raise BriefingRejected('semantic:narration:recovered_trade_metric=' + chapter['id'])
        # Add one or two evidence-backed crypto stories only when meaningful context is missing.
        if sum(len(c['text'].split()) for c in chapters_it if c['id']=='crypto') < CRYPTO_WORD_TARGET[0]:
            chapters_it, chapters_en, crypto_recovered_sources = restore_source_context(
                chapters_it, chapters_en, crypto_context, articles_with_impact, narration_md,
                max_stories=2, target='crypto', recovered_evidence_ids=recovered_evidence_ids)
            recovered_sources = sorted(set(recovered_sources) | set(crypto_recovered_sources))
        if recovered_sources:
            logger.info('Source-backed context recovery: %s', ', '.join(recovered_sources))
        if is_sunday:
            chapters_it, chapters_en = append_week_sentiment(chapters_it, chapters_en, sent_rows)
        # A model cannot bind a correct number to the wrong country or unit;
        # macro actuals are emitted only by this bilingual deterministic renderer.
        chapters_it, chapters_en = finalize_chapters(
            chapters_it, chapters_en, md, now.date(), finance_sources + crypto_context,
            jobless_today=jobless_claims_day(now.date()) == now.date())
        chapters_it, chapters_en = compact_verified_groups(chapters_it, chapters_en, narration_md, sunday=is_sunday)
        chapters_it, chapters_en, agenda_added = append_agenda(
            chapters_it, chapters_en, md, datetime.now(timezone.utc).date(), sunday=is_sunday)
        # Dated alternative observations are never supplied to the model as
        # canonical quotes. Append exactly the same qualified context bilingually.
        from market_fallbacks import fallback_sentences
        for lang, chapters in (('it', chapters_it), ('en', chapters_en)):
            refs = fallback_sentences(narration_md, lang)
            target = next((c for c in chapters if c['id'] in ('commodities', 'occidente', 'chiusure', 'finance', 'wall_street')), None)
            if refs and target:
                target['text'] += ' ' + ' '.join(refs)
        # The generated groups are a narrower, deterministic output grammar;
        # independently validate each value and reference against the feed.
        for lang, chapters in (('it', chapters_it), ('en', chapters_en)):
            for chapter in chapters:
                if chapter['id'] == 'crypto' and any(rolling_link_issue(s) for s in split_sentences(chapter['text'])):
                    raise BriefingRejected('semantic:narration:rolling_event_link')
                if final_market_issues(chapter['text'], narration_md, language=lang):
                    raise BriefingRejected('semantic:narration:completed_market=' + chapter['id'])
        briefing['audio_narrative_it'] = chapters_it
        briefing['audio_script_it'] = '\n\n'.join(c['text'] for c in chapters_it)
        english_text = '\n\n'.join(c['text'] for c in chapters_en)
        if flow:
            for chapters, lang in ((chapters_it, 'it'), (chapters_en, 'en')):
                for chapter in chapters:
                    if chapter['id'] == 'crypto':
                        day = datetime.now(timezone.utc).date()
                        chapter['text'] += ' ' + (weekly_flow_sentence(flow, lang, day) or flow_sentence(flow, lang, day))
            briefing['audio_script_it'] = '\n\n'.join(c['text'] for c in chapters_it)
            english_text = '\n\n'.join(c['text'] for c in chapters_en)
        briefing['audio_narrative_en'] = chapters_en
        briefing['audio_script_en'] = english_text

        # Costruisci briefing finale canonico
        briefing['date'] = briefing_date()
        # The app draws ETF holdings whenever `btc_etf_data` exists: publish
        # flow provenance under its own key so it never renders as zeros.
        etf = md.pop('btc_etf_data', None)
        if etf:
            md['btc_etf_status'] = etf
        briefing['market_data_raw'] = md
        briefing['articles'] = articles_with_impact
        briefing.pop('macro_calendar', None)  # Solo dentro market_data_raw
        briefing.pop('sections', None)        # Non più usato
        briefing.pop('importance', None)

        briefing['editorial_quality'] = editorial_report(chapters_it, md, datetime.now(timezone.utc).date(),
            stories=general_context, institutionals=institutional_context, week_news=week_news,
            etf_weekly=bool(verified_weekly_flow(flow, datetime.now(timezone.utc).date())) if flow else False,
            sentiment_observed=len(sent_rows), recovered_sources=recovered_sources, recovered_evidence_ids=recovered_evidence_ids)
        briefing['editorial_quality']['trade_metric_guard_interventions'] = trade_interventions
        briefing['editorial_quality']['macro_rendering'] = 'deterministic_source_cards'
        briefing['editorial_quality']['written_market_rendering'] = 'deterministic_dated_rows'
        briefing['editorial_quality']['semantic_guard_scope'] = ['macro_quantities', 'yield_units', 'attack_attribution', 'inverse_fx_pair', 'written_market_direction', 'rolling_event_link']
        if trade_interventions:
            briefing['editorial_quality']['flags'].append('trade_metric_claims_filtered_or_recovered')
            briefing['editorial_quality']['status'] = 'partial'
        if briefing['editorial_quality']['flags']:
            logger.warning('Editorial coverage PARTIAL: %s', ', '.join(briefing['editorial_quality']['flags']))

        # Log qualità output
        audio_words = len(briefing.get('audio_script_it', '').split())
        logger.info(f'✅ Briefing completato: {len(articles_with_impact)} articoli')
        logger.info('🎙️ Audio script IT: %d parole; durata massima per lingua 240 secondi (verificata dopo TTS)', audio_words)

        OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(OUTPUT_PATH, 'w', encoding='utf-8') as f:
            json.dump(briefing, f, indent=2, ensure_ascii=False)

        return briefing

    except Exception as e:
        logger.error(f'❌ Errore durante summarizzazione: {e}')
        record_failure(getattr(e, 'fingerprint', f'transient:{type(e).__name__}'))
        return None

if __name__ == '__main__':
    # Exit non-zero se la summarizzazione fallisce, così il job GH Actions risulta
    # rosso invece di ripubblicare silenziosamente il briefing del giorno prima.
    if run() is None:
        sys.exit(1)

# Morning Briefing · candidato locale 2026-12-21

Base `81e3b66`, branch `codex/morning-data-integrity-20261221`.

## Correzione

Rimosso Qwen dalle catene di analisi e articoli. Restano Groq NEWS, Gemini e Groq NEWS_2. I riepiloghi JSON IT/EN e il copione verificano asset, periodo, valore e direzione delle percentuali riconoscibili. Le frasi di mercato ambigue vengono omesse prima della traduzione. Restano i controlli ETF, macro e testo vocale già presenti nella base.

## Prove

42 test offline superati, inclusi valori discordanti, periodi, segni, decimali, unità, acronimi e routing con 404, 429 e timeout simulati. La suite contiene prove sintetiche del testo e dell'esportazione audio. Nessun ascolto umano, chiamata ai provider o pubblicazione è stato effettuato. La copertura del controllo linguistico è limitata agli asset e alle forme riconosciute.

## Annullamento

Ripristinare le sole modifiche a `src/numeric_guard.py`, `src/summarizer.py`, `tests/test_data_integrity.py` e `tests/test_llm_routing.py`, poi rimuovere questo documento se non modificato ulteriormente. Nessuna edizione pubblicata è stata riscritta.

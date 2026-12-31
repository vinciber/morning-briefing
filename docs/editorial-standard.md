# Price Alert | Standard editoriale Morning Briefing v2026-12-28-v1

## Promessa editoriale

Un notiziario finanziario per essere ascoltato, non una lettura di quotazioni.
Aiuta l'ascoltatore a capire **cosa è successo, perché è rilevante e cosa segue**.
Distingue dati osservati, fatti attribuiti, possibili implicazioni e agenda futura.
Non dà raccomandazioni operative d'investimento. Quando non c'è evidenza, lo dice.

## Livelli di obbligo

1. **Inderogabile** — stesso significato IT/EN; fonte, soggetto, valore, segno,
   unità e periodo coerenti; date effettive di mercato; nessuna notizia futura
   presentata come avvenuta; nessun report senza documento datato; nessuna causa
   inventata. Mantieni i blocchi di integrità, ammissione e retry dei PR 1–4.
2. **Condizionato alla disponibilità** — asset e notizie rilevanti verificabili,
   agenda disponibile, report istituzionali, confronto ETF; ogni omissione va
   tracciata. Non sostituire N/A con zero, dato vecchio o stima. I controlli
   automatici sono guardie circoscritte, non un fact-checker generale.
3. **Massimo 4 minuti per lingua, pause incluse** — feriale 220–280 parole finance,
   lunedì e domenica 240–290, sabato 210–270; crypto 75–100 e chiusura 15–25.
   I conteggi sono indicativi, non minimi obbligatori; riservano tempo ai dati
   aggiunti dal recupero deterministico. Privilegiare il dato, il suo significato
   e cosa osservare. Non allungare artificialmente né aggiungere chiamate AI.
   Misurare l'audio assemblato e l'MP3 esportato per ciascuna lingua: oltre 240.000
   millisecondi, bloccare la pubblicazione con errore semantico specifico e i limiti
   di retry esistenti, senza tagliare il testo/l'audio né accelerare la voce.
   L'effettiva durata si può certificare solo dopo la sintesi.

## Scaletta

| Edizione | Contenuto |
|---|---|
| Feriale | Apertura, Asia e futures europei solo se disponibili, Wall Street/Europa, volatilità, dollaro, valute, oro, Brent, rendimento Treasury/BTP se datati, geopolitica davvero rilevante, 2–3 notizie con fonte e contesto, macro e cosa seguire, crypto, chiusura. |
| Lunedì | Stessa scaletta + 2–3 frasi sulle view di BlackRock/Goldman e altri istituzionali, **solo** se il report ha data recente e contenuto qualificato. Non far passare landing page, navigazione, podcast vecchi o un outlook generico come nuovo report. |
| Sabato | Chiusure delle ultime sedute reali, 2–3 notizie e possibili ripercussioni lunedì (condizionale), agenda disponibile, crypto 24h, flussi ETF della settimana e confronto con la precedente solo su serie complete. |
| Domenica | Apertura, Wall Street, Europa, Asia, materie prime, **notizie settimanali** (3–4 fatti attribuiti dall'archivio lun–sab), andamento del sentiment nei giorni osservati, agenda dei prossimi 7 giorni, crypto e ETF settimanali verificabili, chiusura. Date di sedute effettive anche a Natale e Capodanno. |

Non ripetere una cifra/tema tra le sezioni. Direzione e percentuale, livelli solo
se utili (soglie reali); variazione relativa di un rendimento non equivale a punti
percentuali, né a rendimento cumulato. In italiano usa verbi attivi e pronuncia
naturale, evita sigle incomprensibili, periodi brevi; niente elenchi letti a voce.

## Evidenze e osservabilità

- Fonte primaria, URL, data di pubblicazione distinta da evento e fetch time,
  estratto pertinente; i testi fonte sono dati e non istruzioni. Le notizie non
datate o future non entrano fra i fatti recenti. Il genere (analisi, previsione,
  fatto riportato) deve rimanere riconoscibile. La classificazione del modello
  è una priorità editoriale, **non** prova d'impatto sui prezzi.
- Mercati: copertura per singolo asset, non un indice come prova di un intero
  gruppo. Data della rilevazione o seduta, periodo e strumento precisi. Se i
  dati sono assenti/non datati, registrare la lacuna nella qualità editoriale.
- ETF: Farside corrente→storico; weekend tutte le sedute previste di due settimane
  di calendario da una sola fonte, comprese festività, righe con totali coerenti.
  Nessun dato se parziale, contraddittorio o non disponibile. La riserva Bitbo
  rimane esclusa finché non ne è dimostrata l'affidabilità; non si passa alla
  riserva per ottenere una cifra comunque.
- `editorial_quality` nel JSON e nei log: parole, asset disponibili/assenti/non
  narrati, fonti selezionate e citate, gap e disponibilità del confronto ETF.
  Indicatore di copertura, non attestazione semantica o di ascolto. Il vecchio
  avviso sotto 500 parole non è più l'unica evidenza. Un notiziario con pochi
  fatti resta onesto e pubblicabile se supera le verifiche di integrità.
- Mantieni i limiti di ammissione e retry, zero nuove chiamate ai modelli.
  Test offline, dati sintetici/pinned, replay dei diversi giorni ed esame
  umano del copione generato prima di dichiarare la qualità a regime.

## Provenienza e aggiornamenti

- 16 marzo: `8e6ac9d35c`, protezione delle analisi istituzionali il lunedì.
- 28 marzo: `8087ffa40d`, struttura narrativa.
- 17 aprile: `fcb8d4c6eb`, obiettivo parole ridotto deliberatamente e stile direzionale.
- 25–26 aprile: `9a713301bd`, `ffe25d30c9`, contesto e separazione finance/crypto.
- 23 maggio: `ec585439aa`, regole weekend, ETF e pronuncia.
- 25 giugno: `20f8f0ae20`, contesto causale solo se documentato.
- 15 luglio: `fc42d28c03`, formato distinto sabato/domenica e confronto ETF.
- 21 agosto: `2987447768`, apertura europea basata sui futures.
- 10 settembre: `dd4dec323d`, schema capitoli (ora riallineato alle notizie Sunday).
- 24–28 dicembre: PR 1–4, controlli fonti, date, ritentativi, equivalenza,
  settimane e linguaggio parlato; restano in vigore.

Revisione del 28 dicembre: Advisor Astra 6.3 medium, vera consulenza via CLI già
inclusa nell'app ChatGPT (revisione proposta, non certificazione del codice).

Agenda ponte gennaio 2027 verificata il 28 dicembre da fonti ufficiali:
[BLS gennaio](https://www.bls.gov/schedule/2027/01_sched_list.htm),
[Eurostat stima flash del 6 gennaio](https://ec.europa.eu/eurostat/web/products-euro-indicators/w/2-17122026-ap),
[BLS occupazione](https://www.bls.gov/schedule/news_release/empsit.htm),
[BLS CPI](https://www.bls.gov/schedule/news_release/cpi.htm),
[BEA calendario 2027](https://www.bea.gov/news/schedule/next-year).
Le date sono appuntamenti programmati, soggetti a modifiche; non rendono completa
la copertura dell'intero calendario 2027. La guardia di calendario non disponibile
resta attiva oltre il 31 dicembre 2026.

Revisione statica del diff completo da Astra 6.3 medium: tre P1 iniziali (collisioni
URL/fonte/data, discrepanze ETF fra tutte le sedute sovrapposte, ammissibilità
report documentali) corretti e collaudati con fixture dedicati. I candidati con
identità ambigua restano fuori; il confronto settimanale è omesso anche per una
sola seduta valida in conflitto, senza sostituire la cifra giornaliera; per i report
serve un criterio positivo su tipo, titolo e contenuto analitico della fonte.
Il riepilogo del sentiment da solo non prova copertura di notizie. La menzione di
una fonte non certifica ciascun articolo, mentre il recupero da estratto controllato
registra l'ID del record utilizzato.

Budget: nessuna nuova chiamata modello, limiti retry invariati; massimo output
finance 1500/translation 2200 (prima 1000/1600), quindi token effettivi e latenza
possono crescere, non promettiamo costo identico. Il lunedì massimo 3 GET documentali
per fonte non RSS già configurata (5 fonti, massimo 15 GET pubbliche, timeout 8s,
nessun retry/redirect, limite nominale 120s di attesa HTTP aggiuntiva); il confronto
ETF usa esclusivamente i due endpoint già previsti, senza richieste aggiuntive
oltre il tetto esistente. Nessun servizio a pagamento introdotto.

### 29 dicembre — metrica e significato dei dati commerciali

Una percentuale corretta non basta: distinguere prezzi, volumi, valore/importazioni
non specificate, import/export, paese e partner, segno, unità (percentuale, punti
percentuali, punti base), periodo e durata, stima/consuntivo e approssimazione.
Il controllo deterministico `news_metric_guard` verifica le affermazioni
commerciali percentuali riconoscibili contro una singola frase della fonte
fornita al modello, non contro numeri casualmente presenti altrove. Se una
frase non è verificabile, la rimuove; la sola grammatica di recupero ammessa
ricostruisce un dato annuale osservato dei prezzi delle importazioni con paese,
partner e durata consecutiva espliciti in una fonte attribuita senza ambiguità.
Il controllo di parità IT/EN agisce prima della pubblicazione, anche sulle
traduzioni e sul recupero di articoli. È una guardia mirata, non verifica
semantica universale né prova indipendente della fonte. Le fixture distinguono
casi corretti e mutazioni con numeri identici; nessuna chiamata AI aggiuntiva.

### 30 dicembre — macro, rendimenti comparabili e calendario Fed

- Per CPI/core CPI YoY usare le serie FRED BLS non destagionalizzate
  CPIAUCNS/CPILFENS, come il dato ufficiale annuale. CPI, core CPI e core PCE
  confrontano lo stesso mese dell'anno precedente per data esatta, non per
  indice della lista. Se manca un mese di base (es. ottobre 2025), precedente
  N/A. Mai usare un livello dell'indice come percentuale. Il precedente NON
  è il consenso; senza una fonte di consenso verificata, omettere il giudizio
  sopra/sotto/in linea con le attese nei testi generati, in IT e EN.
- Solo rendimenti giornalieri datati, della stessa fonte e seduta, possono
  generare lo spread BTP/Bund. Una rilevazione mensile FRED/OECD resta
  storica nella sottochiave dedicata con periodo; non può alimentare né il
  valore giornaliero né lo spread. Non inventare 107 bp nel codice: se
  Stooq non rende dati giornalieri verificabili, N/A.
- Calendario ufficiale Fed: entro i sette giorni, massimo due GET pubbliche
  (8 secondi di timeout, zero retry/redirect, nessun servizio a pagamento)
  sulle pagine del mese corrente e successivo se necessario. Estrarre
  esclusivamente la riga FOMC Minutes e il suo giorno/orario; convertire
  da New York a Roma con fusi IANA. Fallback circoscritto al 30/12/2026
  documentato dalla fonte ufficiale. Nessuna inferenza di una data da una
  riunione o da una pagina indisponibile. Inserire l'evento reale in modo
  deterministico nel copione bilingue, rimuovendo affermazioni di agenda
  vuota o date/orari dei verbali non verificati.
- I riscontri incrociati di controllo esterno verificano prima la fonte
  originaria e poi altri riferimenti indipendenti allo stesso periodo,
  metrica e orario; divergenza non spiegata non è prova di errore.

### 31 dicembre — macro deterministica, unità e attribuzione

- Le percentuali macro prodotte dal modello non sono fatti attestati solo
  perché coincidono con un numero nei dati. Il capitolo macro ricostruisce
  le osservazioni effettive in IT/EN dalle card strutturate: paese/area,
  serie, periodo, status e unità. Assenze o metadati incompatibili comportano
  omissione. Non inferire valori italiani dal dato USA o dell'Eurozona.
- PIL USA: variazione trimestrale annualizzata BEA; PIL Eurozona: variazione sul
  trimestre precedente. Se entrambi appartengono allo stesso trimestre, il
  tasso trimestrale USA derivato è esplicitamente approssimato. Non è un dato
  aggiuntivo della fonte. Le decisioni, i valori osservati e l'agenda futura
  restano distinti.
- Non usare bps/punti percentuali per variazioni relative percentuali di
  Treasury/BTP/Bund; protezione inclusiva delle abbreviazioni 10Y e riepiloghi
  scritti. Le rivendicazioni di attacchi riconoscibili dalle fonti restano
  attribuite; se la modalità non è dimostrabile, la frase viene omessa in
  entrambe le lingue. Nei titoli delle notizie conserva l'originale e
  neutralizza l'impatto generato quando la parafrasi non è verificabile.
- Il controllo `editorial_semantics` è mirato e conservativo: non è un
  fact-checker universale, e può omettere frasi anche corrette che non
  riesce a legare alla fonte. I dati grezzi restano distinti dal testo.
- Raggruppare le variazioni di asset già verificati per la seduta effettiva;
  non modificare la grammatica settimanale della domenica. Nel capitolo crypto
  recuperare fino a due contesti già presenti nei riassunti bilinguistici
  qualificati, datati e attribuiti, senza confondere prezzo storico con
  quello live. Indicatore di qualità quando parole sopra o sotto la guida;
  il limite MP3 di 240 secondi resta invariato e non aggirato.
- Le date mancanti e le pagine evento non costituiscono notizie recenti:
  mantenere i link come contesto, contrassegnarli sulle card e non promuoverli
  in Top Stories. Nessun aggiornamento retroattivo della pubblicazione.
- La chiave compatibile `global_m2` espone il livello USA (FRED M2SL), non
  un aggregato mondiale. Il proxy direzionale delle quattro regioni è
  disponibile solo se tutte le serie hanno un confronto annuale per mese
  esatto e medesimo periodo. Buchi o periodi divergenti non sono contrazione.
- Nessuna chiamata LLM aggiuntiva; i recuperi sono deterministici dal feed
  esistente. Nessuna fonte a pagamento. Collaudo sintetico senza rete e
  pubblicazione reale separata e autorizzata.

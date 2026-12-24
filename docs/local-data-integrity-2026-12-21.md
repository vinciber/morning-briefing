# Morning Briefing — verifica locale del 21 dicembre 2026

## Base ed evidenze

- Run [50745100834](https://github.com/vinciber/morning-briefing/actions/runs/50745100834) con job check, briefing, deploy e notify conclusi con successo. Il log del job briefing indica checkout `93e014a` e fallback ETF con data 11 settembre e valore +3,8 milioni USD.
- La ricerca GitHub delle PR aperte e chiuse non ha restituito risultati. Il riferimento remoto verificato tramite connettore è `397a8d6`; fra `93e014a` e tale commit non risultano modifiche a src, test o workflow.
- Correzione nel worktree locale `worktrees/morning-briefing/data-integrity-20261221`, branch `codex/morning-data-integrity-20261221`. Commit e push autorizzati separatamente dal proprietario per questa correzione.

## Correzione

- Lettura della colonna esplicita Total dalle tabelle Farside (Bitbo escluso dal 2026-12-24: righe coerenti ma diverse da Farside), con data, unità e fonte. Righe incomplete, ambigue, future o oltre tre giorni feriali sono escluse. Il calendario delle festività di borsa non è disponibile. Il dato legacy senza provenienza viene omesso.
- Periodo di riferimento, pubblicazione, osservazione, riunione e decorrenza restano distinti. Le date passate non sono indicate come prossime. Le date di pubblicazione non documentate rimangono sconosciute.
- Le variazioni hanno un periodo esplicito. Controlli su quantità tradotte e variazioni di singoli asset con periodo esplicito. La frase ETF deriva dal dato verificato per entrambe le lingue.
- Controllo della notazione destinata alla sintesi vocale e test con voce finta. Nessuna prova di ascolto.

## Verifica e limiti

38 test offline superati con Python 3.12. Nessuna chiamata a provider AI o sintetizzatore reale. Qualità audio, pubblicazione e notifiche restano da verificare separatamente. Nessuna edizione pubblicata è stata modificata.

Il fetch Git della Engineering Knowledge Base è fallito per risoluzione DNS. Il report rimane qui in locale e non è stato pubblicato. Il mandato esclude ogni push.

## Annullamento

Il checkout originale è rimasto intatto. Per conservare le modifiche, copia prima il worktree o salva una patch includendo i file non tracciati. Per abbandonare il candidato, rimuovi il worktree e il branch dedicato solo dopo aver verificato che nessuna modifica locale debba essere conservata. Nessun comando di annullamento è stato eseguito.

Per rimuovere il worktree dopo averne salvato una copia completa, dalla root
Coding si può usare `git -C price-alert-tg-backend/morning-briefing worktree remove --force ../../worktrees/morning-briefing/data-integrity-20261221`.
Il comando elimina anche i file non tracciati del candidato. Le sole aggiunte
alla nota Obsidian e al suo indice vanno rimosse selettivamente, preservando
le modifiche preesistenti.

## Controllo della fonte del 21 dicembre

La pagina Farside consultata tramite browser di ricerca mostra intestazioni su più righe e una riga del 21 dicembre con fondi vuoti. Il parser esclude righe con trattini. La richiesta HTTP diretta a Farside ha restituito 403. Il fallback pubblico Bitbo ha risposto 200 e il percorso completo ha estratto 5,2 milioni USD per il 18 dicembre dalla colonna Totals. Farside mostrava 12,6 milioni per la stessa data nella consultazione web. I valori dei fornitori possono divergere e il copione indica il fornitore utilizzato. Il comportamento sul runner GitHub resta da verificare.

## Controlli di pubblicazione

Il controllo workspace globale resta in errore per cartelle e repository
estranei già presenti e per il riconoscimento del worktree. Il worktree è
registrato nello scope Git e il suo collegamento al repository è verificato.
Il controllo locale delle variabili documentate, la verifica dei segreti
staged, il controllo diff e la suite del progetto sono eseguiti separatamente.
Il commit usa questi controlli circoscritti senza modificare il gate globale.

# Market observations: bounded, zero-additional-cost fallbacks (2027-01-02)

Yahoo Finance stays the primary provider for the existing daily and weekly
tickers. The alternate Yahoo chart host is a retry of the **same provider**, not
an independent source. An unavailable or malformed response never becomes a
zero. Weekly observations remain subject to the existing calendar checks.

If a daily market row is missing, invalid or too old, the market fetcher records
separate `market_fallbacks` metadata. It does not populate the canonical ticker
with a different instrument. Up to three reference observations can be spoken
and shown in the written recap, with their dates, benchmark and units, via a
deterministic bilingual renderer after any model/translation stage. The canonical
row remains missing; a reference is not a return, a close for the canonical
ticker, or a claim that the market is unchanged.

| Missing primary | Candidate public source | Measure and limitation |
|---|---|---|
| BZ=F | [EIA RBRTE daily table](https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s=RBRTE&f=D) | Brent spot FOB USD/barrel, not futures. Release delays apply; date from week + weekday column. [Reuse policy](https://www.eia.gov/about/copyrights_reuse.php). |
| ^TNX | [US Treasury daily par yields](https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rate-archives) | 10-year par yield in %, not the Yahoo intraday yield quotation; prior-year file allowed at New Year. |
| EURUSD=X | [ECB reference rates](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html) | USD per EUR, reference fixing, not a market close/current quote. Exact daily dataset key and orientation checked. |
| Other supported Yahoo market rows (including GC=F) | Local published raw archive | Same data identity, maximum seven calendar days, prior edition only, no copied fallback, no inferred change; explicitly historical and not reconfirmed. |

Read-only probes on 2 Jan: EIA daily table supplied 29 Dec spot 88.09 USD/bbl;
ECB supplied 31 Dec EUR/USD reference 1.0585; Treasury previous-year CSV
supplied 31 Dec 5.21%. These are reference observations, not necessarily
equivalent to or independently confirming the exact Yahoo quote. Yahoo was
unavailable for gold and Brent at the time of the probe even after host retry.
CME and ICE public pages are references for manual comparison, not authorized
automated data feeds: [CME restrictions](https://www.cmegroup.com/trading/market-data-explanation-disclaimer.html).
No new key, account, commercial data subscription, scraping of restricted
exchange feeds or paid provider added. An independently licensed equivalent
gold/Brent futures source remains unqualified, so omit if neither fresh data
nor date-labelled archive context exists. The archive is not new validation.

The narration gate rejects explicit absolute-price claims and unquantified
market directions that have not been independently grounded in its output
grammar; percentage claims still require instrument, direction and period
matching. Generic oil is not proof of Brent; WTI is not Brent. Both original
and recovered model prose pass the final gate, with only exactly regenerated
deterministic reference/group text accepted. This remains a conservative
market-claim guard, not a universal semantic fact checker. Other source-specific
gates (macro releases, ETFs, crypto, source articles, decoded audio duration)
are unchanged. No daily value is substituted for a missing weekly return.

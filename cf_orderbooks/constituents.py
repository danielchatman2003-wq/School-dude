"""CME CF Bitcoin constituent exchanges (BRR / BRRNY / BRRAP / BRTI).

Source: CF Benchmarks, "CME CF Cryptocurrency Pricing Products - Constituent
Exchanges List", version 13.7 (24 August 2026). Only exchanges with no
suspension date are listed.

  BTC/USD (BRR, BRTI): Bitstamp, Coinbase, Kraken, Gemini, LMAX Digital,
                       Bullish (since 30 Dec 2024), Crypto.com (since 31 Mar 2025)
  BTC/EUR (BTCEUR_RTI): Bitstamp, Coinbase, Kraken, LMAX Digital

itBit / Paxos was suspended from BRR/BRTI effective 27 July 2026; Bitfinex and
OKCoin were suspended in 2017.
"""

BTC_USD = ["bitstamp", "bullish", "coinbase", "cryptocom", "gemini", "kraken", "lmax"]
BTC_EUR = ["bitstamp", "coinbase", "kraken", "lmax"]


def constituents(include_eur: bool = False) -> dict[str, list[str]]:
    """exchange -> list of quote currencies to stream (base is always BTC)."""
    out = {ex: ["USD"] for ex in BTC_USD}
    if include_eur:
        for ex in BTC_EUR:
            out[ex].append("EUR")
    return out

"""
Pair definition and logical-relationship classification for Polymarket arbitrage.

Polymarket arbitrage is logical, not purely statistical:
  - implication:       P(A) implies P(B) ≥ P(A)
  - mutual_exclusion:  P(A) + P(B) ≤ 1.0
  - correlation_macro: same underlying macro variable

Pairs are identified by keyword overlap in market questions.
"""
from __future__ import annotations

import hashlib
import re
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Literal

# ---------------------------------------------------------------------------
# Keyword sets for market classification
# ---------------------------------------------------------------------------

_CRYPTO_KEYWORDS = frozenset({
    "bitcoin", "btc", "ethereum", "eth", "solana", "sol",
    "crypto", "defi", "nft", "blockchain",
})
_ELECTION_KEYWORDS = frozenset({
    "election", "president", "senate", "congress", "vote",
    "candidate", "democrat", "republican", "party", "win",
    "primary", "ballot",
})
_MACRO_KEYWORDS = frozenset({
    "fed", "rate", "inflation", "gdp", "recession", "dollar",
    "bond", "yield", "treasury", "powell",
})
_GEOPOLITICAL_KEYWORDS = frozenset({
    "war", "israel", "iran", "ukraine", "russia", "china",
    "taiwan", "nato", "sanction", "nuclear", "ceasefire",
})

_IMPLICATION_PAIRS = [
    # (broader event keyword, narrower event keyword)
    ("primary", "election"),
    ("qualify", "win"),
    ("nominee", "president"),
]

_STOPWORDS = frozenset({
    "will", "the", "a", "an", "by", "in", "on", "at", "to", "for",
    "of", "or", "and", "be", "is", "are", "it", "this", "that",
    "from", "with", "not", "no", "yes", "than", "have", "has",
    "hit", "reach", "end", "before", "after", "above", "below",
    "2025", "2026", "2027", "q1", "q2", "q3", "q4",
})


def _tokenize(text: str) -> frozenset[str]:
    tokens = re.split(r"[^a-zA-Z0-9]+", text.lower())
    return frozenset(t for t in tokens if len(t) >= 3 and t not in _STOPWORDS)


def clasificar_mercado(question: str) -> str:
    """Return a coarse topic category for a market question."""
    tokens = _tokenize(question)
    if tokens & _CRYPTO_KEYWORDS:
        return "crypto"
    if tokens & _ELECTION_KEYWORDS:
        return "election"
    if tokens & _GEOPOLITICAL_KEYWORDS:
        return "geopolitical"
    if tokens & _MACRO_KEYWORDS:
        return "macro"
    return "other"


def _jaccard(a: frozenset[str], b: frozenset[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    union = len(a | b)
    return inter / union if union else 0.0


PairType = Literal["implication", "mutual_exclusion", "correlation_macro"]


def inferir_tipo_relacion(
    question_a: str,
    question_b: str,
) -> PairType | None:
    """
    Classify the logical relationship between two market questions.

    Returns None if no clear relationship is detected.
    """
    tokens_a = _tokenize(question_a)
    tokens_b = _tokenize(question_b)

    # Must share at least one meaningful keyword to form a pair
    if not (tokens_a & tokens_b):
        return None

    q_a = question_a.lower()
    q_b = question_b.lower()

    # Mutual exclusion: same outcome domain, different options
    # "X wins" / "Y wins" in the same election or competition.
    # Also handles "Will X win Y?" format (sports championships use "win" not "wins").
    _ME_KW = ("wins", "winner", "elected", "loses")
    mutual_a = any(kw in q_a for kw in _ME_KW) or "win" in tokens_a
    mutual_b = any(kw in q_b for kw in _ME_KW) or "win" in tokens_b
    if mutual_a and mutual_b and (tokens_a & _ELECTION_KEYWORDS or tokens_a & _CRYPTO_KEYWORDS):
        return "mutual_exclusion"

    # Implication: one event is a prerequisite for another
    for broader, narrower in _IMPLICATION_PAIRS:
        if broader in q_a and narrower in q_b:
            return "implication"
        if broader in q_b and narrower in q_a:
            return "implication"

    # Macro / topic correlation: both in same domain, high keyword overlap.
    # "election" is included because sports championship markets (e.g. NHL teams)
    # are classified as election due to the "win" keyword and share enough tokens
    # (stanley, nhl, cup) for meaningful statistical correlation.
    cat_a = clasificar_mercado(question_a)
    cat_b = clasificar_mercado(question_b)
    if cat_a == cat_b and cat_a in ("crypto", "macro", "geopolitical", "election"):
        jaccard = _jaccard(tokens_a, tokens_b)
        if jaccard >= 0.25:
            return "correlation_macro"

    return None


@dataclass
class PairState:
    """
    Mutable state for one tracked arbitrage pair.

    pair_id is a stable hash of the two sorted market_ids.
    """
    pair_id: str
    tipo: PairType
    market_a_id: str
    market_b_id: str
    question_a: str
    question_b: str
    spread_history: deque = field(default_factory=lambda: deque(maxlen=100))
    last_signal_ts: datetime | None = None
    min_signal_interval_s: int = 3600  # 1 h between signals for same pair

    @classmethod
    def make_id(cls, id_a: str, id_b: str) -> str:
        key = "|".join(sorted([id_a, id_b]))
        return hashlib.md5(key.encode()).hexdigest()[:12]

    def can_signal(self) -> bool:
        if self.last_signal_ts is None:
            return True
        elapsed = (datetime.now(timezone.utc) - self.last_signal_ts).total_seconds()
        return elapsed >= self.min_signal_interval_s

    def mark_signaled(self) -> None:
        self.last_signal_ts = datetime.now(timezone.utc)


def calcular_spread(
    tipo: PairType,
    price_a: float,
    price_b: float,
) -> float:
    """
    Compute the mispricing spread for a pair.

    implication:       spread = price_a - price_b  (should be ≤ 0)
    mutual_exclusion:  spread = price_a + price_b - 1.0 (should be ≤ 0)
    correlation_macro: spread = price_a - price_b  (mean-reversion)
    """
    if tipo == "mutual_exclusion":
        return round(price_a + price_b - 1.0, 6)
    return round(price_a - price_b, 6)


def formar_pares_candidatos(
    markets: list[dict],
    max_pairs_per_topic: int = 10,
) -> list[tuple[dict, dict, PairType]]:
    """
    From a list of market dicts (with keys: market_id, question, mid_price),
    form candidate pairs grouped by topic.

    Returns list of (market_a, market_b, pair_type).
    """
    # Group by topic
    topics: dict[str, list[dict]] = {}
    for m in markets:
        cat = clasificar_mercado(m.get("question", ""))
        topics.setdefault(cat, []).append(m)

    pairs: list[tuple[dict, dict, PairType]] = []
    for cat, group in topics.items():
        if cat == "other":
            continue
        count = 0
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                if count >= max_pairs_per_topic:
                    break
                tipo = inferir_tipo_relacion(
                    group[i].get("question", ""),
                    group[j].get("question", ""),
                )
                if tipo is not None:
                    pairs.append((group[i], group[j], tipo))
                    count += 1

    return pairs

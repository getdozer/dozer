"""Meridian Bank hyper-personalized chatbot.

Architecture (see the article the bounty is based on, getdozer.io/blog/llm-chatbot):

    CSV files (customers, transactions, credit cards)
        -> Dozer (LocalStorage source + SQL) builds a unified, real-time
           customer profile and serves it over a REST API
        -> this app queries the Dozer API for the caller's profile
        -> a local FAISS vector store retrieves the credit-card products
           most relevant to the question
        -> LangChain combines profile + products + question into a prompt
        -> an LLM answers, hyper-personalized to that customer

The default LLM is a local, rule-based stand-in (``LocalLLM``) so the
sample runs end-to-end with zero cost and no API key. Swap it for any
LangChain chat model (OpenAI, Ollama, ...) by setting ``LLM_PROVIDER`` —
see ``get_llm()``.
"""

from __future__ import annotations

import json
import math
import os
import re
import sys
from collections import Counter
from typing import Any, Optional

import requests
from langchain_community.vectorstores import FAISS
from langchain_core.embeddings import Embeddings
from langchain_core.language_models.llms import LLM
from langchain_core.prompts import PromptTemplate

DOZER_REST_URL = os.environ.get("DOZER_REST_URL", "http://127.0.0.1:8080")

CARD_DOCUMENTS = [
    (
        "Meridian Voyager",
        "Meridian Voyager is a travel credit card. Annual fee $95. Earns 3x "
        "points on travel, 1x on everything else. APR 19.99%. Credit limit "
        "$10,000. Minimum income $50,000. Best for frequent travellers who "
        "spend a lot on flights and hotels.",
    ),
    (
        "Meridian Cashback Plus",
        "Meridian Cashback Plus is a cashback credit card. No annual fee. "
        "Earns 2 percent cashback on everything. APR 21.99%. Credit limit "
        "$5,000. Minimum income $25,000. Best for everyday spending on "
        "groceries, fuel and shopping.",
    ),
    (
        "Meridian Platinum Elite",
        "Meridian Platinum Elite is a premium credit card. Annual fee $450. "
        "Earns 5x points on travel and dining, 2x on everything else. APR "
        "17.99%. Credit limit $25,000. Minimum income $100,000. Best for "
        "high earners who travel and dine out a lot and want lounge access.",
    ),
    (
        "Meridian Student Start",
        "Meridian Student Start is a student credit card. No annual fee. "
        "Earns 1 percent cashback on everything. APR 23.99%. Credit limit "
        "$1,500. No minimum income. Best for students and first-time card "
        "holders building credit.",
    ),
]


# ---------------------------------------------------------------------------
# Dozer REST client
# ---------------------------------------------------------------------------
class DozerClient:
    """Minimal client for the Dozer REST API (v0.3.0).

    Dozer serves every source table and every SQL output as an endpoint,
    e.g. ``GET /customers``, ``GET /customer_profile``. A plain GET returns
    all rows. Filtering is done with ``POST /<endpoint>/query`` and a JSON
    body such as ``{"$filter": {"customer_id": "C001"}, "$limit": 10}``.
    Responses are JSON lists of row objects whose keys are the column names
    (plus Dozer's internal ``__dozer_record_id`` / ``__dozer_record_version``
    fields, which callers ignore).
    """

    def __init__(self, base_url: str = DOZER_REST_URL) -> None:
        self.base_url = base_url.rstrip("/")

    def query(self, endpoint: str, filter_: Optional[dict[str, Any]] = None,
              limit: int = 100) -> list[dict[str, Any]]:
        """Return rows from ``endpoint``, optionally filtered by exact match.

        ``filter_`` is a mapping of column name to value, e.g.
        ``{"customer_id": "C001"}``. With no filter this is a plain GET
        that returns every row (up to ``limit``).
        """
        body: dict[str, Any] = {}
        if filter_:
            body["$filter"] = filter_
        if limit is not None:
            body["$limit"] = limit
        resp = requests.post(f"{self.base_url}/{endpoint}/query",
                             json=body, timeout=10)
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            for key in ("records", "data", "result"):
                if isinstance(payload.get(key), list):
                    return payload[key]
            # A single record object.
            return [payload]
        return []

    def get_customer_profile(self, customer_id: str) -> dict[str, Any]:
        rows = self.query(
            "customer_profile", filter_={"customer_id": customer_id})
        if not rows:
            raise ValueError(f"no profile found for customer {customer_id}")
        return rows[0]

    def get_customer_transactions(self, customer_id: str) -> list[dict[str, Any]]:
        return self.query(
            "transactions", filter_={"customer_id": customer_id})

    def get_credit_cards(self) -> list[dict[str, Any]]:
        return self.query("credit_cards")


# ---------------------------------------------------------------------------
# Vector store: credit-card products, searchable by meaning
# ---------------------------------------------------------------------------
class TfidfEmbeddings(Embeddings):
    """Tiny local TF-IDF embeddings.

    No model download, no API call, no cost: the vocabulary and IDF
    weights are built from the card documents themselves, and every text
    is embedded as its (L2-normalized) TF-IDF vector. That makes retrieval
    genuinely semantic for this catalog (a travel question retrieves the
    travel cards) while keeping the sample self-contained. For a larger
    catalog, swap in a real embedding model here.
    """

    def __init__(self, documents: list[str]) -> None:
        self._vocab: dict[str, int] = {}
        self._idf: list[float] = []
        self._build(documents)

    # Generic and domain-generic words carry no signal in this catalog
    # ("credit card" describes every product, "spending" describes all of
    # them) — dropping them keeps retrieval focused on what differs.
    STOPWORDS = frozenset(
        """a an the is are was were be been being on in at to for of and or
        with my i you we it this that which who what when where how why
        should would could can get want best recommend fits me lot often
        out do does did have has had not no yes please tell show give
        credit card meridian spending spend everything else""".split()
    )

    @staticmethod
    def _tokens(text: str) -> list[str]:
        return [t for t in re.findall(r"[a-z]+", text.lower())
                if t not in TfidfEmbeddings.STOPWORDS]

    def _build(self, documents: list[str]) -> None:
        doc_freq: Counter[str] = Counter()
        for doc in documents:
            for token in set(self._tokens(doc)):
                doc_freq[token] += 1
        self._vocab = {t: i for i, t in enumerate(sorted(doc_freq))}
        n = len(documents)
        self._idf = [math.log((1 + n) / (1 + doc_freq[t])) + 1.0
                     for t in sorted(doc_freq)]

    def _embed(self, text: str) -> list[float]:
        vec = [0.0] * len(self._vocab)
        for token, count in Counter(self._tokens(text)).items():
            idx = self._vocab.get(token)
            if idx is not None:
                vec[idx] = count * self._idf[idx]
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._embed(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed(text)


def build_card_store() -> FAISS:
    """FAISS in-memory vector store over the card product descriptions."""
    texts = [doc for _, doc in CARD_DOCUMENTS]
    metadatas = [{"card_name": name} for name, _ in CARD_DOCUMENTS]
    return FAISS.from_texts(texts, TfidfEmbeddings(texts),
                            metadatas=metadatas)


# ---------------------------------------------------------------------------
# LLM: local zero-cost default, pluggable for a real model
# ---------------------------------------------------------------------------
class LocalLLM(LLM):
    """Deterministic, rule-based LLM stand-in.

    It reads the customer profile and the retrieved card descriptions out
    of the prompt and composes a personalized answer from them. It makes
    no network call and costs nothing, so the sample runs anywhere. Replace
    it with a real model (see ``get_llm``) for fluent free-form answers.
    """

    @property
    def _llm_type(self) -> str:
        return "local-rule-based"

    def _call(self, prompt: str, stop: Optional[list[str]] = None,
              run_manager: Any = None, **kwargs: Any) -> str:
        profile = _section(prompt, "CUSTOMER PROFILE")
        cards = _section(prompt, "RELEVANT CREDIT CARDS")
        question = _section(prompt, "QUESTION")
        name = _field(profile, "name")
        segment = _field(profile, "segment")
        total = _field(profile, "total_spent")
        count = _field(profile, "transaction_count")
        top = _field(profile, "top_spending_category")
        # Keep the retrieval rank order: the first card in the retrieved
        # section is the best match, so sort by where each name appears
        # in it (iterating CARD_DOCUMENTS would reorder them alphabetically
        # by the catalog and could recommend the wrong card first).
        card_names = sorted(
            (name for name, _ in CARD_DOCUMENTS if name in cards),
            key=lambda name: cards.index(name),
        )
        card_list = ", ".join(card_names) or "our card range"
        first = card_names[0] if card_names else "one of our cards"
        return (
            f"Hi {name or 'there'}! Based on your profile "
            f"(segment: {segment or 'n/a'}, {count or '?'} transactions, "
            f"total spend ${total or '?'}"
            f"{', top spending category: ' + top if top else ''}), "
            f"the cards that fit you best are {card_list}. "
            f"For your question about {question.strip().lower() or 'cards'}, "
            f"I would start with {first}, because it matches how you "
            f"actually spend."
        )


def _section(prompt: str, title: str) -> str:
    match = re.search(rf"{title}:\n(.*?)(?=\n[A-Z ]+:\n|\Z)", prompt, re.S)
    return match.group(1).strip() if match else ""


def _field(section: str, name: str) -> str:
    match = re.search(rf"^{name}: (.*)$", section, re.M)
    return match.group(1).strip() if match else ""


def get_llm() -> LLM:
    """Return the LLM to use.

    Set ``LLM_PROVIDER=openai`` (and ``OPENAI_API_KEY``) to use OpenAI's
    chat model instead of the local stand-in. Any other LangChain chat
    model can be wired in here the same way.
    """
    provider = os.environ.get("LLM_PROVIDER", "local").lower()
    if provider == "openai":
        from langchain_openai import ChatOpenAI

        return ChatOpenAI(model="gpt-4o-mini", temperature=0)
    if provider == "ollama":
        from langchain_ollama import ChatOllama

        return ChatOllama(model=os.environ.get("OLLAMA_MODEL", "llama3.1"))
    return LocalLLM()


# ---------------------------------------------------------------------------
# Chatbot: profile (Dozer) + products (vector store) + LLM (LangChain)
# ---------------------------------------------------------------------------
PROMPT = PromptTemplate(
    input_variables=["profile", "cards", "question"],
    template=(
        "You are the Meridian Bank assistant. Answer the customer's "
        "question using ONLY the profile and card information below, "
        "personalizing the answer to this customer.\n\n"
        "CUSTOMER PROFILE:\n{profile}\n\n"
        "RELEVANT CREDIT CARDS:\n{cards}\n\n"
        "QUESTION:\n{question}\n"
    ),
)


class BankChatbot:
    def __init__(self, dozer: DozerClient, llm: Optional[LLM] = None) -> None:
        self.dozer = dozer
        self.llm = llm or get_llm()
        self.card_store = build_card_store()

    def _profile_text(self, profile: dict[str, Any]) -> str:
        return "\n".join(f"{k}: {v}" for k, v in profile.items())

    def answer(self, customer_id: str, question: str) -> str:
        profile = self.dozer.get_customer_profile(customer_id)
        transactions = self.dozer.get_customer_transactions(customer_id)
        top_category = _top_category(transactions)
        profile_text = self._profile_text(profile)
        if top_category:
            profile_text += f"\ntop_spending_category: {top_category}"
        docs = self.card_store.similarity_search(question, k=2)
        cards_text = "\n".join(
            f"- {d.metadata.get('card_name', '')}: {d.page_content}"
            for d in docs
        )
        prompt = PROMPT.format(
            profile=profile_text, cards=cards_text, question=question)
        return self.llm.invoke(prompt)


def _top_category(transactions: list[dict[str, Any]]) -> str:
    totals: dict[str, float] = {}
    for row in transactions:
        cat = str(row.get("category", ""))
        try:
            totals[cat] = totals.get(cat, 0.0) + float(row.get("amount", 0))
        except (TypeError, ValueError):
            continue
    return max(totals, key=totals.get) if totals else ""


# ---------------------------------------------------------------------------
# Demo / interactive entry points
# ---------------------------------------------------------------------------
DEMO_QUESTIONS = [
    ("C001", "Which credit card should I get for my travel spending?"),
    ("C002", "I want a card with no annual fee for everyday shopping. What do you recommend?"),
    ("C004", "I travel a lot and dine out often. Which premium card fits me?"),
]


def demo(bot: BankChatbot) -> None:
    for customer_id, question in DEMO_QUESTIONS:
        print(f"\n--- customer {customer_id} ---")
        print(f"Q: {question}")
        try:
            print(f"A: {bot.answer(customer_id, question)}")
        except Exception as exc:  # noqa: BLE001 - demo should keep going
            print(f"(error: {exc})")


def repl(bot: BankChatbot) -> None:
    print("Meridian Bank chatbot. Type '<customer_id> | <question>' or 'quit'.")
    print("Example: C001 | Which credit card should I get for travel?")
    while True:
        try:
            line = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if line.lower() in ("quit", "exit"):
            break
        if "|" not in line:
            print("Use the format: <customer_id> | <question>")
            continue
        customer_id, question = (part.strip() for part in line.split("|", 1))
        try:
            print(bot.answer(customer_id, question))
        except Exception as exc:  # noqa: BLE001
            print(f"(error: {exc})")


def main(argv: list[str]) -> int:
    bot = BankChatbot(DozerClient())
    if "--interactive" in argv:
        repl(bot)
    else:
        demo(bot)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

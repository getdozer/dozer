"""Hyper-personalized credit card advisor combining Dozer APIs, vector search, and LangChain."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import urllib.error
import urllib.request
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

TOKEN_PATTERN = re.compile(r"[a-z0-9_]+")
SAMPLE_DIR = Path(__file__).resolve().parent


@dataclass(frozen=True)
class UnifiedCustomerProfile:
    """Unified customer profile joined from customer and transaction datasets."""

    customer_id: str
    full_name: str
    segment: str
    credit_score: int
    annual_income_usd: float
    preferred_reward: str
    tx_count: int
    total_spend_usd: float
    travel_spend_usd: float
    dining_spend_usd: float
    grocery_spend_usd: float

    @property
    def top_spend_category(self) -> str:
        """Return the category with the highest recorded spend."""
        categories = {
            "travel": self.travel_spend_usd,
            "dining": self.dining_spend_usd,
            "grocery": self.grocery_spend_usd,
        }
        return max(sorted(categories), key=lambda key: categories[key])

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "UnifiedCustomerProfile":
        """Normalize a Dozer REST record or CSV aggregate row."""
        return cls(
            customer_id=str(record["customer_id"]),
            full_name=str(record["full_name"]),
            segment=str(record["segment"]),
            credit_score=int(record["credit_score"]),
            annual_income_usd=float(record["annual_income_usd"]),
            preferred_reward=str(record["preferred_reward"]),
            tx_count=int(record.get("tx_count", 0)),
            total_spend_usd=round(float(record.get("total_spend_usd", 0.0)), 2),
            travel_spend_usd=round(float(record.get("travel_spend_usd", 0.0)), 2),
            dining_spend_usd=round(float(record.get("dining_spend_usd", 0.0)), 2),
            grocery_spend_usd=round(float(record.get("grocery_spend_usd", 0.0)), 2),
        )


@dataclass(frozen=True)
class RetrievedCard:
    """Credit card product paired with its vector similarity score."""

    product: Dict[str, Any]
    similarity_score: float


class DozerProfileClient:
    """Client for Dozer's materialized REST API endpoints."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        timeout_s: float = 5.0,
        opener: Any = urllib.request.urlopen,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s
        self.opener = opener

    def get_customer_spend_summary(self, customer_id: str) -> UnifiedCustomerProfile:
        """Query the Dozer /customer_spend_summary endpoint for one customer."""
        url = f"{self.base_url}/customer_spend_summary/query"
        payload = json.dumps({"$filter": {"customer_id": customer_id}}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        try:
            with self.opener(req, timeout=self.timeout_s) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            raise RuntimeError(f"Dozer API returned HTTP {exc.code} for {url}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Could not reach Dozer API at {url}: {exc.reason}") from exc

        parsed = json.loads(raw)
        records = parsed if isinstance(parsed, list) else parsed.get("records", parsed.get("data", []))
        if not records:
            raise KeyError(f"Customer {customer_id!r} not found in Dozer endpoint")
        return UnifiedCustomerProfile.from_record(records[0])


class LocalDozerSimulator:
    """Evaluates the dozer-config.yaml SQL join locally from CSV files for offline runs."""

    def __init__(self, data_dir: Path | str = SAMPLE_DIR / "data") -> None:
        self.data_dir = Path(data_dir)

    def _read_csv_dir(self, subdir: str) -> List[Dict[str, str]]:
        folder = self.data_dir / subdir
        rows: List[Dict[str, str]] = []
        for csv_path in sorted(folder.glob("*.csv")):
            with csv_path.open("r", encoding="utf-8", newline="") as handle:
                rows.extend(csv.DictReader(handle))
        return rows

    def get_customer_spend_summary(self, customer_id: str) -> UnifiedCustomerProfile:
        """Mirror the Dozer SQL join across customers and transactions CSV tables."""
        customers = {row["customer_id"]: row for row in self._read_csv_dir("customers")}
        if customer_id not in customers:
            raise KeyError(f"Customer {customer_id!r} not found in {self.data_dir / 'customers'}")

        cust = customers[customer_id]
        txs = [row for row in self._read_csv_dir("transactions") if row["customer_id"] == customer_id]
        total_spend = sum(float(tx["amount_usd"]) for tx in txs)
        travel_spend = sum(float(tx["amount_usd"]) for tx in txs if tx["category"] == "travel")
        dining_spend = sum(float(tx["amount_usd"]) for tx in txs if tx["category"] == "dining")
        grocery_spend = sum(float(tx["amount_usd"]) for tx in txs if tx["category"] == "grocery")

        return UnifiedCustomerProfile.from_record(
            {
                **cust,
                "tx_count": len(txs),
                "total_spend_usd": round(total_spend, 2),
                "travel_spend_usd": round(travel_spend, 2),
                "dining_spend_usd": round(dining_spend, 2),
                "grocery_spend_usd": round(grocery_spend, 2),
            }
        )


def _tokenize(text: str) -> List[str]:
    return TOKEN_PATTERN.findall(text.lower())


def _product_to_document(product: Dict[str, Any]) -> str:
    categories = " ".join(product.get("top_categories", []))
    return (
        f"{product['name']} {product['reward_type']} {categories} "
        f"{product.get('earn_rates', '')} {product.get('highlights', '')} "
        f"{product.get('summary', '')}"
    )


class SimpleTfidfVectorStore:
    """Zero-dependency in-memory vector store using TF-IDF cosine similarity."""

    def __init__(self, products: Sequence[Dict[str, Any]]) -> None:
        self.products = list(products)
        self._doc_tokens = [_tokenize(_product_to_document(p)) for p in self.products]
        self._idf = self._compute_idf(self._doc_tokens)
        self._doc_vectors = [self._embed(tokens) for tokens in self._doc_tokens]

    @staticmethod
    def _compute_idf(docs: Sequence[List[str]]) -> Dict[str, float]:
        n_docs = len(docs)
        df: Counter[str] = Counter()
        for tokens in docs:
            for term in set(tokens):
                df[term] += 1
        return {term: math.log((1 + n_docs) / (1 + count)) + 1.0 for term, count in df.items()}

    def _embed(self, tokens: Sequence[str]) -> Dict[str, float]:
        if not tokens:
            return {}
        tf = Counter(tokens)
        length = float(len(tokens))
        vec = {term: (count / length) * self._idf.get(term, 1.0) for term, count in tf.items()}
        norm = math.sqrt(sum(val * val for val in vec.values()))
        if norm == 0.0:
            return {}
        return {term: val / norm for term, val in vec.items()}

    @staticmethod
    def _cosine(vec_a: Dict[str, float], vec_b: Dict[str, float]) -> float:
        if len(vec_a) > len(vec_b):
            vec_a, vec_b = vec_b, vec_a
        return sum(val * vec_b.get(term, 0.0) for term, val in vec_a.items())

    def similarity_search(
        self,
        query: str,
        k: int = 3,
        min_credit_score: Optional[int] = None,
        annual_income_usd: Optional[float] = None,
    ) -> List[RetrievedCard]:
        """Return top-k eligible credit cards ranked by vector similarity."""
        query_vec = self._embed(_tokenize(query))
        scored: List[Tuple[float, Dict[str, Any]]] = []
        for product, doc_vec in zip(self.products, self._doc_vectors):
            if min_credit_score is not None and min_credit_score < int(product["min_credit_score"]):
                continue
            if annual_income_usd is not None and annual_income_usd < float(product["min_income_usd"]):
                continue
            score = round(self._cosine(query_vec, doc_vec), 6)
            scored.append((score, product))

        scored.sort(key=lambda item: (-item[0], item[1]["annual_fee_usd"], item[1]["id"]))
        return [RetrievedCard(product=prod, similarity_score=score) for score, prod in scored[:k]]


def build_personalization_prompt(
    profile: UnifiedCustomerProfile,
    candidates: Sequence[RetrievedCard],
    user_query: str,
) -> str:
    """Format unified Dozer customer state and retrieved card specs into an LLM prompt."""
    card_lines = []
    for idx, item in enumerate(candidates, start=1):
        card = item.product
        card_lines.append(
            f"{idx}. {card['name']} (fee=${card['annual_fee_usd']}, "
            f"min_score={card['min_credit_score']}, match={item.similarity_score:.3f}): "
            f"{card['earn_rates']}. {card['highlights']}"
        )
    cards_block = "\n".join(card_lines) if card_lines else "No eligible products matched."

    return (
        "You are a banking credit card specialist. Use only the verified Dozer customer "
        "profile and eligible card catalog below.\n\n"
        f"Customer Profile (from Dozer /customer_spend_summary):\n"
        f"- Customer: {profile.full_name} ({profile.customer_id}), segment={profile.segment}\n"
        f"- Credit score: {profile.credit_score}, annual income: ${profile.annual_income_usd:,.0f}\n"
        f"- Preferred reward: {profile.preferred_reward}\n"
        f"- Observed spend across {profile.tx_count} transactions: ${profile.total_spend_usd:,.2f} "
        f"(travel=${profile.travel_spend_usd:,.2f}, dining=${profile.dining_spend_usd:,.2f}, "
        f"grocery=${profile.grocery_spend_usd:,.2f}; top={profile.top_spend_category})\n\n"
        f"Eligible Credit Card Products (from Vector DB):\n{cards_block}\n\n"
        f"User Question: {user_query}\n"
        "Respond with a concise recommendation citing the customer's top spend category, "
        "the single best matching card, and why it fits their eligibility."
    )


def _try_langchain_chat(prompt: str, model: str) -> Optional[str]:
    """Run the prompt through LangChain + ChatOpenAI if installed and OPENAI_API_KEY is set."""
    if not os.environ.get("OPENAI_API_KEY"):
        return None
    try:
        from langchain_core.output_parsers import StrOutputParser
        from langchain_core.prompts import ChatPromptTemplate
        from langchain_openai import ChatOpenAI
    except ImportError:
        return None

    chain = (
        ChatPromptTemplate.from_messages([("human", "{prompt}")])
        | ChatOpenAI(model=model, temperature=0)
        | StrOutputParser()
    )
    return chain.invoke({"prompt": prompt})


def _offline_grounded_response(
    profile: UnifiedCustomerProfile,
    candidates: Sequence[RetrievedCard],
) -> str:
    """Deterministic grounded recommendation used when running without an LLM API key."""
    if not candidates:
        return (
            f"Hi {profile.full_name}, no credit card in the catalog matched your current "
            f"credit score ({profile.credit_score}) and income (${profile.annual_income_usd:,.0f})."
        )
    top = candidates[0].product
    return (
        f"Hi {profile.full_name}, based on your {profile.tx_count} recent transactions "
        f"totaling ${profile.total_spend_usd:,.2f} (highest category: {profile.top_spend_category}) "
        f"and your {profile.preferred_reward} preference, the strongest match is {top['name']} "
        f"(${top['annual_fee_usd']} annual fee). Earn structure: {top['earn_rates']}. "
        f"Eligibility verified: credit score {profile.credit_score} >= {top['min_credit_score']} "
        f"and income ${profile.annual_income_usd:,.0f} >= ${top['min_income_usd']:,.0f}."
    )


class CreditCardAdvisor:
    """End-to-end RAG advisor orchestrating Dozer context, vector retrieval, and LangChain."""

    def __init__(
        self,
        profile_source: Any,
        vector_store: SimpleTfidfVectorStore,
        llm_model: str = "gpt-4o-mini",
    ) -> None:
        self.profile_source = profile_source
        self.vector_store = vector_store
        self.llm_model = llm_model

    def answer(self, customer_id: str, query: str, top_k: int = 3, offline: bool = False) -> Dict[str, Any]:
        """Fetch unified customer state from Dozer, retrieve cards, and generate an answer."""
        profile = self.profile_source.get_customer_spend_summary(customer_id)
        enriched_query = (
            f"{query} {profile.top_spend_category} {profile.top_spend_category} {profile.preferred_reward}"
        )
        candidates = self.vector_store.similarity_search(
            enriched_query,
            k=top_k,
            min_credit_score=profile.credit_score,
            annual_income_usd=profile.annual_income_usd,
        )
        prompt = build_personalization_prompt(profile, candidates, query)

        llm_mode = "offline_grounded"
        response_text: Optional[str] = None
        if not offline:
            response_text = _try_langchain_chat(prompt, model=self.llm_model)
            if response_text is not None:
                llm_mode = f"langchain:{self.llm_model}"
        if response_text is None:
            response_text = _offline_grounded_response(profile, candidates)

        return {
            "customer_profile": {
                **asdict(profile),
                "top_spend_category": profile.top_spend_category,
            },
            "recommended_cards": [
                {
                    "id": item.product["id"],
                    "name": item.product["name"],
                    "annual_fee_usd": item.product["annual_fee_usd"],
                    "similarity_score": item.similarity_score,
                }
                for item in candidates
            ],
            "llm_mode": llm_mode,
            "prompt": prompt,
            "answer": response_text,
        }


def load_products(catalog_path: Path | str = SAMPLE_DIR / "credit_card_products.json") -> List[Dict[str, Any]]:
    """Load the credit card catalog JSON file."""
    with Path(catalog_path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Dozer + Vector DB + LangChain credit card chatbot")
    parser.add_argument("--customer-id", required=True, help="Customer ID (e.g. C1001)")
    parser.add_argument("--query", required=True, help="Customer question about credit cards")
    parser.add_argument("--dozer-url", default="http://127.0.0.1:8080", help="Dozer REST API base URL")
    parser.add_argument("--offline", action="store_true", help="Use local CSV simulator and offline advisor")
    parser.add_argument("--top-k", type=int, default=3, help="Number of vector candidates to retrieve")
    args = parser.parse_args(argv)

    products = load_products()
    vector_store = SimpleTfidfVectorStore(products)
    source = LocalDozerSimulator() if args.offline else DozerProfileClient(base_url=args.dozer_url)
    advisor = CreditCardAdvisor(profile_source=source, vector_store=vector_store)
    result = advisor.answer(customer_id=args.customer_id, query=args.query, top_k=args.top_k, offline=args.offline)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

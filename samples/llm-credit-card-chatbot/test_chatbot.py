"""Unit and integration tests for the Dozer + Vector DB + LangChain credit card sample."""

from __future__ import annotations

import csv
import io
import json
import shutil
import tempfile
import unittest
import urllib.error
from contextlib import redirect_stdout
from pathlib import Path

import yaml

from chatbot import (
    SAMPLE_DIR,
    CreditCardAdvisor,
    DozerProfileClient,
    LocalDozerSimulator,
    SimpleTfidfVectorStore,
    load_products,
    main,
)


class _DozerTagLoader(yaml.SafeLoader):
    """SafeLoader subclass accepting Dozer YAML tags such as !LocalStorage, !Table, and !CSV."""


def _construct_tagged_mapping(loader: yaml.Loader, tag_suffix: str, node: yaml.Node):
    value = loader.construct_mapping(node, deep=True)
    value["_tag"] = tag_suffix
    return value


_DozerTagLoader.add_multi_constructor("!", _construct_tagged_mapping)


class TestCreditCardChatbotSample(unittest.TestCase):
    """Verify Dozer config, REST client, vector retrieval, eligibility, and CLI flow."""

    def setUp(self) -> None:
        self.products = load_products(SAMPLE_DIR / "credit_card_products.json")
        self.vector_store = SimpleTfidfVectorStore(self.products)
        self.simulator = LocalDozerSimulator(SAMPLE_DIR / "data")
        self.advisor = CreditCardAdvisor(profile_source=self.simulator, vector_store=self.vector_store)

    def test_dozer_config_defines_multi_source_sql_join_and_endpoints(self) -> None:
        config_text = (SAMPLE_DIR / "dozer-config.yaml").read_text(encoding="utf-8")
        config = yaml.load(config_text, Loader=_DozerTagLoader)

        self.assertEqual(config["app_name"], "llm-credit-card-chatbot")
        self.assertEqual(config["version"], 1)
        source_names = [s["name"] for s in config["sources"]]
        self.assertEqual(source_names, ["customers", "transactions"])
        self.assertIn("INTO customer_spend_summary", config["sql"])
        self.assertIn("JOIN transactions t ON c.customer_id = t.customer_id", config["sql"])
        endpoint_paths = [e["path"] for e in config["endpoints"]]
        self.assertEqual(endpoint_paths, ["/customer_spend_summary", "/customer_profiles"])

    def test_local_dozer_simulator_joins_customer_and_transaction_csvs(self) -> None:
        profile = self.simulator.get_customer_spend_summary("C1001")
        self.assertEqual(profile.full_name, "Elena Rostova")
        self.assertEqual(profile.tx_count, 3)
        self.assertAlmostEqual(profile.total_spend_usd, 1215.50)
        self.assertAlmostEqual(profile.travel_spend_usd, 1100.50)
        self.assertEqual(profile.top_spend_category, "travel")

        with self.assertRaises(KeyError):
            self.simulator.get_customer_spend_summary("UNKNOWN_999")

    def test_dozer_rest_client_queries_http_endpoint(self) -> None:
        expected_record = {
            "customer_id": "C1003",
            "full_name": "Priya Nair",
            "segment": "premium_dining",
            "credit_score": 790,
            "annual_income_usd": 162000,
            "preferred_reward": "points",
            "tx_count": 3,
            "total_spend_usd": 638.50,
            "travel_spend_usd": 340.00,
            "dining_spend_usd": 298.50,
            "grocery_spend_usd": 0.0,
        }
        captured_requests = []

        class _FakeResponse:
            def __init__(self, payload: object) -> None:
                self._raw = json.dumps(payload).encode("utf-8")

            def read(self) -> bytes:
                return self._raw

            def __enter__(self) -> "_FakeResponse":
                return self

            def __exit__(self, exc_type, exc, tb) -> None:
                return None

        def _fake_opener(req, timeout: float = 5.0):
            body = json.loads(req.data.decode("utf-8"))
            captured_requests.append((req.full_url, req.get_method(), body, timeout))
            cid = body.get("$filter", {}).get("customer_id")
            if cid == "ERR500":
                raise urllib.error.HTTPError(req.full_url, 500, "Server Error", {}, None)
            return _FakeResponse([expected_record] if cid == "C1003" else [])

        client = DozerProfileClient(base_url="http://127.0.0.1:8080/", opener=_fake_opener)
        profile = client.get_customer_spend_summary("C1003")
        self.assertEqual(profile.full_name, "Priya Nair")
        self.assertAlmostEqual(profile.total_spend_usd, 638.50)
        self.assertEqual(
            captured_requests,
            [
                (
                    "http://127.0.0.1:8080/customer_spend_summary/query",
                    "POST",
                    {"$filter": {"customer_id": "C1003"}},
                    5.0,
                )
            ],
        )
        with self.assertRaises(KeyError):
            client.get_customer_spend_summary("C9999")
        with self.assertRaises(RuntimeError):
            client.get_customer_spend_summary("ERR500")

    def test_vector_store_ranks_domain_matches_and_enforces_eligibility(self) -> None:
        travel_hits = self.vector_store.similarity_search(
            "frequent travel flights hotels miles", k=2, min_credit_score=775, annual_income_usd=135000
        )
        self.assertTrue(travel_hits)
        self.assertEqual(travel_hits[0].product["id"], "horizon-miles-sapphire")

        starter_hits = self.vector_store.similarity_search(
            "airport lounge luxury travel", k=5, min_credit_score=635, annual_income_usd=28000
        )
        returned_ids = [hit.product["id"] for hit in starter_hits]
        self.assertEqual(returned_ids, ["zero-fee-builder"])

    def test_advisor_hyper_personalizes_context_and_updates_when_csv_changes(self) -> None:
        result = self.advisor.answer(
            customer_id="C1002",
            query="Which card should I pick for my weekly spending?",
            offline=True,
        )
        self.assertEqual(result["recommended_cards"][0]["id"], "everyday-cashback-plus")
        self.assertIn("grocery", result["answer"])
        self.assertIn("Everyday Cashback Plus", result["answer"])

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_data = Path(tmpdir) / "data"
            shutil.copytree(SAMPLE_DIR / "data", tmp_data)
            tx_file = tmp_data / "transactions" / "transactions.csv"
            with tx_file.open("a", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(["T999", "C1005", "travel", "Air France", "2200.00", "2026-11-25"])

            updated_advisor = CreditCardAdvisor(
                profile_source=LocalDozerSimulator(tmp_data),
                vector_store=self.vector_store,
            )
            updated = updated_advisor.answer(
                customer_id="C1005",
                query="What card fits my latest purchases?",
                offline=True,
            )
            self.assertEqual(updated["customer_profile"]["top_spend_category"], "travel")
            self.assertEqual(updated["recommended_cards"][0]["id"], "horizon-miles-sapphire")

    def test_cli_offline_outputs_valid_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(
                [
                    "--customer-id",
                    "C1006",
                    "--query",
                    "Best card for international flights and airport lounges?",
                    "--offline",
                ]
            )
        self.assertEqual(rc, 0)
        output = json.loads(buf.getvalue())
        self.assertEqual(output["customer_profile"]["customer_id"], "C1006")
        self.assertEqual(output["recommended_cards"][0]["id"], "executive-lounge-reserve")
        self.assertEqual(output["llm_mode"], "offline_grounded")


if __name__ == "__main__":
    unittest.main()

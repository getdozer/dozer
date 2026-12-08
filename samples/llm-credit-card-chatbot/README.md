# Dozer + Vector DB + LangChain Credit Card Advisor

This sample implements a hyper-personalized banking credit card advisor built with Dozer, vector similarity search, and LangChain.

Dozer ingests customer profile records and transaction events from two local CSV datasets, joins and aggregates them in real time via SQL (`customer_spend_summary`), and exposes REST endpoints that feed live customer context into a LangChain recommendation pipeline alongside vector-retrieved credit card products.

## Architecture

1. **Multi-dataset ingestion (`dozer-config.yaml`)**: Reads `data/customers/customers.csv` and `data/transactions/transactions.csv` through `!LocalStorage` CSV tables.
2. **Real-time SQL join (`customer_spend_summary`)**: Computes per-customer transaction count, total spend, and category spend (`travel`, `dining`, `grocery`) and publishes `/customer_spend_summary` and `/customer_profiles`.
3. **Vector retrieval (`SimpleTfidfVectorStore`)**: Indexes `credit_card_products.json` and filters/ranks products against credit score and income eligibility thresholds.
4. **LangChain context injection (`chatbot.py`)**: Combines the Dozer customer profile with retrieved credit card specs into a grounded prompt for `ChatOpenAI` (when `OPENAI_API_KEY` and `langchain-openai` are present) or runs deterministically via `--offline`.

## Files

- `dozer-config.yaml`: Dozer configuration with two CSV sources, SQL aggregation, and two REST endpoints.
- `data/customers/customers.csv`: Synthetic banking customer profiles.
- `data/transactions/transactions.csv`: Synthetic cardholder transactions across travel, dining, grocery, and transit.
- `credit_card_products.json`: Credit card product catalog with eligibility rules and reward rates.
- `chatbot.py`: Dozer REST API client, local CSV simulator, TF-IDF vector store, LangChain wrapper, and CLI.
- `test_chatbot.py`: Automated `unittest` suite covering config parsing, SQL aggregation, live HTTP mocking, vector ranking, eligibility filtering, and CSV updates.

## Quick Start

### 1. Run locally in offline mode (no external keys required)

```bash
python3 chatbot.py \
  --customer-id C1001 \
  --query "Which travel card fits my recent spending?" \
  --offline
```

### 2. Run with a live Dozer instance and LangChain

Start Dozer from this directory:

```bash
dozer -c dozer-config.yaml
```

Install Python dependencies and query the live Dozer REST API (`http://127.0.0.1:8080`):

```bash
pip install -r requirements.txt
export OPENAI_API_KEY=your_key_here
python3 chatbot.py \
  --customer-id C1006 \
  --query "Best card for international flights and airport lounges?"
```

### 3. Run the test suite

```bash
python3 -m unittest test_chatbot.py -v
```

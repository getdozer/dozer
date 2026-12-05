# Dozer + LLM + Vector Database + LangChain Sample

This sample demonstrates how to use Dozer alongside an LLM, vector database, and LangChain to implement a hyper-personalized credit card chatbot for a hypothetical bank, as described in the [Dozer LLM Chatbot Blog Post](https://getdozer.io/blog/llm-chatbot).

## Overview

- **Dozer**: Sources data from multiple datasets (customer profiles and credit card transactions via PostgreSQL) and provides real-time APIs.
- **LangChain**: Integrates with Dozer's APIs to retrieve customer context and transaction histories.
- **Vector Database / LLM**: Combines unified customer profiles with LLM completions to offer personalized product recommendations.

## Configuration

See `config.yaml` for setting up Dozer connections to customer datasets.

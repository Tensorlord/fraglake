# Documentation

A map of the documentation. If you have ten minutes: read the [root README](../README.md), then [architecture](architecture.md), then the component page for the area you care about.

## Start here

| Page | What it covers |
|---|---|
| [Architecture](architecture.md) | End-to-end data flow, layer responsibilities, storage, orchestration, deployment topology and the key design decisions with their trade-offs |
| [Data model](data-model.md) | Entities, grains and keys across bronze, silver and gold; the invariants that follow from them |

## Components

Each component page tells the story and the reasoning; each README is the module entry point (layout, commands, status).

| Area | Narrative | Component READMEs |
|---|---|---|
| Ingestion: demo to bronze, HLTV metadata, identity resolution | [Ingestion](components/ingestion.md) | [`parser/`](../parser/README.md) (Go parser), [`pipeline/`](../pipeline/README.md) (Airflow) |
| Lakehouse: bronze, silver, gold | [Data lakehouse](components/data-lakehouse.md) | [`silver/`](../silver/README.md), [`gold/`](../gold/README.md), [`dashboards/`](../dashboards/README.md), [`common/`](../common/README.md) |
| AI: analytics agent | [Analytics agent](components/analytics-agent.md) | [`agent/`](../agent/README.md) |
| Machine learning | [Machine learning](components/machine-learning.md) | [`ml/`](../ml/README.md), [`map_prediction_model/`](../ml/map_prediction_model/README.md), [`match_winner_model/`](../ml/match_winner_model) and [`match_predictions_api/`](../ml/match_predictions_api) (no README of their own; see the [match winner section](components/machine-learning.md#match-winner-model)) |

## Working with the repository

| Page | What it covers |
|---|---|
| [Development guide](development.md) | Prerequisites, configuration contract, per-component setup, run and test commands, repository conventions |
| [CI/CD](ci-cd.md) | The 16 GitHub Actions workflows, quality gates, release flows, known gaps |
| [Deployment](deployment.md) | Deployment shape, resource discipline, what you need to run your own instance, demo ingestion on the host |
| [Engineering process](engineering-process.md) | How the project is built with AI coding agents: specs, plans, waves, review, testing philosophy, guardrails |
| [Contributing](../CONTRIBUTING.md) | What a change needs before it is merged: no secrets or personal data, commit identity, tests, pull request rules; agent rules in [`AGENTS.md`](../AGENTS.md) |

## Reading paths

- **"What does this do?"** [Root README](../README.md), then [architecture](architecture.md).
- **"Show me the data engineering."** [Ingestion](components/ingestion.md), [data lakehouse](components/data-lakehouse.md), [data model](data-model.md).
- **"Show me the ML."** [Machine learning](components/machine-learning.md), including the leakage-prevention and results sections.
- **"Show me the LLM work."** [Analytics agent](components/analytics-agent.md), then [`agent/README.md`](../agent/README.md).
- **"How was it built and checked?"** [Engineering process](engineering-process.md), [CI/CD](ci-cd.md).
- **"Can I run it?"** [Development guide](development.md), then [deployment](deployment.md).

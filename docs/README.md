# Project Documentation Index

This directory contains the complete technical documentation, architecture specifications, implementation roadmap, architecture decision records, and frontend design specifications for DockSure.

---

## 📑 Table of Contents

| Document | Description | Target Audience |
|---|---|---|
| **[adr_001_serverless_migration.md](adr_001_serverless_migration.md)** | **Architecture Decision Record (ADR):** Justifies the transition from the legacy Lakehouse cluster (Kafka/Flink/Iceberg) to the serverless event-driven stack (Lambda/S3/DynamoDB). | Professors & Evaluators |
| **[technical_spec.md](technical_spec.md)** | **Technical Specification:** Architecture, AWS services and cost, data contracts, DynamoDB design, API endpoints and model features. | Developers / Engineering Team |
| **[ui_ux_improvements.md](ui_ux_improvements.md)** | **UI/UX Audit & Product Evolution:** Analysis of departure vs. arrival workflows, dynamic ETA horizons, and navigation handoff. | Product / Frontend Engineers |
| **[roadmap.md](roadmap.md)** | **Implementation Roadmap & Work Breakdown:** Delivery phases and the 3 work areas. | Project Management & Team |
| **[model_training.md](model_training.md)** | **Model Training:** Retraining commands, reproducing the published model, deploying a retrained model. | Developers / Engineering Team |
| **[code_track.md](code_track.md)** | **Code Track & Component Deep Dive:** Detailed file-by-file technical documentation of the ingestion, processor, features, and model CLI. | Technical Evaluation |
| **[legacy_architecture.md](legacy_architecture.md)** | **Legacy Architecture Reference:** Full technical documentation of the initial Flink/Kafka/Iceberg prototype (v1.0). | Reference & Data Lineage |

---

*Note: For the root-level project overview and local development quickstart, see the main [README.md](../README.md).*

# Project Documentation Index

This directory contains the complete technical documentation, architecture specifications, implementation roadmap, architecture decision records, and frontend design specifications for DockSure.

---

## 📑 Table of Contents

| Document | Description | Target Audience |
|---|---|---|
| **[adr_001_serverless_migration.md](adr_001_serverless_migration.md)** | **Architecture Decision Record (ADR)** justifying the transition from the legacy Lakehouse cluster (Kafka/Flink/Iceberg) to the 100% Free-Tier Serverless streaming stack (SQS/Lambda/DynamoDB). | Professors & Evaluators |
| **[technical_spec.md](technical_spec.md)** | **Technical Specifications (Cahier des Charges)** covering data contracts, SQS message schemas, DynamoDB data modeling, and API endpoints. | Developers / Engineering Team |
| **[ui_ux_improvements.md](ui_ux_improvements.md)** | **UI/UX Audit & Product Specification:** Comprehensive analysis of interface flaws, 2-phase departure/arrival workflow, dynamic ETA prediction horizon, and third-party GPS export. | Product / Frontend Engineers |
| **[roadmap.md](roadmap.md)** | **Implementation Roadmap & Work Breakdown** detailing the 5 delivery phases and the balanced 3-member role allocation. | Project Management & Team |
| **[legacy_architecture.md](legacy_architecture.md)** | **Legacy Architecture Documentation** describing the original Flink + Iceberg + Kafka prototype (v1.0). | Reference & Data Lineage |

---

*Note: For the root-level project overview and local development quickstart, see the main [README.md](../README.md).*

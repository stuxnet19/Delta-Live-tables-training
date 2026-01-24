# 📘 Metadata-Driven Data Quality Pipeline (DLT)

Ce projet implémente un pipeline de qualité de données **géré par les métadonnées** sur Databricks Delta Live Tables (DLT).

L'objectif est de découpler la **logique technique** (Code Python) des **règles métier** (Fichiers YAML). Cela permet d'ajouter de nouvelles sources ou de nouvelles règles de gestion sans modifier le code du pipeline, assurant une maintenabilité et une scalabilité maximales.

---

## 🏗 Architecture & Flux de Données

Le pipeline suit une logique stricte de **Standardisation -> Contrôle -> Correction -> Validation**.

```mermaid
graph TD
    subgraph "1. INGESTION & STD"
        A[Sources Brutes] -->|std.yaml| B(Standardisation)
        B --> C{Pivot / Union}
    end

    subgraph "2. PHASE 1 (Soft Fix)"
        C --> D[Check V1]
        D -->|Si KO| E[Remediation V1]
        E -->|Si OK| F[Donnée inchangée]
    end

    subgraph "3. PHASE 2 (Hard Fix)"
        F & E --> G[Check V2]
        G -->|Si KO + Éligible| H[Remediation V2]
    end

    subgraph "4. GATE FINALE"
        H --> I[Check Final]
        I -->|Valid| J[(SILVER CLEAN)]
        I -->|Invalid| K[(QUARANTAINE)]
    end
# Big Data Analytics – Coursework 2

## 1. Project Overview

This repository contains the implementation of Coursework 2 for the **Big Data Analytics (6DATA006W.1)** module at the University of Westminster.

The project develops a data engineering and analytics pipeline for warehouse IoT operational data, covering lakehouse architecture, data processing, streaming, analytical serving and machine learning operations.

**Allocated Track:** EVEN – Warehouse IoT
**Student ID Terminal Digit (D0):** 4

## 2. Dataset Information and Provenance
(Get-Item README.md).Length
The project uses the following publicly available Kaggle dataset:

- **Dataset:** Warehouse IoT Multi-Source Operations Data
- **Publisher:** colabsss
- **Source:** https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data
- **Original filename:** `warehouse_iot_dataset.csv`
- **Original records:** 2,500
- **Original attributes:** 18
- **Access date:** 27 December 2026 (approximate; to be confirmed)
- **Licence:** CC0 Public Domain (subject to verification against the dataset's Kaggle licence information).

The original dataset is retained in `data/raw/warehouse_iot_dataset.csv`. Derived datasets and synthetic records generated during processing are documented separately in the relevant phase implementation.

## 3. Technology Stack

- Python
- Apache Spark (PySpark 3.5.3)
- Delta Lake (3.3.0)
- Microsoft Azure Data Lake Storage Gen2
- Azure Databricks
- Pandas
- NumPy
- Jupyter Notebook
- Visual Studio Code
- Git and GitHub

## 4. Repository Structure

```text
Big_Data_Analytics_CW2/
│
├── data/
│   └── raw/
│       └── warehouse_iot_dataset.csv
│
├── evidence/
│   ├── azure_setup/
│   └── dataset/
│
├── phase1_lakehouse/
│   ├── logs/
│   ├── notebooks/
│   ├── screenshots/
│   └── scripts/
│
├── phase2_streaming/
│
├── phase3_serving/
│
├── phase4_mlops/
│
├── technical_report/
│
├── .github/
│   └── workflows/
│
├── .gitignore
├── README.md
└── requirements.txt
```

## 5. Phase Implementation Status

### Phase 1 – Lakehouse Architecture and Data Engineering

**Status: Completed**

Implemented components:

- Bronze layer ingestion of the original warehouse IoT dataset into Delta Lake.
- Silver layer data cleansing, validation, standardisation and partitioned Delta storage.
- Gold layer analytical aggregations by category and product.
- Slowly Changing Dimension Type 2 (SCD Type 2) implementation using Delta MERGE.
- RDD and DataFrame analytical query implementations.
- Execution-plan, lineage and runtime comparison evidence.

Implementation code, validation logs and supporting screenshots are available under `phase1_lakehouse/`.

### Phase 2 – Streaming

Implementation pending.

### Phase 3 – Analytical Serving

Implementation pending.

### Phase 4 – Machine Learning Operations

Implementation pending.

## 6. Environment Setup

The Phase 1 implementation was developed using Python and a local Apache Spark environment.

Create and activate a virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

Install the required dependencies:

```powershell
pip install -r requirements.txt
```

The Phase 1 pipeline notebook is located at:

`phase1_lakehouse/notebooks/phase1_lakehouse_pipeline.ipynb`

The source dataset validation script is located at:

`phase1_lakehouse/scripts/validate_source.py`

Azure storage access requires an appropriately configured and authorised Azure environment. Do not commit credentials, access keys or other secrets to this repository.

## 7. Evidence and Documentation

Implementation evidence is organised by phase. Phase 1 screenshots and validation outputs are maintained separately to support verification of the lakehouse implementation and analytical tasks.

The final technical report and demonstration materials will be included as required by the coursework submission instructions.

## 8. Academic Context

This repository was developed as part of the University of Westminster Big Data Analytics Coursework 2 assessment. All implementation outputs, transformations and analytical findings should be interpreted alongside the accompanying technical report and supporting evidence.
# Big Data Analytics – Coursework 2

## 1. Project Overview

This repository contains the implementation of Coursework 2 for the **Big Data Analytics (6DATA006W.1)** module at the University of Westminster.

The project develops an end-to-end data engineering and analytics solution using warehouse IoT operational data. It covers lakehouse architecture, batch processing, streaming, analytical serving and machine learning operations.

**Allocated Track:** EVEN – Warehouse IoT  
**Student ID Terminal Digit (D0):** 4

The implementation is organised into four phases in accordance with the coursework requirements.

## 2. Dataset Information and Provenance

The project uses the following publicly available Kaggle dataset:

- **Dataset:** Warehouse IoT Multi-Source Operations Data
- **Publisher:** colabsss
- **Source:** https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data
- **Original filename:** `warehouse_iot_dataset.csv`
- **Original records:** 2,500
- **Original attributes:** 18
- **Access date:** 27 December 2026 (to be verified against the original download record)
- **Licence:** CC0 Public Domain (to be verified against the Kaggle dataset licence information).

The original dataset is retained at:

`data/raw/warehouse_iot_dataset.csv`

The original dataset is preserved separately from the processed data. Derived fields, transformations and synthetic records generated during the implementation are documented in the relevant phase code and supporting technical documentation.

### Source Data Validation

The original dataset was subjected to validation before processing. The checks include:

- Dataset file existence and expected schema verification.
- Record and attribute counts.
- Missing-value and duplicate-row checks.
- Timestamp parsing validation.
- Numeric data-type validation.
- Target-label validation.
- Stock-level and stock-capacity checks.

The source validation script is located at:

`phase1_lakehouse/scripts/validate_source.py`

The generated validation report is stored at:

`phase1_lakehouse/logs/source_validation.json`

## 3. Technology Stack

The project uses the following technologies and tools:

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

Additional dependencies required for subsequent phases will be documented in `requirements.txt` as the implementation progresses.

## 4. Repository Structure

The repository follows a phase-based structure to separate implementation code, data, evidence and documentation.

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
│   ├── scripts/
│   └── sql/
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

**Status: Implementation completed; evidence and documentation under final review.**

The Phase 1 implementation includes:

- Ingestion of the original warehouse IoT dataset into the Bronze layer.
- Silver layer data cleansing, validation, standardisation and partitioned Delta Lake storage.
- Gold layer analytical aggregations by category and product.
- Slowly Changing Dimension Type 2 (SCD Type 2) implementation using Delta Lake MERGE.
- RDD and DataFrame implementations of the low-stock analytical query.
- Execution-plan, lineage, Spark UI and runtime comparison evidence.
- Source dataset validation and supporting validation logs.

Implementation code, validation outputs and screenshots are maintained under:

`phase1_lakehouse/`

### Phase 2 – Streaming

**Status:** Implementation pending.

### Phase 3 – Analytical Serving

**Status:** Implementation pending.

### Phase 4 – Machine Learning Operations

**Status:** Implementation pending.

## 6. Environment Setup and Reproducibility

### 6.1 Prerequisites

The Phase 1 local implementation was developed using:

- Python 3.11
- Apache Spark / PySpark 3.5.3
- Delta Lake 3.3.0
- Java 17
- Visual Studio Code

Azure-based components require an appropriately configured and authorised Azure environment.

### 6.2 Clone the Repository

```powershell
git clone https://github.com/sasitha12/BigData_CW2_W2052134.git
cd BigData_Analytics_CW2
```

### 6.3 Create a Python Virtual Environment

```powershell
python -m venv .venv
```

Activate the environment:

```powershell
.venv\Scripts\Activate.ps1
```

If PowerShell execution policy prevents activation, the environment's Python executable can be invoked directly:

```powershell
.\.venv\Scripts\python.exe --version
```

### 6.4 Install Dependencies

```powershell
pip install -r requirements.txt
```

### 6.5 Verify the Local Spark Environment

After installing the required dependencies, verify the PySpark installation:

```powershell
python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.appName('CW2_Verification').master('local[*]').getOrCreate(); print('Spark version:', spark.version); spark.stop()"
```

### 6.6 Source Dataset Preparation

The original dataset can be obtained from the Kaggle source listed in Section 2.

After downloading the dataset, place the original CSV file in:

`data/raw/warehouse_iot_dataset.csv`

The expected source filename is:

`warehouse_iot_dataset.csv`

The source validation script can then be executed from the repository root:

```powershell
python phase1_lakehouse/scripts/validate_source.py
```

The validation output is saved under:

`phase1_lakehouse/logs/source_validation.json`

### 6.7 Phase 1 Notebook

The main Phase 1 lakehouse implementation notebook is located at:

`phase1_lakehouse/notebooks/phase1_lakehouse_pipeline.ipynb`

The notebook contains the implementation of the Bronze, Silver and Gold processing layers, SCD Type 2 processing, and the RDD/DataFrame analytical comparison.

Azure storage operations require valid access configuration and the corresponding permissions. Credentials, access keys, tokens and other sensitive information must not be committed to the repository.

## 7. Data Transformation and Provenance

The implementation distinguishes between the original source attributes and derived or standardised fields.

The Phase 1 Silver layer standardises selected source attributes into a common data contract while retaining the original source attributes.

The main standardised fields include:

- `record_id`
- `product_id`
- `category`
- `primary_metric`
- `secondary_metric`
- `target_label`
- `event_timestamp`
- `summary_context`
- `scd_value`

The mapping and transformation logic is implemented in the Phase 1 pipeline notebook. Additional standalone mapping documentation or scripts will be maintained under `phase1_lakehouse/scripts/` where applicable.

Synthetic changes used for SCD Type 2 testing are distinguished from the original Kaggle observations through their change-source metadata.

## 8. Evidence and Documentation

Implementation evidence is organised by phase.

Phase 1 evidence includes:

- Source dataset validation outputs.
- Azure storage configuration and connectivity evidence.
- Bronze, Silver and Gold processing evidence.
- Silver data-quality validation.
- SCD Type 2 MERGE and version-validation results.
- RDD lineage and DataFrame execution-plan evidence.
- Spark UI and runtime comparison evidence.

Screenshots and validation logs are maintained under:

`phase1_lakehouse/screenshots/`  
`phase1_lakehouse/logs/`

The consolidated technical report and demonstration materials will be provided in accordance with the coursework submission requirements.

## 9. Academic Context

This repository was developed as part of the University of Westminster Big Data Analytics Coursework 2 assessment.

The implementation, transformation logic, analytical outputs and supporting evidence should be interpreted alongside the consolidated technical report and the official coursework brief.

All reported results should be supported by reproducible implementation evidence and critically evaluated before submission.

## 10. Demonstration Video

**Video link:** To be added when the final demonstration video is available.
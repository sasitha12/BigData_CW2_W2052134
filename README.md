# Big Data Analytics – Coursework 2

## 1. Project Overview

This repository contains the implementation of Coursework 2 for the **Big Data Analytics (6DATA006W.1)** module at the University of Westminster.

The project develops an end-to-end data engineering and analytics solution using warehouse IoT operational data. It covers lakehouse architecture, batch processing, streaming, analytical serving, machine learning and AI-based operational support.

**Allocated Track:** EVEN – Warehouse IoT  
**Student ID Terminal Digit (D0):** 4

The implementation is organised into four phases in accordance with the coursework requirements.

## 2. Dataset Information and Provenance

The project uses the publicly available Kaggle dataset **Warehouse IoT Multi-Source Operations Data**, published by **colabsss**.

- **Dataset:** Warehouse IoT Multi-Source Operations Data
- **Publisher:** colabsss
- **Source:** https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data
- **Original filename:** `warehouse_iot_dataset.csv`
- **Original records:** 2,500
- **Original attributes:** 18
- **Access date:** 27 December 2026
- **Recorded licence:** CC0 – Public Domain (as specified in the project implementation; the publisher's licence declaration should be treated as the authoritative source).

The original, unmodified dataset is retained at:

`data/raw/warehouse_iot_dataset.csv`

The original dataset is preserved separately from processed data. Derived fields, transformations and synthetic records generated during implementation are documented in the relevant phase code and supporting technical documentation.

### 2.1 Original Dataset Columns

The original CSV contains the following 18 attributes:

1. `Timestamp`
2. `Warehouse_ID`
3. `Section_ID`
4. `Shelf_ID`
5. `Product_ID`
6. `RFID_Tag_ID`
7. `Current_Stock_Level`
8. `Stock_Capacity`
9. `Temperature_C`
10. `Humidity_%`
11. `Order_ID`
12. `Order_Quantity`
13. `Order_Fulfillment_Time_sec`
14. `Picking_Route_ID`
15. `Agent_ID`
16. `Transport_Delay_sec`
17. `Actual_Demand`
18. `Target`

These are the original native dataset column names. They are retained as the source-level attributes before subsequent transformations and standardisation in the lakehouse pipeline.

### 2.2 Source Data Validation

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

The original source file remains unchanged, while subsequent processing and derived outputs are maintained separately within the project structure.

## 3. Technology Stack

The project uses the following technologies and tools across its four implementation phases.

### 3.1 Data Engineering and Processing

- Python 3.11
- Apache Spark / PySpark 3.5.3
- Delta Lake 3.3.0
- Pandas
- NumPy
- Java 17
- Visual Studio Code
- Jupyter Notebook

### 3.2 Microsoft Azure Services

- Azure Data Lake Storage Gen2
- Azure Event Hubs
- Azure Stream Analytics
- Azure Functions
- Azure Cosmos DB
- Azure Data Explorer
- Azure Machine Learning
- Microsoft Foundry
- Azure AI Content Safety

### 3.3 Analytics, Application Development and Quality Assurance

- Kusto Query Language (KQL)
- Streamlit
- Git and GitHub
- GitHub Actions
- Ruff
- Pytest

Cloud services were used for the relevant implementation and evaluation activities. Their current deployment status may differ from their status during the recorded implementation and testing stages.

## 4. Repository Structure

The repository follows a phase-based structure to separate source data, processed data, implementation code, evidence and supporting documentation.

```text
Big_Data_Analytics_CW2/
│
├── data/
│   ├── automl/
│   ├── curated/
│   ├── metadata/
│   ├── processed/
│   └── raw/
│       └── warehouse_iot_dataset.csv
│
├── evidence/
│   ├── automl/
│   ├── azure_setup/
│   ├── dataset/
│   ├── presentation/
│   ├── phase3_ru_benchmark.csv
│   ├── phase4_content_safety_results.csv
│   ├── phase4_content_safety_results_initial.csv
│   └── phase4_llm_output_P182.json
│
├── hadoop/
│   └── bin/
│
├── phase1_lakehouse/
│   ├── logs/
│   ├── notebooks/
│   ├── screenshots/
│   ├── scripts/
│   └── sql/
│
├── phase2_streaming/
│   ├── azure_function/
│   ├── logs/
│   ├── producer/
│   ├── screenshots/
│   └── stream_analytics/
│
├── phase3_serving/
│   ├── adx/
│   ├── cosmos_db/
│   ├── logs/
│   ├── screenshots/
│   ├── streamlit/
│   ├── adx_queries.kql
│   ├── analyse_partition_keys.py
│   ├── app.py
│   ├── cosmos_load_and_benchmark.py
│   ├── export_silver_for_serving.py
│   ├── inspect_parquet_timestamp_schema.py
│   ├── inspect_rejects.py
│   ├── inspect_silver_parquet.py
│   ├── inspect_spark_timezone_config.py
│   ├── inspect_timestamps.py
│   ├── PHASE3_PROGRESS_LOG.md
│   ├── requirements.txt
│   ├── verify_silver.py
│   ├── verify_spark_runtime_timezone.py
│   └── verify_timestamp_offset.py
│
├── phase4_mlops/
│   ├── automl/
│   ├── content_safety/
│   ├── github_actions/
│   ├── llm/
│   ├── logs/
│   ├── screenshots/
│   ├── content_safety_guardrail.py
│   ├── llm_inference.py
│   ├── requirements-safety.txt
│   └── requirements.txt
│
├── technical_report/
│
├── tests/
│   └── test_phase4.py
│
├── .github/
│   └── workflows/
│       └── evaluate.yml
│
├── .gitignore
├── project_structure.txt
├── pytest.ini
├── README.md
├── requirements-ci.txt
└── requirements.txt
```

The `.env`, `.venv`, cache directories and other local-only or sensitive files are excluded from the public repository where configured in `.gitignore`.

## 5. Phase Implementation Status

### Phase 1 – Lakehouse Architecture and Data Engineering

**Status: Implementation completed; evidence and documentation available for final review.**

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

### Phase 2 – Streaming and Real-Time Processing

**Status: Implementation and recorded testing completed; cloud infrastructure subsequently decommissioned for cost control.**

The Phase 2 implementation includes:

- An Azure Event Hubs producer for warehouse telemetry.
- Streaming ingestion using Azure Event Hubs.
- Azure Stream Analytics window-based processing.
- Streaming JSON output to Azure Data Lake Storage Gen2.
- An Azure Function-based threshold-monitoring component.
- Application Insights monitoring and execution evidence.

During the full producer replay test, all 2,500 dataset records were processed and sent successfully, with zero failed sends.

The producer's shelf-capacity metric was corrected to represent the occupied-capacity ratio, calculated using current stock divided by stock capacity and constrained to the range 0–1. The alert threshold was set above 0.75.

The Event Hubs namespace was subsequently deleted to control Azure expenditure. Consequently, the recorded successful execution and screenshots document the implementation and testing stage; the original cloud streaming environment is not currently assumed to be running.

Implementation code, logs and screenshots are maintained under:

`phase2_streaming/`

### Phase 3 – Data Serving and Analytical Querying

**Status: Implementation completed; supporting evidence and outputs recorded.**

The Phase 3 implementation provides analytical serving capabilities using Azure-based data services and an application interface.

The implementation includes:

- Azure Cosmos DB data serving.
- Azure Data Explorer integration.
- Kusto Query Language (KQL) analytical queries.
- Silver data export and preparation for analytical serving.
- Partition-key analysis and Cosmos DB performance benchmarking.
- Request Unit (RU) measurement and benchmark evidence.
- A Streamlit application for analytical access and presentation.

The implementation scripts, service-specific configurations, queries, logs and screenshots are maintained under:

`phase3_serving/`

The associated benchmark evidence is retained in:

`evidence/phase3_ru_benchmark.csv`

### Phase 4 – Machine Learning Operations and AI Integration

**Status: Implementation and recorded evaluation completed; supporting evidence and automated tests available.**

Phase 4 contains three main components.

#### 4.1 Automated Machine Learning Classification

Azure Machine Learning AutoML was used to develop a classification model using the warehouse IoT dataset and its native `Target` label.

The implementation includes:

- Chronological 80/20 training and testing data separation.
- 2,000 training observations and 500 testing observations.
- The ten required operational input features.
- A maximum training time limit of 15 minutes.
- Classification model evaluation.
- Champion-model identification.
- ROC-AUC, F1, confusion matrix and feature-importance evidence.

The selected champion was a VotingEnsemble model.

The high evaluation scores must be interpreted with the identified target-leakage limitation. The native `Target` label is defined by comparing `Current_Stock_Level` and `Actual_Demand`, and both fields were included among the required input features. Consequently, the evaluation results should not be interpreted as unbiased evidence of predictive performance on genuinely independent operational information.

#### 4.2 Foundation Model Summarisation

Microsoft Foundry was used to implement an LLM-based warehouse operations summarisation workflow.

The implementation includes:

- A deployed `gpt-4.1-mini` model.
- Environment-based authentication.
- Source-derived structured records.
- A dynamically constructed summary context.
- Structured JSON output validation.
- Required output fields: `key_findings`, `evidence_fields` and `recommended_action`.

The executable implementation is located at:

`phase4_mlops/llm_inference.py`

The recorded output is retained at:

`evidence/phase4_llm_output_P182.json`

#### 4.3 Content Safety and Automated Testing

Azure AI Content Safety was integrated to evaluate benign and adversarial prompts across the required safety categories.

The implementation includes:

- Programmatic content-safety checks.
- Separate benign and adversarial test prompts.
- Severity-based blocking decisions.
- Evaluation of the saved LLM output.
- Automated unit tests.
- Ruff linting.
- GitHub Actions workflow execution.

The final recorded evaluation contained four benign prompts allowed, four adversarial prompts blocked and the saved LLM output allowed. The final test suite passed all 21 tests in the verified GitHub Actions run.

The implementation is maintained under:

`phase4_mlops/`

The test suite is maintained under:

`tests/`

## 6. Environment Setup and Reproducibility

### 6.1 Prerequisites

The local development environment used:

- Python 3.11
- Apache Spark / PySpark 3.5.3
- Delta Lake 3.3.0
- Java 17
- Visual Studio Code
  - Git

Cloud-based components additionally require appropriately configured Azure resources, valid authentication and the required permissions.

### 6.2 Clone the Repository

```powershell
git clone https://github.com/sasitha12/BigData_CW2_W2052134.git
cd BigData_CW2_W2052134
```

### 6.3 Create and Activate a Python Virtual Environment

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

Install the main project dependencies from the repository root:

```powershell
python -m pip install -r requirements.txt
```

The root requirements file includes the main local Spark, Delta Lake, data-processing and Azure dependencies used by the project.

Additional phase-specific dependencies are maintained in separate requirements files:

- `phase3_serving/requirements.txt`
- `phase4_mlops/requirements.txt`
- `phase4_mlops/requirements-safety.txt`
- `requirements-ci.txt`

Install the relevant additional requirements when setting up or reproducing the corresponding phase. The CI requirements file provides the dependencies needed for automated linting and testing.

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

### 6.8 Phase 4 Automated Tests

The Phase 4 automated test suite is located at:

`tests/test_phase4.py`

Install the CI dependencies:

```powershell
python -m pip install -r requirements-ci.txt
```

Run the automated tests:

```powershell
pytest -v
```

Run the configured lint checks:

```powershell
ruff check phase4_mlops/llm_inference.py phase4_mlops/content_safety_guardrail.py tests
```

The GitHub Actions workflow is maintained at:

`.github/workflows/evaluate.yml`

### 6.9 Azure Authentication and Configuration

Azure-based components require valid access configuration and the corresponding permissions.

Environment variables are used for sensitive configuration, including service endpoints, API keys and authentication details where applicable.

Credentials, access keys, tokens and other sensitive information must not be committed to the repository. The local `.env` file is excluded from version control.

Some Azure resources used during implementation were decommissioned after testing to control expenditure. Reproducing cloud-based execution may therefore require the relevant resources to be provisioned and configured again.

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

The mapping and transformation logic is implemented in the Phase 1 pipeline notebook. Additional mapping and processing logic is maintained within the relevant phase directories.

Synthetic changes used for SCD Type 2 testing are distinguished from the original Kaggle observations through their change-source metadata.

Later phases use data outputs from the lakehouse pipeline for streaming, analytical serving and machine learning workflows. The Phase 4 AutoML experiment retains the native `Target` label and the required operational feature set, with the resulting target-leakage limitation documented in the evaluation.

## 8. Evidence and Documentation

Implementation evidence is organised by phase and supporting activity.

### Phase 1 Evidence

- Source dataset validation outputs.
- Azure storage configuration and connectivity evidence.
- Bronze, Silver and Gold processing evidence.
- Silver data-quality validation.
- SCD Type 2 MERGE and version-validation results.
- RDD lineage and DataFrame execution-plan evidence.
- Spark UI and runtime comparison evidence.

### Phase 2 Evidence

- Event Hubs configuration and producer execution.
- Full dataset replay results.
- Azure Stream Analytics configuration and execution evidence.
- ADLS Gen2 streaming JSON output.
- Azure Function and monitoring evidence.

### Phase 3 Evidence

- Cosmos DB and Azure Data Explorer configuration.
- KQL analytical queries.
- Streamlit application evidence.
- Partition-key analysis and RU benchmarking.
- Supporting logs and screenshots.

### Phase 4 Evidence

- AutoML configuration and model evaluation.
- Champion-model metrics and confusion matrices.
- Feature-importance results.
- Microsoft Foundry LLM execution and structured JSON output.
- Content Safety evaluation results.
- Local automated testing and linting.
- Successful GitHub Actions workflow execution.

Screenshots and supporting logs are maintained within the corresponding phase directories. Additional structured outputs and benchmark results are maintained under:

`evidence/`

The consolidated technical report and presentation materials are maintained separately from the implementation code and supporting evidence.

## 9. Academic Context

This repository was developed as part of the University of Westminster Big Data Analytics Coursework 2 assessment.

The implementation, transformation logic, analytical outputs and supporting evidence should be interpreted alongside the consolidated technical report and the official coursework brief.

All reported results should be supported by reproducible implementation evidence and critically evaluated before submission.

Any use of AI-assisted tools should be declared in accordance with the coursework requirements and the applicable university academic-integrity guidance.

## 10. Demonstration and Presentation Materials

Supporting presentation materials and demonstration evidence are organised within:

`evidence/presentation/`

The final demonstration video link can be added here when the recording is available and ready for submission.

**Video link:** To be added.
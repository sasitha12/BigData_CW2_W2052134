# Big Data Analytics Coursework 2 — Phase 3 Progress Log

## Project

- Module: 6DATA006W.1
- Track: EVEN — Warehouse IoT
- Project: Big Data Analytics Coursework 2

## Working rules

- The official Coursework 2 PDF takes priority over example workflows.
- The friend's Phase 3 guide is used as a practical implementation reference.
- Do not repeat completed Phase 1 or Phase 2 work.
- Verify every implementation and test before marking it complete.
- Record evidence filenames and locations.
- Capture the Phase 3 screen recording after the final checks.
- Preserve required evidence and deliverables before stopping or deleting Azure resources.
- Never expose credentials, keys or `.env` contents in screenshots, reports or GitHub.

## Starting baseline

- Existing Phase 1 Silver Delta output: `data/processed/silver_delta/`
- Existing Silver rejects output: `data/processed/silver_delta_rejects/`
- Existing Phase 3 folder: `phase3_serving/`
- Existing Windows Python environment: `.venv/`
- PySpark: 3.5.3
- Hadoop client runtime: 3.3.4
- Delta Lake package: 3.3.0
- Existing Windows Delta read issue: `NativeIO$Windows.access0`
- WSL installation was attempted but Ubuntu was not successfully registered.
- Decision: do not continue WSL setup; use alternative data-export methods.
- The Phase 3 work was subsequently completed using the local Python environment and Azure services.

## Phase 3 task status

### 3.1 Cosmos DB

- [x] Verify source data and export.
- [x] Provision Azure Cosmos DB for NoSQL using Serverless capacity.
- [x] Create the `globalmart` database and `products` container with `/product_id` partition key.
- [x] Implement bulk upsert of 1,000 documents.
- [x] Measure partition cardinality and skew for `/product_id` and `/category`.
- [x] Run and record point-read, single-partition and cross-partition RU benchmarks.
- [x] Verify the populated `secondary_metric` values.

### 3.2 Azure Data Explorer

- [x] Provision the Azure Data Explorer Free Cluster.
- [x] Create the database and ingestion table.
- [x] Import the cleaned 2,500-record dataset.
- [x] Verify the imported record count.
- [x] Identify and correct the `secondary_metric` ingestion data-type issue using `WarehouseSilver_Fixed`.
- [x] Validate the corrected secondary metric values.
- [x] Execute warehouse aggregation, context-search and hourly time-series queries.
- [x] Capture evidence of the corrected query results.

### 3.3 Streamlit dashboard

- [x] Implement the Cosmos DB data connection.
- [x] Implement `@st.cache_data`.
- [x] Add the warehouse category filter.
- [x] Chart the distribution of `secondary_metric` (order fulfilment time, seconds).
- [x] Display the ten lowest-stock products/locations with labels and units.
- [x] Add further operational analysis, including warehouse comparisons and data-quality information.
- [x] Test the dashboard using all warehouses and individual warehouse filters.
- [x] Verify the dashboard results against the loaded Cosmos DB records.
- [x] Save the six warehouse-filter and lowest-stock evidence screenshots.

### Evidence and submission

- [x] Capture the Cosmos DB, ADX and Streamlit implementation screenshots recorded below.
- [ ] Capture the final Phase 3 screen recording.
- [ ] Update and verify the technical report.
- [ ] Verify GitHub files and final deliverables.
- [ ] Review Azure cost exposure and complete safe resource cleanup where appropriate.

## Running activity record

### Initial setup

- Confirmed the existing project and Phase 3 folder.
- Confirmed PySpark 3.5.3 and Hadoop client runtime 3.3.4.
- Identified the Windows Hadoop NativeIO issue during Delta verification.
- Decided to follow the friend's Cloud Shell-based workflow where appropriate.
- Investigated alternative methods for accessing the existing Silver data.

### Silver data verification results

- Main Silver Delta log identifies three active Parquet files.
- Main Silver record count: 2,500.
- Main Silver column count: 36.
- Warehouse counts: W1 = 813, W2 = 891, W3 = 796.
- Rejects Delta log reports zero output rows.
- Rejects Parquet file independently verified with zero rows.
- Required Phase 3 serving fields are present.
- Silver inspection performed using PyArrow without Spark.
- Timestamp interpretation was investigated before the Phase 3 export.

### Timestamp investigation

- Original CSV timestamp range: 2024-01-01 00:00:00 to 2024-01-18 08:30:00.
- Silver `event_timestamp` range: 2023-12-31 18:30:00 to 2024-01-18 03:00:00 (W1 inspection).
- Observed difference: 5 hours 30 minutes.
- A possible timezone conversion was identified and investigated.

### Full-record timestamp comparison

- Corrected the source-row join to use one-based `source_row_number`.
- Raw dataset: 2,500 records.
- Silver dataset: 2,500 records.
- One-to-one matched records: 2,500.
- Every matched record showed a 5.5-hour difference between the raw `Timestamp` and Silver `Timestamp`.
- Every matched record also showed a 5.5-hour difference between the raw `Timestamp` and Silver `event_timestamp`.
- Silver `Timestamp` and `event_timestamp` have identical values across the matched records.
- Phase 1 transformation uses Spark `to_timestamp()` without an explicit timezone conversion.
- No timestamp values were modified during the investigation.

### Parquet timestamp schema verification

- Inspected all three active Silver Parquet files using PyArrow.
- W1, W2 and W3 store `Timestamp` and `event_timestamp` as `timestamp[ns]`.
- Both timestamp fields contain identical stored values.
- The stored Parquet schema does not include timezone metadata.
- The consistent 5.5-hour difference from the raw CSV was confirmed.
- No Silver data was modified.

### Spark timezone diagnostic completed

- Spark version: 3.5.3.
- Spark SQL session timezone: Asia/Colombo.
- JVM default timezone: Asia/Colombo.
- Python environment: Sri Lanka Standard Time.
- Confirmed UTC+05:30 timezone interpretation.
- Spark timestamp epoch for 2024-01-01 00:00:00 Colombo time corresponds to 2023-12-31 18:30:00 UTC.
- Explained the 5.5-hour difference observed when reading timezone-naive Parquet timestamps through PyArrow.
- Decision: preserve original CSV local event timestamps in the Phase 3 serving export.
- Phase 1 Silver data remains unchanged.

### Phase 3 serving export completed

- Created `phase3_serving/export_silver_for_serving.py`.
- Read the three active Silver Parquet files using PyArrow.
- Matched all 2,500 Silver records to the original CSV using `source_row_number`.
- Reconstructed `event_timestamp` from the original CSV `Timestamp`.
- Exported the nine official serving-contract fields.
- Output: `data/curated/warehouse_silver.csv`.
- Exported records: 2,500.
- Exported columns: 9.
- Duplicate record IDs: 0.
- Null values: 0.
- Unique products: 100.
- Warehouse distribution: W1 = 813, W2 = 891, W3 = 796.
- CSV read-back validation: PASS.
- Export file size: approximately 560.9 KB.
- Original Silver Delta data remains unchanged.

### Cosmos DB partition-key analysis completed

- Created and ran `phase3_serving/analyse_partition_keys.py`.
- Analysed a deterministic 1,000-record sample using `random_state=42`.
- Compared `/product_id` and `/category`.

**Partition-key comparison:**

- `/product_id`: 100 logical partitions; minimum 2, median 10.5 and maximum 17 documents; largest partition share 1.70%.
- `/category`: 3 logical partitions; minimum 316, median 335 and maximum 349 documents; largest partition share 34.90%.
- Selected `/product_id` because it provides higher cardinality and substantially lower concentration in the largest logical partition.
- A popular individual product can still become a hot logical partition; warehouse-wide queries require cross-partition access.

### Cosmos DB resource provider registration

- Registered the `Microsoft.DocumentDB` resource provider for the Azure subscription.
- Verified that `registrationState` changed from `Registering` to `Registered`.

### Cosmos DB infrastructure completed and verified

- Created Azure Cosmos DB for NoSQL account: `cw2whiot26q7m2`.
- Resource group: `rg-cw2-globalmart-even-sea-01`.
- Region: Malaysia West.
- Capacity mode: Serverless.
- Created database: `globalmart`.
- Created container: `products`.
- Configured partition key: `/product_id`.
- Verified the container configuration using Azure CLI.
- Verification result: PASS.

### Cosmos DB data loading and RU benchmarking completed

- Installed `azure-cosmos` 4.17.2.
- Created `phase3_serving/cosmos_load_and_benchmark.py`.
- Used deterministic sampling: 1,000 records, seed 42.
- Successfully upserted 1,000 documents.
- Failed upserts: 0.
- Total upsert RU: 9,710.00.
- Average RU per document: 9.71.
- Point-read median: 1.00 RU.
- Single-partition projected-query median: 3.13 RU.
- Cross-partition-query median: 7.91 RU.
- Benchmark repetitions: five per operation.
- RU results saved to `evidence/phase3_ru_benchmark.csv`.
- All loading and benchmarking checks passed.

### Cosmos DB secondary metric verification completed

- Verified the existing Cosmos DB `products` container.
- Total documents: 1,000.
- Populated `secondary_metric` values: 1,000.
- Missing `secondary_metric` values: 0.
- Average `secondary_metric`: 257.899 seconds.
- Minimum: 20 seconds.
- Maximum: 499 seconds.
- Confirmed that the existing Cosmos DB documents contain valid fulfilment-time values.
- No Cosmos DB reload was required.
- Existing Cosmos DB data was preserved.

### Phase 3.2 — Azure Data Explorer ingestion completed

- Created the Azure Data Explorer Free Cluster.
- Cluster display name: `globalmartcw2`.
- Cluster location: Asia.
- Created database: `globalmart`.
- Created table: `WarehouseSilver`.
- Imported `data/curated/warehouse_silver.csv` using the local-file ingestion workflow.
- Configured the nine CSV columns and their data types.
- Ingestion status: Successfully ingested.
- Executed a KQL count query against `WarehouseSilver`.
- Verified ingested record count: 2,500.
- Expected record count: 2,500.
- Record-count validation: PASS.

### Azure Data Explorer data-quality issue identified and corrected

- Initial `WarehouseSilver` ingestion contained 2,500 records, but all `secondary_metric` values were null.
- Verified the local `warehouse_silver.csv` export contained 2,500 non-null `secondary_metric` values.
- Confirmed the average order fulfilment time in the CSV was 258.8296 seconds.
- Investigated the original ADX table schema and CSV ingestion mapping.
- Created a separate `WarehouseSilver_Fixed` table without deleting or modifying the original table.
- Configured `secondary_metric` as `real` in the corrected table and created a corresponding CSV ingestion mapping.
- Successfully re-ingested `warehouse_silver.csv`.
- Verified 2,500 records, 0 missing `secondary_metric` values, average 258.83 seconds, minimum 20 seconds and maximum 499 seconds.
- The corrected table was used for the remaining ADX queries and final Phase 3.2 analysis.

### Corrected ADX warehouse aggregation completed

- Executed the warehouse-level aggregation against `WarehouseSilver_Fixed`.
- Verified W1: 813 records, average stock 101.78, P95 stock 191.5, average fulfilment time 258.42 seconds.
- Verified W2: 891 records, average stock 99.67, P95 stock 187, average fulfilment time 258.50 seconds.
- Verified W3: 796 records, average stock 101.65, P95 stock 189, average fulfilment time 259.62 seconds.
- Overall record count: 2,500.
- Overall average fulfilment time: 258.83 seconds.
- Saved latest aggregation evidence as `phase3_adx_corrected_warehouse_aggregation_v2.png`.
- Preserved previously saved evidence without overwriting it.

### Corrected ADX context-search query completed

- Executed context search against `WarehouseSilver_Fixed`.
- Filtered `summary_context` using `Warehouse: W1`.
- Projected `record_id`, `product_id`, `category`, `Section_ID`, `primary_metric`, `secondary_metric` and `summary_context`.
- Successfully returned 20 records.
- Confirmed returned records belong to W1 and contain populated numerical stock and fulfilment-time metrics.
- Evidence: `phase3_adx_corrected_context_search.png`.

### Corrected ADX time-series query completed

- Executed hourly time-series aggregation against `WarehouseSilver_Fixed`.
- Grouped records using `bin(event_timestamp, 1h)`.
- Calculated average stock level, average fulfilment time and total records per hourly interval.
- Successfully returned 417 hourly intervals.
- Confirmed fulfilment-time averages are populated.
- Ordered results chronologically.
- Evidence: `phase3_adx_corrected_timeseries.png`.

### Phase 3.2 — Azure Data Explorer completed

- Verified ingestion of 2,500 records into the corrected ADX serving table.
- Validated `secondary_metric`: 2,500 populated, 0 missing.
- Completed warehouse-level aggregation for W1, W2 and W3.
- Executed context search using the required `has_any` operator.
- Completed hourly time-series analysis using `event_timestamp`.
- Included average stock level, average fulfilment time and total records.
- Saved final time-series evidence as `phase3_adx_time_series_analysis_complete.png`.

### Phase 3.3 — Streamlit dashboard implementation completed

- Created the Streamlit dashboard at `phase3_serving/app.py`.
- Connected the dashboard to the existing Azure Cosmos DB `globalmart` database and `products` container.
- Loaded Cosmos DB credentials through environment variables from the project `.env` file.
- Kept credentials outside the source code.
- Implemented `@st.cache_data` to cache the loaded data.
- Used the existing Cosmos DB documents; no additional database reload was required.
- Used Plotly for interactive visualisations.
- Added a warehouse filter using the `category` field, which represents Warehouse ID in the EVEN track.
- Added operational KPI cards for total records, unique products, average stock and average fulfilment time.
- Added a distribution chart for `secondary_metric`, representing order fulfilment time in seconds.
- Added median and P90 reference indicators to the fulfilment-time distribution.
- Added warehouse-level comparisons for median fulfilment time and average inventory.
- Added a table showing the ten lowest-stock products/locations with product, warehouse, section/location and stock units.
- Added data-quality indicators for missing stock, fulfilment-time and location values.
- Added explanatory information about the data source and analytical methodology.

### Streamlit dashboard — overall validation

The dashboard was tested using the complete 1,000-document Cosmos DB dataset.

- Total records: 1,000.
- Unique products: 100.
- Average stock: 101.01 units.
- Average fulfilment time: 257.90 seconds.
- Median fulfilment time: 261 seconds.
- P90 fulfilment time: 442.10 seconds.
- Maximum fulfilment time: 499 seconds.
- Missing stock values: 0.
- Missing fulfilment-time values: 0.
- Missing location values: 0.

Warehouse average stock values:

- W1: 101.41 units.
- W2: 100.33 units.
- W3: 101.33 units.

### Streamlit dashboard — warehouse filter validation

The warehouse filter was tested separately for W1, W2 and W3.

**W1**

- Records: 335.
- Unique products: 95.
- Average stock: 101.41 units.
- Average fulfilment time: 257.91 seconds.
- Median fulfilment time: 261 seconds.
- P90 fulfilment time: 450.40 seconds.
- Maximum fulfilment time: 497 seconds.
- Lowest-stock table displayed exactly 10 W1 records.

**W2**

- Records: 349.
- Unique products: 96.
- Average stock: 100.33 units.
- Average fulfilment time: 256.24 seconds.
- Median fulfilment time: 257 seconds.
- P90 fulfilment time: 435.60 seconds.
- Maximum fulfilment time: 499 seconds.
- Lowest-stock table displayed exactly 10 W2 records.

**W3**

- Records: 316.
- Unique products: 95.
- Average stock: 101.33 units.
- Average fulfilment time: 259.72 seconds.
- Median fulfilment time: 265.50 seconds.
- P90 fulfilment time: 442.50 seconds.
- Maximum fulfilment time: 498 seconds.
- Lowest-stock table displayed exactly 10 W3 records.

- Warehouse record counts sum to 1,000.
- Unique-product counts across warehouses can exceed the overall unique-product count because the same product IDs can occur in multiple warehouses.
- Lowest-stock tables were verified to show ten records per selected warehouse, ordered by stock level.
- The displayed stock values and warehouse/section labels were checked in the dashboard screenshots.

### Streamlit dashboard — evidence saved

Evidence folder: `phase3_serving/screenshots/`

- `phase3_streamlit_category_filter_w1.png`
- `phase3_streamlit_category_filter_w2.png`
- `phase3_streamlit_category_filter_w3.png`
- `phase3_streamlit_lowest_stock_w1.png`
- `phase3_streamlit_lowest_stock_w2.png`
- `phase3_streamlit_lowest_stock_w3.png`

The six screenshots were confirmed in the screenshot-folder listing.

### Phase 3 screenshot evidence inventory

Evidence folder: `phase3_serving/screenshots/`

**Cosmos DB**

- `phase3_cosmos_account_container.png`
- `phase3_cosmos_document_item.png`
- `phase3_cosmos_load_benchmark.png`
- `phase3_cosmos_secondary_metric_validation.png`
- `hase3_cosmos_load_and_benchmark.png` — existing filename contains a missing initial `p`; preserve the original unless deliberately creating a corrected copy.

**Azure Data Explorer**

- `phase3_adx_free_cluster.png`
- `phase3_adx_database_connection.png`
- `phase3_adx_database_verification.png`
- `phase3_adx_ingestion_summary.png`
- `phase3_adx_record_count.png`
- `phase3_adx_aggregation.png`
- `phase3_adx_summary_search.png`
- `phase3_adx_context_search_has_any.png`
- `phase3_adx_timeseries.png`
- `phase3_adx_time_series_analysis_complete.png`
- `phase3_adx_corrected_warehouse_aggregation.png`
- `phase3_adx_corrected_warehouse_aggregation_v2.png`
- `phase3_adx_corrected_context_search.png`
- `phase3_adx_corrected_timeseries.png`

**Serving export and partition analysis**

- `phase3_export_validation.png`
- `phase3_partition_key_analysis.png`

**Streamlit**

- `phase3_streamlit_category_filter_w1.png`
- `phase3_streamlit_category_filter_w2.png`
- `phase3_streamlit_category_filter_w3.png`
- `phase3_streamlit_lowest_stock_w1.png`
- `phase3_streamlit_lowest_stock_w2.png`
- `phase3_streamlit_lowest_stock_w3.png`

Note: This inventory records the filenames observed in the folder listing. Do not assume that a separately named screenshot exists unless it is confirmed in the folder.

### Phase 3 Python dependencies verified

Updated `phase3_serving/requirements.txt`.

Verified installed package versions in the project's `.venv` environment and confirmed the saved requirements file contains:

- `azure-cosmos==4.17.2`
- `pandas==3.1.2`
- `python-dotenv==1.2.5`
- `streamlit==1.69.0`
- `plotly==7.3.0`

### Verified Phase 3 source files

The following files were confirmed to exist:

- `phase3_serving/cosmos_load_and_benchmark.py`
- `phase3_serving/export_silver_for_serving.py`
- `phase3_serving/analyse_partition_keys.py`
- `phase3_serving/app.py`
- `phase3_serving/requirements.txt`
- `phase3_serving/PHASE3_PROGRESS_LOG.md`

The file `phase3_serving/adx_queries.kql` was not present in the earlier file-existence check. The ADX queries were executed and their results were captured, but a consolidated KQL query file still needs to be checked or created if required for reproducibility.

## Remaining Phase 3 and submission activities

### Phase 3 demonstration

- Capture the final Phase 3 screen recording after completing the remaining checks.
- Demonstrate the Cosmos DB configuration and data, ADX analysis and working Streamlit dashboard.
- Show the warehouse filter changing and the corresponding dashboard results.
- Demonstrate the final tested implementation.
- Do not expose Cosmos DB keys, `.env` contents or other credentials in the recording.

### Technical report

- Update the technical report with the Phase 3 architecture, implementation, analysis and validation results.
- Include the Cosmos DB partition-key justification and RU benchmark results.
- Document the ADX ingestion correction and final analytical queries.
- Explain the Streamlit dashboard, its data connection, caching, filtering and analytical outputs.
- Include relevant evidence and screenshots.
- Ensure the report is written in the student's own words and follows the official coursework requirements and AI-use declaration rules.

### GitHub and deliverables

- Verify that the relevant Phase 3 source files and documentation are included in the project repository.
- Check that `.env`, credentials, keys and other sensitive files are excluded.
- Verify the final project folder structure and required deliverables.
- Check the Git working tree before committing and pushing.
- Ensure the progress log and technical report reflect the final implementation.

### Azure cost review and safe cleanup

- Review all Azure resources used for Phase 3.
- Identify resources that may continue to incur charges.
- Preserve required screenshots, code, data and configuration evidence before stopping or deleting resources.
- Verify resource-specific billing behaviour before taking action.
- Do not delete resources blindly.
- Stop, deallocate or delete resources only where appropriate and after confirming that required assessment evidence and dependencies have been preserved.

## Final status

- Phase 3.1 — Cosmos DB: implementation and validation completed.
- Phase 3.2 — Azure Data Explorer: implementation and validation completed.
- Phase 3.3 — Streamlit dashboard: implementation and validation completed.
- Phase 3 evidence screenshots: captured and recorded above.
- Phase 3 screen recording: pending.
- Technical report: pending final update and verification.
- GitHub and deliverables: pending final verification.
- Azure cost review and safe cleanup: pending.
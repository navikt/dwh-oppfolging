# Changelog
### 1.0.0a
  - replaced sync interfaces for bigquery, oracle, kafka, gsm, airflow etc. and replaced with async versions.
  - reorganized transforms and replaced batch_it with async_batched
  - rewrote tests
### 0.2.4
  - bump pendulum, google-cloud-secret-manager, pydantic and transitive pyasn1
  - excluded dbt experimental parser until issue [15670](https://github.com/dbt-labs/dbt/issues/15670) is fixed
  - removed some dev dependencies which caused build issues
### 0.2.3
  - upgraded certifi again, explicit version requirement, updated a few other packages
  - fixed ssb pydantic test (new field for pydantic class)
### 0.2.2
  - migrated from poetry to uv due to certificate issue
### 0.2.1
- _fix_timestamp_inputtypehandler now forces TIMESTAMP types to mitigate datetime precision loss when inserting data with oracledb
- confluent-kafka 2.14.0 -> 2.15.0
- google-cloud-bigquery 3.40.1 -> 3.43.0
### 0.2.0
- updated packages:
  - dbt-oracle 1.10.0 -> 1.11.1
  - oracledb 3.4.1 -> 4.0.2
  - fastavro 1.12.1 -> 1.12.2
  - numpy 2.4.2 -> 2.4.6
### 0.1.98
- updaded various packages, including
    - ijson 3.4.0 -> 3.5.0
    - confluent-kafka 2.13.0 -> 2.13.2
    - numpy 2.3.5 -> 2.4.2

### 0.1.97
 - added paramiko 4.0.0
 - updated various packages:
   - pendulum 3.1.0 -> 3.2.0
   - oracledb 3.3.0 -> 3.4.1
   - dbt-oracle 1.9.4 -> 1.10.0
   - google-cloud-secret-manager 2.25.0 -> 2.26.0
   - confluent-kafka 2.12.2 -> 2.13.0
   - google-cloud-bigquery 3.38.0 -> 3.40.1
   - pydantic 2.12.4 -> 2.12.5
   - plotly 6.4.0 -> 6.5.2
   

### 0.1.96
- added ssb_api_v1_pydantic that will deprecate ssb_api_v1 and ssb_api_v1_types in future version
- use_floats=True when streaming units from brreg file, since Decimal isn't supported by json.dumps
- updated various packages:
    requests (2.32.4 -> 2.32.5)
    dbt-oracle (1.9.3 -> 1.9.4)
    oracledb (3.2.0 -> 3.3.0)
    google-cloud-secret-manager (2.24.0 -> 2.25.0)
    confluent-kafka (2.11.0 -> 2.12.2)
    fastavro (1.12.0 -> 1.12.1)
    google-cloud-bigquery (3.35.1 -> 3.38.0)
    pydantic (2.11.7 -> 2.12.4)
    numpy (2.3.2 -> 2.3.5)
    plotly (6.3.0 -> 6.4.0)

### 0.1.95
- added numpy = "2.3.2 required by some parts of plotly

### 0.1.9
- removed old brreg api
- added plotly = "6.3.0"

### 0.1.8
- redid CodeChangeItem and added get_changes_between_versions_in_classification() to fetch them
- updated several packages:
    requests = "2.32.4", pendulum = "3.1.0", ijson = "3.4.0", oracledb = "3.1.1", dbt-oracle = "1.9.2",
    google-cloud-secret-manager = "2.24.0", confluent-kafka = "2.10.1", fastavro = "1.12.0",
    google-cloud-bigquery = "3.35.1", pydantic = "2.11.7"

### 0.1.7
- python 3.11 -> 3.12
- removed log_etl()
- yield only non-empty batches from kafka
- added CodeChangeItem
- upgraded dbt-oracle = "1.9.0", google-cloud-bigquery = "3.29.0", google-cloud-secret-manager = "2.22.1"

### 0.1.6
- upgraded oracledb = "2.5.1", dbt-oracle = "1.8.4", google-cloud-secret-manager = "2.22.0", confluent-kafka = "2.8.0", fastavro = "1.10.0"
- added KAFKA_VALUE_RAW containing message.value() before deserialization

### 0.1.5
- removed enable_etl_logging parameters and functionality  (etl_log function is kept as-is) 

### 0.1.4
- etl_log() now makes a copy of previous bindvars and reset to that copy instead
- fixed some typing issues in kafka api

### 0.1.3
- upgraded confluent-kafka = 2.6.0

### 0.1.2
- replaced all SSB API methods with: get_classification, get_classifcation_version, get_correspondence
- upgraded google-cloud-bigquery = "3.26.0"

### 0.1.1
- upgraded oracledb = "2.3.0", dbt-oracle = "1.8.1", google-cloud-secret-manager = "2.20.2", confluent-kafka = "2.5.3", fastavro = "1.9.7"
- log_etl() now "resets" inputsize in case it was set by binding names and no sql statement was executed before logging statement, as this causes DPY-2006

## 0.1.0
- upgraded google-cloud-secret-manager = "2.20.2"

## 0.0.99
- upgraded google-cloud-secret-manager = "2.20.1", confluent-kafka = "2.5.0", fastavro = "1.9.5"
- refactored typing in oracle module

## 0.0.98
- upgrade dbt to 1.8.0
- store last entry in changelog from SSB classification-version as "oppdatert_besk" in metadata record

## 0.0.97
- added bigquery api v1, reading rows from a user query
- removed dbt project execute


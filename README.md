# ETL Toll-Data Pipeline (Apache Airflow + PythonOperator)

> De-congesting U.S. highways by consolidating multi-format toll-plaza data into a single analytics-ready table.

## Table of Contents
1. [Project Scenario](#project-scenario)
2. [Pipeline Overview](#pipeline-overview)
3. [Repository Structure](#repository-structure)
4. [Getting Started](#getting-started)
   * [Prerequisites](#prerequisites)
   * [Local Quick-Start](#local-quick-start)
5. [DAG & Task Details](#dag--task-details)
6. [Data Flow](#data-flow)
7. [Troubleshooting](#troubleshooting)
8. [Contributing](#contributing)
9. [License](#license)

---

## Project Scenario
You are a data engineer at a consulting firm tasked with reducing congestion on U.S. highways.  
Each toll-booth operator provides its traffic logs in a different format:

* **CSV** – vehicle metadata  
* **TSV** – plaza metadata  
* **Fixed-width text** – payment metadata  

This repo contains an **Apache Airflow DAG** that automatically:

1. Downloads the raw dataset archive (`tolldata.tgz`)  
2. Extracts & stages the raw files  
3. Parses each file type with Python (Pandas)  
4. Consolidates the columns into **one clean `extracted_data.csv`**  
5. Transforms the `Vehicle type` field to uppercase  
6. Outputs **`transformed_data.csv`** for downstream analytics.

---

## Pipeline Overview
```text
            ┌──────────────┐
            │ download_data│
            └──────┬───────┘
                   ▼
            ┌──────────────┐
            │  unzip_data  │
            └──────┬───────┘
   ┌───────────────┼───────────────┐
   ▼               ▼               ▼
extract_from_csv extract_from_tsv extract_from_fixed
   └───────────────┼───────────────┘
                   ▼
            ┌──────────────┐
            │ consolidate  │
            └──────┬───────┘
                   ▼
            ┌──────────────┐
            │  transform   │
            └──────────────┘
````

*All tasks are executed via **`PythonOperator`** and scheduled daily (`schedule_interval=timedelta(days=1)`).*

---

## Repository Structure

```
.
├── dags/
│   └── etl_toll_data.py          # Airflow DAG
├── data/                         # Convenience folder with sample outputs
│   ├── csv_data.csv
│   ├── tsv_data.csv
│   ├── fixed_width_data.csv
│   ├── extracted_data.csv
│   └── transformed_data.csv
├── .gitignore
├── requirements.txt              # pip dependencies
└── README.md                     # ← you are here
```

> **Note:** At runtime, Airflow writes all intermediate & final files to
> `/home/project/airflow/dags/python_etl/staging/`.

---

## Getting Started

### Prerequisites

| Tool              | Version | Notes                        |
| ----------------- | ------- | ---------------------------- |
| Python            | 3.9+    | Tested with 3.9              |
| Apache Airflow    | 2.6+    | Install via `pip` or Docker  |
| Pandas            | 1.5+    | Listed in `requirements.txt` |
| Requests          | –       | Listed in `requirements.txt` |
| tarfile (std-lib) | –       | For archive extraction       |

### Local Quick-Start

1. **Clone** the repository

   ```bash
   git clone https://github.com/<your-github-user>/etl-toll-data-airflow-python-operator.git
   cd etl-toll-data-airflow-python-operator
   ```

2. **Create & activate** a virtual environment *(optional but recommended)*

   ```bash
   python -m venv .venv
   source .venv/bin/activate
   ```

3. **Install dependencies**

   ```bash
   pip install -r requirements.txt
   ```

4. **Set `AIRFLOW_HOME`** (if not already)

   ```bash
   export AIRFLOW_HOME=$PWD/airflow
   ```

5. **Initialize Airflow**

   ```bash
   airflow db init
   airflow users create \
       --username admin --firstname Arian --lastname Moslehi \
       --role Admin --email dummy@gmail.com --password admin
   ```

6. **Copy the DAG** (or keep the repo path in `AIRFLOW__CORE__DAGS_FOLDER`)

   ```bash
   mkdir -p $AIRFLOW_HOME/dags
   cp dags/etl_toll_data.py $AIRFLOW_HOME/dags/
   ```

7. **Start Airflow** in separate shells / tmux panes

   ```bash
   # Webserver (port 8080)
   airflow webserver --port 8080
   # Scheduler
   airflow scheduler
   ```

8. **Trigger the DAG**
   *Open [http://localhost:8080](http://localhost:8080) → *DAGs* → toggle **`ETL_toll_data`** → *Trigger Dag*.*

---

## DAG & Task Details

| Task ID              | Operator       | Function                          | Key Logic                                            |
| -------------------- | -------------- | --------------------------------- | ---------------------------------------------------- |
| `download_data`      | PythonOperator | `download_dataset()`              | Streams `.tgz` from IBM Cloud Object Storage         |
| `unzip_data`         | PythonOperator | `untar_dataset()`                 | Safe extraction to staging dir                       |
| `extract_from_csv`   | PythonOperator | `extract_data_from_csv()`         | Picks first 4 cols (rowid → vehicle type)            |
| `extract_from_tsv`   | PythonOperator | `extract_data_from_tsv()`         | Reads tab-separated file, selects axles + plaza info |
| `extract_from_fixed` | PythonOperator | `extract_data_from_fixed_width()` | Reads char 59-67, parses payment code & vehicle code |
| `consolidate_data`   | PythonOperator | `consolidate_data()`              | `pd.concat` (axis=1) → `extracted_data.csv`          |
| `transform_data`     | PythonOperator | `transform_data()`                | Upper-cases `Vehicle type` → `transformed_data.csv`  |

---

## Data Flow

* **Input**: `tolldata.tgz` → expands to
  `vehicle-data.csv`, `tollplaza-data.tsv`, `payment-data.txt`
* **Output (analytics-ready)**:
  `transformed_data.csv` with 9 columns
  *(Rowid, Timestamp, Anonymized Vehicle number, Vehicle type, Number of axles, Tollplaza id, Tollplaza code, Type of Payment code, Vehicle Code).*

---

## Troubleshooting

| Symptom                                              | Likely Cause                                         | Fix                                                                  |
| ---------------------------------------------------- | ---------------------------------------------------- | -------------------------------------------------------------------- |
| `KeyError: '[7] not in index'` in `extract_from_tsv` | DAG is reading an old file with wrong column indexes | Save the DAG again or `touch` the file so Airflow reloads it         |
| `FileNotFoundError` in `untar_dataset`               | Archive not downloaded or wrong path                 | Confirm `$AIRFLOW_HOME/dags/python_etl/staging/tolldata.tgz` exists  |
| Email alerts fail with `ConnectionRefusedError`      | No local SMTP server                                 | Remove `email_on_failure` flags or configure Airflow SMTP connection |

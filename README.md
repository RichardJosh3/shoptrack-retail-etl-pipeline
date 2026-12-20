# ShopTrack Inc. – Automated Retail Sales ETL Pipeline

## Project Overview

ShopTrack Inc. is a retail company that receives daily sales data from three different branches: North, South and West.

This project implements an automated ETL pipeline using Apache Airflow, Python and Pandas to ingest, validate, transform and load daily sales data into a SQLite database.

The workflow is orchestrated using Apache Airflow, reducing manual processing and enabling scheduled execution, monitoring and error handling.

## Business Problem

Previously, sales data from different branches was maintained in separate CSV files. Combining the datasets, validating records and generating aggregated business reports required manual effort and consumed time.

The objective was to automate this process through an Airflow-based ETL pipeline.

## Project Architecture

```mermaid
flowchart TD
    A["North Sales CSV"]
    B["South Sales CSV"]
    C["West Sales CSV"]

    A --> D["Ingest Files"]
    B --> D
    C --> D

    D -->|"File paths via XCom"| E["Validate Data"]

    E -->|"Validated file paths via XCom"| F["Combine and Clean"]

    F --> G["Calculate Revenue and Aggregate"]

    G --> H["Load to Database"]

    H --> I[("SQLite Database<br/>daily_sales_summary")]

This diagram illustrates the complete journey from three source CSV files to the final SQLite database.
### Save and push

```bash

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | ETL implementation and file handling |
| Apache Airflow 3.4.0 | Workflow orchestration and scheduling |
| Pandas | Data cleaning, transformation and aggregation |
| SQLite | Storage of aggregated sales results |
| SQL | Database table creation and data insertion |
| Faker | Synthetic sales data generation |
| Git and GitHub | Version control and project hosting |

## Project Structure

```text
shoptrack-retail-etl-pipeline/
│
├── dags/
│   └── shoptrack_pipeline.py
│
├── scripts/
│   └── generate_data.py
│
├── data/
│   └── landing/
│       ├── sales_north.csv
│       ├── sales_south.csv
│       └── sales_west.csv
│
├── requirements.txt
├── .gitignore
└── README.md
```

Generated processed files, Airflow logs and local database files are excluded from version control.

## Source Data

The pipeline processes three synthetic CSV files representing daily sales transactions from different branches.

| Branch | Original Records |
|---|---:|
| North | 500 |
| South | 400 |
| West | 350 |
| **Total** | **1,250** |

Important columns include:

- `transaction_id`
- `product_name`
- `quantity`
- `unit_price`
- `sale_date`
- `status`

The synthetic dataset is generated using Python, Pandas, Faker and random.

## ETL Workflow

The Airflow DAG consists of four tasks.

### 1. Ingest Files

- Identifies the three source CSV files in the landing directory.
- Checks whether the required files exist.
- Reads the files and captures record counts.
- Passes file paths to the validation task using XCom.

### 2. Validate Data

Performs data-quality checks to identify:

- Duplicate transaction IDs.
- Null values in the quantity column.
- Negative values in the unit_price column.

Invalid records are rejected, and validated datasets are saved separately.

An Airflow Variable named `rejection_threshold` controls the maximum acceptable rejection percentage.

### 3. Combine and Clean

- Reads the validated CSV files.
- Adds branch information.
- Combines datasets using Pandas `concat()`.
- Calculates transaction revenue:

  `Revenue = Quantity × Unit Price`

- Aggregates sales data branch-wise.
- Calculates total revenue and transaction count.
- Generates a daily summary CSV.

### 4. Load to Database

- Reads the aggregated summary CSV.
- Establishes a SQLite database connection.
- Creates the `daily_sales_summary` table if it does not exist.
- Inserts the aggregated records using `executemany()`.
- Uses a composite primary key and `INSERT OR REPLACE` to support idempotent loading.

## Data Quality Results

The validation process produced the following results:

| Branch | Original Records | Rejected | Valid Records |
|---|---:|---:|---:|
| North | 500 | 25 | 475 |
| South | 400 | 20 | 380 |
| West | 350 | 18 | 332 |
| **Total** | **1,250** | **63** | **1,187** |

A total of 1,187 valid transaction records proceeded to the transformation stage.

## Aggregated Results

The pipeline generated the following branch-wise sales summaries:

| Branch | Total Revenue | Transactions |
|---|---:|---:|
| North | 67,459,540.09 | 475 |
| South | 49,232,022.02 | 380 |
| West | 42,079,855.17 | 332 |
| **Total** | **158,771,417.28** | **1,187** |

*Revenue values are based on the synthetic dataset.*

## Database Schema

The final results are stored in the SQLite table:

`daily_sales_summary`

| Column | Data Type | Description |
|---|---|---|
| summary_date | TEXT | Business summary date |
| branch | TEXT | Branch name |
| total_revenue | REAL | Aggregated branch revenue |
| transaction_count | INTEGER | Number of valid transactions |
| pipeline_run_id | TEXT | Airflow DAG run identifier |

The combination of `summary_date` and `branch` forms the composite primary key.

## Error Handling and Reliability

The pipeline incorporates several reliability mechanisms:

- Configurable task retries.
- Retry delay of two minutes.
- Task execution timeout.
- Exception handling and transaction rollback.
- Data-quality rejection thresholds.
- Idempotent database loading.
- Airflow task monitoring and troubleshooting.

## Installation and Execution

### Prerequisites

- Python 3.12
- Apache Airflow 3.4.0
- Git

### 1. Clone the repository

```bash
git clone https://github.com/RichardJosh3/shoptrack-retail-etl-pipeline.git

cd shoptrack-retail-etl-pipeline
```

### 2. Create a virtual environment

```bash
python3.12 -m venv .venv

source .venv/bin/activate
```

### 3. Install dependencies

Install Apache Airflow using its matching constraints file:

```bash
pip install "apache-airflow==3.4.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
```

Then install the remaining project dependencies:

```bash
pip install pandas pendulum faker
```

### 4. Generate the synthetic sales data

```bash
python scripts/generate_data.py
```

This generates the three branch CSV files in `data/landing/`.

### 5. Configure Airflow

Set the Airflow home directory:

```bash
export AIRFLOW_HOME="$(pwd)"
```

Configure the Airflow Variable:

```bash
airflow variables set rejection_threshold 20
```

### 6. Initialise and start Airflow

```bash
airflow standalone
```

Access the Airflow UI at:

`http://localhost:8080`

### 7. Execute the DAG

Locate the DAG:

`shoptrack_daily_pipeline`

Enable it and trigger a DAG run.

Monitor the four tasks through Airflow's Grid View, Graph View and Gantt View.

## Key Learnings

Through this project, I gained practical experience in:

- Building an end-to-end ETL pipeline.
- Developing Airflow DAGs and task dependencies.
- Using XCom for inter-task communication.
- Implementing data-quality validation with Pandas.
- Performing data transformation and aggregation.
- Integrating SQLite with Python.
- Implementing retries, exception handling and idempotency.
- Monitoring and troubleshooting Airflow workflows.

## Author

**Richard Josh**

GitHub: [RichardJosh3](https://github.com/RichardJosh3)

---

*This project uses synthetic retail sales data for learning and demonstration purposes.*

## Airflow Monitoring and Execution

### 1. Grid View – DAG Execution Status

Displays historical DAG runs and individual task execution statuses.

![Airflow Grid View](screenshots/airflow_grid_view.png)

### 2. Graph View – Workflow Dependencies

Visualises the four tasks and their sequential dependencies.

![Airflow Graph View](screenshots/airflow_graph_view.png)

### 3. Gantt View – Task Execution Timeline

Displays task execution durations and helps identify performance bottlenecks.

![Airflow Gantt View](screenshots/airflow_gantt_view.png)

### 4. SQLite Database Output

Shows the final branch-wise aggregated sales summaries stored in SQLite.

![SQLite Database Output](screenshots/sqlite_database_output.png)

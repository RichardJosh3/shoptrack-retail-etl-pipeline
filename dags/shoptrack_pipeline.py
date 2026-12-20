import pendulum
from airflow.sdk import Variable
from airflow.sdk import DAG
from pathlib import Path
import pandas as pd
from airflow.providers.standard.operators.python import PythonOperator
from datetime import timedelta
import sqlite3
from airflow.exceptions import AirflowFailException

PROJECT_DIR = Path(__file__).resolve().parents[1]

default_args = {
    "owner": "shoptrack",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}

def ingest_sales_files():

    landing_path = PROJECT_DIR / "data" / "landing"

    branches = ["north", "south", "west"]

    file_details = {}

    for branch in branches:

        file_path = landing_path / f"sales_{branch}.csv"

        if not file_path.exists():
            raise FileNotFoundError(f"Missing file: {file_path}")

        df = pd.read_csv(file_path)

        print(f"Branch: {branch}")
        print(f"File: {file_path}")
        print(f"Records: {len(df)}")

        file_details[branch] = str(file_path)

    return file_details


def validate_sales_data(**context):

    # Retrieve file paths from the previous task
    file_details = context["ti"].xcom_pull(
        task_ids="ingest_files",
        key="return_value"
    )
    rejection_threshold = int(
    Variable.get("rejection_threshold")
)




    # Create processed directory
    processed_path = PROJECT_DIR / "data" / "processed"

    processed_path.mkdir(parents=True, exist_ok=True)

    validated_files = {}

    # Process each branch independently
    for branch, file_path in file_details.items():

        df = pd.read_csv(file_path)

        initial_count = len(df)


        if initial_count == 0:
            raise AirflowFailException(
                f"No source records found for branch: {branch}"
            )

        # Count data-quality issues
        null_quantity = df["quantity"].isnull().sum()

        negative_price = (df["unit_price"] < 0).sum()

        duplicate_ids = df["transaction_id"].duplicated().sum()

        # Remove invalid records
        df = df.dropna(subset=["quantity"])

        df = df[df["unit_price"] >= 0]

        df = df.drop_duplicates(
            subset=["transaction_id"],
            keep="first"
        )

        if df.empty:
    	    raise AirflowFailException(
                f"No valid records found for branch: {branch}"
        )
        
        # Calculate final counts
        final_count = len(df)

        rejected_count = initial_count - final_count


        rejected_percentage = (rejected_count / initial_count) * 100


        if rejected_percentage > rejection_threshold:
            raise AirflowFailException(
                f"Rejection rate too high for {branch}: "
                f"{rejected_percentage:.2f}%"
            )

        # Save validated dataset
        output_file = processed_path / f"validated_{branch}.csv"

        df.to_csv(output_file, index=False)

        # Log validation results
        print(f"Branch: {branch}")
        print(f"Original records: {initial_count}")
        print(f"Missing quantities: {null_quantity}")
        print(f"Negative prices: {negative_price}")
        print(f"Duplicate transaction IDs: {duplicate_ids}")
        print(f"Rejected records: {rejected_count}")
        print(f"Valid records: {final_count}")

        validated_files[branch] = str(output_file)

    return validated_files



def combine_sales_data(**context):

    # Step 1: Retrieve validated file paths from XCom
    file_details = context["ti"].xcom_pull(
        task_ids="validate_data",
        key="return_value"
    )

    # Step 2: Create an empty list
    dataframes = []

    # Step 3: Read each CSV and add branch information
    for branch, file_path in file_details.items():

        df = pd.read_csv(file_path)

        df["branch"] = branch

        dataframes.append(df)

    # Step 4: Combine all DataFrames
    combined_df = pd.concat(dataframes, ignore_index=True)

    # Step 5: Calculate transaction revenue
    combined_df["revenue"] = (
        combined_df["quantity"] * combined_df["unit_price"]
    )

    # Step 6: Aggregate data branch-wise
    summary_df = combined_df.groupby("branch").agg(
        total_revenue=("revenue", "sum"),
        transaction_count=("transaction_id", "count")
    ).reset_index()

    # Step 7: Create the output directory
    output_folder = (
        Path.home() /
        "dataengineering/projects/shoptrack-pipeline/data/processed"
    )

    output_folder.mkdir(parents=True, exist_ok=True)

    # Step 8: Generate filename using Airflow logical date
    
    dag_run = context["dag_run"]

    data_interval_start = getattr(
        dag_run,
        "data_interval_start",
        None
    )

    if data_interval_start is not None:
        summary_date = data_interval_start
    else:
        summary_date = dag_run.run_after

    date_string = summary_date.strftime("%Y-%m-%d")

    summary_df["summary_date"] = date_string

    output_file = output_folder / f"summary_{date_string}.csv"

    # Step 9: Save the summary
    summary_df.to_csv(output_file, index=False)

    print(f"Summary generated successfully: {output_file}")

    return str(output_file)

def load_to_database(**context):

    # Step 1: Retrieve summary CSV path from XCom
    summary_file = context["ti"].xcom_pull(
        task_ids="combine_and_clean",
        key="return_value"
    )

    # Step 2: Read CSV into DataFrame
    summary_df = pd.read_csv(summary_file)

    # Step 3: Retrieve pipeline metadata
    pipeline_run_id = context["run_id"]

    
    
    summary_date= summary_df["summary_date"].iloc[0]

    # Step 4: Add metadata columns
    
    summary_df["pipeline_run_id"] = pipeline_run_id

    # Step 5: Connect to SQLite database
    db_path = PROJECT_DIR / "data" / "shoptrack.db"

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:

        # Step 6: Create table if it doesn't exist
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS daily_sales_summary (
                summary_date TEXT NOT NULL,
                branch TEXT NOT NULL,
                total_revenue REAL,
                transaction_count INTEGER,
                pipeline_run_id TEXT,
                PRIMARY KEY (summary_date, branch)
            )
        """)

        # Step 7: Arrange columns in SQL insertion order
        summary_df = summary_df[
            [
                "summary_date",
                "branch",
                "total_revenue",
                "transaction_count",
                "pipeline_run_id"
            ]
        ]

        # Step 8: Convert DataFrame rows into tuples
        records = list(
            summary_df.itertuples(index=False, name=None)
        )

        # Step 9: Insert or replace records
        cursor.executemany(
            """
            INSERT OR REPLACE INTO daily_sales_summary
            (summary_date, branch, total_revenue,
             transaction_count, pipeline_run_id)
            VALUES (?, ?, ?, ?, ?)
            """,
            records
        )

        # Step 10: Commit transaction
        conn.commit()

        print(f"Successfully loaded {len(records)} records into SQLite.")

    except Exception as e:
        conn.rollback()
        print(f"Database error: {e}")
        raise


    finally:
        # Step 11: Close database connection
        conn.close()

# Define the DAG
with DAG(
    dag_id="shoptrack_daily_pipeline",

    description="Daily sales ETL pipeline for ShopTrack Inc.",

    schedule="@daily",

    start_date=pendulum.datetime(2026, 12, 10, tz="UTC"),
    catchup=False,

    doc_md="""
    # ShopTrack Daily Sales Pipeline

    This DAG automates the daily sales processing workflow.

    It performs the following operations:

    1. Ingest sales files from North, South and West branches.
    2. Validate incoming sales records.
    3. Combine and clean the datasets.
    4. Load aggregated sales into SQLite.
    """,

    tags=["shoptrack", "ETL", "sales"],
    default_args=default_args
) as dag:

    # Define tasks

    ingest_files = PythonOperator(
        task_id="ingest_files",
	python_callable=ingest_sales_files,
    )

    validate_data = PythonOperator(
    task_id="validate_data",
    python_callable=validate_sales_data,
    )

    combine_and_clean = PythonOperator(
        task_id="combine_and_clean",
    python_callable=combine_sales_data,
    )

    load_to_database = PythonOperator(
        task_id="load_to_database",
    python_callable=load_to_database,
    )

    # Define task dependencies

    ingest_files >> validate_data >> combine_and_clean >> load_to_database

# Import the libraries
from datetime import timedelta
# The DAG object; we'll need this to instantiate a DAG
from airflow.models import DAG
# Operators; you need this to write tasks!
from airflow.operators.python import PythonOperator
# This makes scheduling easy
from airflow.utils.dates import days_ago

import os
import requests
import pandas as pd
import tarfile


default_args = {
    'owner': 'Arian',
    'start_date': days_ago(0),
    'email': ['dummy@gmail.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}
# Define the DAG
dag = DAG(
    'ETL_toll_data',
    default_args=default_args,
    description='Apache Airflow Final Assignment',
    schedule_interval=timedelta(days=1),
    catchup=False,
)


def download_dataset():
    url = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Final%20Assignment/tolldata.tgz"
    destination_folder = "/home/project/airflow/dags/python_etl/staging"
    tgz_file_path = os.path.join(destination_folder, "tolldata.tgz")

    # Create destination folder if it doesn't exist
    os.makedirs(destination_folder, exist_ok=True)

    # Download the file
    response = requests.get(url, stream=True)
    if response.status_code == 200:
        with open(tgz_file_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=1024):
                if chunk:
                    f.write(chunk)
        print("Download complete.")
    else:
        raise Exception(f"Download failed with status code {response.status_code}")





def untar_dataset():
    tgz_file_path = "/home/project/airflow/dags/python_etl/staging/tolldata.tgz"
    extract_path = "/home/project/airflow/dags/python_etl/staging"

    # Check if file exists
    if not os.path.exists(tgz_file_path):
        raise FileNotFoundError(f"{tgz_file_path} does not exist.")

    # Extract the tar.gz file
    if tarfile.is_tarfile(tgz_file_path):
        with tarfile.open(tgz_file_path) as tar:
            tar.extractall(path=extract_path)
        print("Extraction complete.")
    else:
        raise Exception("File is not a valid tar.gz archive.")



def extract_data_from_csv():
    input_csv = "/home/project/airflow/dags/python_etl/staging/vehicle-data.csv"
    output_csv = "/home/project/airflow/dags/python_etl/staging/csv_data.csv"
    
    # Read CSV with no header
    df = pd.read_csv(input_csv, header=None)

    # Select required columns by index
    df_selected = df[[0, 1, 2, 3]]

    # Assign column names
    df_selected.columns = ["Rowid", "Timestamp", "Anonymized Vehicle number", "Vehicle type"]

    # Save the selected data
    df_selected.to_csv(output_csv, index=False)
    print("CSV extraction complete (no header).")



def extract_data_from_tsv():
    input_file  = "/home/project/airflow/dags/python_etl/staging/tollplaza-data.tsv"
    output_file = "/home/project/airflow/dags/python_etl/staging/tsv_data.csv"

    # Read the TSV correctly
    df = pd.read_csv(input_file, sep="\t", header=None,
                     names=["Rowid", "Timestamp", "Anonymized Vehicle number",
                            "Vehicle type", "Number of axles", "Tollplaza id",
                            "Tollplaza code"])

    # Keep the last three columns you need
    df_selected = df[["Number of axles", "Tollplaza id", "Tollplaza code"]]

    df_selected.to_csv(output_file, index=False)
    print("TSV extraction complete.")



def extract_data_from_fixed_width():
    input_path = "/home/project/airflow/dags/python_etl/staging/payment-data.txt"
    output_path = "/home/project/airflow/dags/python_etl/staging/fixed_width_data.csv"

    # Check if file exists
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"{input_path} not found.")

    # Define the correct fixed-width column specs based on character positions
    colspecs = [(58, 61), (62, 67)]  # 59–61 and 63–67 in 1-based index
    column_names = ['Type of Payment code', 'Vehicle Code']

    # Read the fixed-width file
    df = pd.read_fwf(input_path, colspecs=colspecs, header=None, names=column_names)

    # Save to CSV
    df.to_csv(output_path, index=False)
    print("Fixed-width file extraction complete.")





def consolidate_data():
    base_path = "/home/project/airflow/dags/python_etl/staging"

    # Define input paths
    csv_path = os.path.join(base_path, "csv_data.csv")
    tsv_path = os.path.join(base_path, "tsv_data.csv")
    fixed_path = os.path.join(base_path, "fixed_width_data.csv")
    output_path = os.path.join(base_path, "extracted_data.csv")

    # Read all three data files
    df_csv = pd.read_csv(csv_path)
    df_tsv = pd.read_csv(tsv_path)
    df_fixed = pd.read_csv(fixed_path)

    # Concatenate columns side-by-side
    consolidated_df = pd.concat([df_csv, df_tsv, df_fixed], axis=1)

    # Save the consolidated file
    consolidated_df.to_csv(output_path, index=False)
    print("Consolidation complete. Saved as extracted_data.csv.")




def transform_data():
    input_path = "/home/project/airflow/dags/python_etl/staging/extracted_data.csv"
    output_path = "/home/project/airflow/dags/python_etl/staging/transformed_data.csv"

    # Load the extracted data
    df = pd.read_csv(input_path)

    # Transform the 'Vehicle type' column to uppercase
    if 'Vehicle type' in df.columns:
        df['Vehicle type'] = df['Vehicle type'].str.upper()
    else:
        raise KeyError("'Vehicle type' column not found in extracted_data.csv")

    # Save the transformed data
    df.to_csv(output_path, index=False)
    print("Transformation complete. Saved as transformed_data.csv.")



# Define tasks
download_data = PythonOperator(
    task_id='download_data',
    python_callable=download_dataset,
    dag=dag
)

unzip_data = PythonOperator(
    task_id='unzip_data',
    python_callable=untar_dataset,
    dag=dag
)

extract_from_csv = PythonOperator(
    task_id='extract_from_csv',
    python_callable=extract_data_from_csv,
    dag=dag
)

extract_from_tsv = PythonOperator(
    task_id='extract_from_tsv',
    python_callable=extract_data_from_tsv,
    dag=dag
)

extract_from_fixed = PythonOperator(
    task_id='extract_from_fixed',
    python_callable=extract_data_from_fixed_width,
    dag=dag
)

consolidate = PythonOperator(
    task_id='consolidate_data',
    python_callable=consolidate_data,
    dag=dag
)

transform = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag
)




# Task pipeline
# Define task dependencies
download_data >> unzip_data
unzip_data >> [extract_from_csv, extract_from_tsv, extract_from_fixed]
[extract_from_csv, extract_from_tsv, extract_from_fixed] >> consolidate
consolidate >> transform


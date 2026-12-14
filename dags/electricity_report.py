from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os


def generate_report():

    input_file = "/home/Gobii/electricity_monitoring/data/raw/electricity_readings.csv"

    output_file = "/home/Gobii/electricity_monitoring/data/processed/electricity_report.csv"

    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    df = pd.read_csv(input_file)

    df["status"] = df["power_kw"].apply(
        lambda x: "HIGH USAGE" if x > 1.2 else "NORMAL"
    )

    df.to_csv(output_file, index=False)

    print("Electricity report generated successfully!")
    print(df)


with DAG(
    dag_id="electricity_monitoring_dag",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    catchup=False
) as dag:

    report_task = PythonOperator(
        task_id="generate_electricity_report",
        python_callable=generate_report
    )

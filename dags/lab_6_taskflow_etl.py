"""
Lab 6 ETL DAG.

The pipeline uses the TaskFlow API, so every returned Python object is passed
between tasks through Airflow XCom:

1. extract: generate nested JSON-like data.
2. transform: flatten the JSON into tabular records.
3. load: create a pandas DataFrame and print it to task logs.
"""

from __future__ import annotations

from typing import Any

import pendulum
from airflow.sdk import dag, task


TIMEZONE = "Europe/Kyiv"
CURRENT_START_DATE = pendulum.today(TIMEZONE)


def generate_nested_payload() -> dict[str, Any]:
    """Generate nested JSON data for the extract step."""
    return {
        "batch": {
            "id": "lab-6-minutely-batch",
            "run_date": pendulum.now(TIMEZONE).to_date_string(),
            "created_by": {
                "system": "airflow-taskflow",
                "owner": "data-engineering-lab",
            },
            "source": {
                "type": "generated",
                "format": "json",
            },
        },
        "students": [
            {
                "student": {
                    "id": 1,
                    "profile": {
                        "first_name": "Olena",
                        "last_name": "Kovalenko",
                        "group": "DE-61",
                    },
                },
                "course": {
                    "title": "Data Engineering",
                    "lab": {
                        "number": 6,
                        "topic": "Apache Airflow ETL",
                    },
                },
                "result": {
                    "score": 95,
                    "status": "passed",
                },
            },
            {
                "student": {
                    "id": 2,
                    "profile": {
                        "first_name": "Andrii",
                        "last_name": "Melnyk",
                        "group": "DE-61",
                    },
                },
                "course": {
                    "title": "Data Engineering",
                    "lab": {
                        "number": 6,
                        "topic": "Apache Airflow ETL",
                    },
                },
                "result": {
                    "score": 88,
                    "status": "passed",
                },
            },
            {
                "student": {
                    "id": 3,
                    "profile": {
                        "first_name": "Sofiia",
                        "last_name": "Shevchenko",
                        "group": "DE-62",
                    },
                },
                "course": {
                    "title": "Data Engineering",
                    "lab": {
                        "number": 6,
                        "topic": "Apache Airflow ETL",
                    },
                },
                "result": {
                    "score": 91,
                    "status": "passed",
                },
            },
        ],
    }


def flatten_payload(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert nested JSON-like data into flat records."""
    batch = payload["batch"]
    records = []

    for item in payload["students"]:
        student = item["student"]
        profile = student["profile"]
        course = item["course"]
        lab = course["lab"]
        result = item["result"]

        records.append(
            {
                "batch_id": batch["id"],
                "batch_run_date": batch["run_date"],
                "source_type": batch["source"]["type"],
                "source_format": batch["source"]["format"],
                "student_id": student["id"],
                "first_name": profile["first_name"],
                "last_name": profile["last_name"],
                "group": profile["group"],
                "course_title": course["title"],
                "lab_number": lab["number"],
                "lab_topic": lab["topic"],
                "score": result["score"],
                "status": result["status"],
            }
        )

    return records


@dag(
    dag_id="lab_6_minutely_taskflow_etl",
    start_date=CURRENT_START_DATE,
    schedule="* * * * *",
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "data-engineering", "retries": 2},
    tags=["lab_6", "etl", "taskflow"],
)
def lab_6_minutely_taskflow_etl():
    @task
    def extract() -> dict[str, Any]:
        payload = generate_nested_payload()
        print("Generated nested JSON payload:")
        print(payload)
        return payload

    @task
    def transform(payload: dict[str, Any]) -> list[dict[str, Any]]:
        records = flatten_payload(payload)
        print("Flattened records:")
        print(records)
        return records

    @task
    def load(records: list[dict[str, Any]]) -> dict[str, Any]:
        import pandas as pd

        dataframe = pd.DataFrame(records)
        print("Loaded pandas DataFrame:")
        print(dataframe.to_string(index=False))

        return {
            "rows_loaded": len(dataframe),
            "columns": list(dataframe.columns),
        }

    load(transform(extract()))


lab_6_minutely_taskflow_etl()

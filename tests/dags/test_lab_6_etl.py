import pendulum

from dags.lab_6_taskflow_etl import flatten_payload, generate_nested_payload


def test_flatten_payload_reduces_nested_json_to_tabular_records():
    payload = generate_nested_payload()

    records = flatten_payload(payload)

    assert len(records) == 3
    assert records[0] == {
        "batch_id": "lab-6-minutely-batch",
        "batch_run_date": payload["batch"]["run_date"],
        "source_type": "generated",
        "source_format": "json",
        "student_id": 1,
        "first_name": "Olena",
        "last_name": "Kovalenko",
        "group": "DE-61",
        "course_title": "Data Engineering",
        "lab_number": 6,
        "lab_topic": "Apache Airflow ETL",
        "score": 95,
        "status": "passed",
    }


def test_generate_nested_payload_uses_current_kyiv_date():
    payload = generate_nested_payload()

    assert payload["batch"]["run_date"] == pendulum.now("Europe/Kyiv").to_date_string()


def test_flatten_payload_has_only_flat_values():
    records = flatten_payload(generate_nested_payload())

    assert records
    for record in records:
        assert all(not isinstance(value, (dict, list)) for value in record.values())

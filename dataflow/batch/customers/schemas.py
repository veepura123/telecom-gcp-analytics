CUSTOMER_BQ_SCHEMA = {
    "fields": [
        {"name": "customer_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "first_name", "type": "STRING", "mode": "NULLABLE"},
        {"name": "last_name", "type": "STRING", "mode": "NULLABLE"},
        {"name": "email", "type": "STRING", "mode": "NULLABLE"},
        {"name": "phone_number", "type": "STRING", "mode": "NULLABLE"},
        {"name": "ssn", "type": "STRING", "mode": "NULLABLE"},
        {"name": "address", "type": "STRING", "mode": "NULLABLE"},
        {"name": "city", "type": "STRING", "mode": "NULLABLE"},
        {"name": "state", "type": "STRING", "mode": "NULLABLE"},
        {"name": "zip_code", "type": "STRING", "mode": "NULLABLE"},
        {"name": "signup_date", "type": "DATE", "mode": "NULLABLE"},
        {"name": "plan_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "status", "type": "STRING", "mode": "NULLABLE"},
        {"name": "ingestion_ts", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_file", "type": "STRING", "mode": "NULLABLE"},
    ]
}
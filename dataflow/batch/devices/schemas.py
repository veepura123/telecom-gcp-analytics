DEVICE_BQ_SCHEMA = {
    "fields": [
        {"name": "device_id",        "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",      "type": "STRING",    "mode": "REQUIRED"},
        {"name": "imei_hash",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "device_model",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "manufacturer",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "activation_date",  "type": "DATE",      "mode": "NULLABLE"},
        {"name": "ingestion_ts",     "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_file",      "type": "STRING",    "mode": "NULLABLE"},
    ]
}

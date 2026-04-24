SIM_BQ_SCHEMA = {
    "fields": [
        {"name": "sim_id",          "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "iccid_hash",      "type": "STRING",    "mode": "NULLABLE"},
        {"name": "activation_date", "type": "DATE",      "mode": "NULLABLE"},
        {"name": "status",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingestion_ts",    "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_file",     "type": "STRING",    "mode": "NULLABLE"},
    ]
}

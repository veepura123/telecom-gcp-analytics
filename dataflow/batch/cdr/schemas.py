CDR_BQ_SCHEMA = {
    "fields": [
        {"name": "cdr_id",                  "type": "STRING",    "mode": "REQUIRED"},
        {"name": "caller_number",            "type": "STRING",    "mode": "NULLABLE"},
        {"name": "receiver_number",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "call_start_time",          "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "call_duration_seconds",    "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "call_type",                "type": "STRING",    "mode": "NULLABLE"},
        {"name": "cell_tower_id",            "type": "STRING",    "mode": "NULLABLE"},
        {"name": "call_cost",                "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "ingestion_ts",             "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_file",              "type": "STRING",    "mode": "NULLABLE"},
    ]
}

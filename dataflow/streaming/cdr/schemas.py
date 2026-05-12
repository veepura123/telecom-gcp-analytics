STREAMING_CDR_SCHEMA = {
    "fields": [
        {"name": "cdr_id",                "type": "STRING",    "mode": "REQUIRED"},
        {"name": "caller_number",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "receiver_number",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "call_start_time",       "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "call_duration_seconds", "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "call_type",             "type": "STRING",    "mode": "NULLABLE"},
        {"name": "cell_tower_id",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "call_cost",             "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "source",                "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingestion_ts",          "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

STREAMING_CDR_AGG_SCHEMA = {
    "fields": [
        {"name": "window_start",          "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "window_end",            "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "call_type",             "type": "STRING",    "mode": "REQUIRED"},
        {"name": "cell_tower_id",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "total_calls",           "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "total_duration_seconds","type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "total_cost",            "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "unique_callers",        "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "computed_ts",           "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

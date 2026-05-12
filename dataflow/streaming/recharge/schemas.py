STREAMING_RECHARGE_SCHEMA = {
    "fields": [
        {"name": "transaction_id",  "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "amount",          "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "payment_method",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "recharge_date",   "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "status",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "source",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingestion_ts",    "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

STREAMING_AGG_SCHEMA = {
    "fields": [
        {"name": "window_start",             "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "window_end",               "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "payment_method",           "type": "STRING",    "mode": "REQUIRED"},
        {"name": "total_transactions",       "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "successful_transactions",  "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "failed_transactions",      "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "total_revenue",            "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "computed_ts",              "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

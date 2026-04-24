RECHARGE_BQ_SCHEMA = {
    "fields": [
        {"name": "transaction_id",   "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",      "type": "STRING",    "mode": "REQUIRED"},
        {"name": "amount",           "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "payment_method",   "type": "STRING",    "mode": "NULLABLE"},
        {"name": "recharge_date",    "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "status",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingestion_ts",     "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_file",      "type": "STRING",    "mode": "NULLABLE"},
    ]
}

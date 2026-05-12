STREAMING_SMS_SCHEMA = {
    "fields": [
        {"name": "sms_id",           "type": "STRING",    "mode": "REQUIRED"},
        {"name": "sender_number",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "receiver_number",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "sent_at",          "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "message_length",   "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "sms_type",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "status",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "cell_tower_id",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "source",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingestion_ts",     "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

STREAMING_SMS_AGG_SCHEMA = {
    "fields": [
        {"name": "window_start",       "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "window_end",         "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "sms_type",           "type": "STRING",    "mode": "REQUIRED"},
        {"name": "total_sms",          "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "delivered_sms",      "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "failed_sms",         "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "delivery_rate_pct",  "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "avg_message_length", "type": "FLOAT",     "mode": "NULLABLE"},
        {"name": "unique_senders",     "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "computed_ts",        "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}

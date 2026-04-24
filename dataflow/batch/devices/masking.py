import hashlib


def hash_imei(imei: str) -> str | None:
    if not imei:
        return None
    digits = "".join(ch for ch in str(imei) if ch.isdigit())
    return hashlib.sha256(digits.encode("utf-8")).hexdigest()


def mask_device_record(record: dict) -> dict:
    masked = dict(record)
    masked["imei_hash"] = hash_imei(record.get("imei", ""))
    masked.pop("imei", None)
    return masked

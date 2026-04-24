import hashlib


def hash_iccid(iccid: str) -> str | None:
    if not iccid:
        return None
    digits = "".join(ch for ch in str(iccid) if ch.isdigit())
    return hashlib.sha256(digits.encode("utf-8")).hexdigest()


def mask_sim_record(record: dict) -> dict:
    masked = dict(record)
    masked["iccid_hash"] = hash_iccid(record.get("iccid", ""))
    masked.pop("iccid", None)
    return masked

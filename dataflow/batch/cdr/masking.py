def mask_phone(phone: str) -> str:
    if not phone:
        return ""
    digits = "".join(ch for ch in str(phone) if ch.isdigit())
    if len(digits) < 7:
        return "*" * len(digits)
    return f"{digits[:3]}****{digits[-3:]}"


def mask_cdr_record(record: dict) -> dict:
    masked = dict(record)
    masked["caller_number"] = mask_phone(record.get("caller_number", ""))
    masked["receiver_number"] = mask_phone(record.get("receiver_number", ""))
    return masked

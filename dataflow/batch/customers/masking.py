import hashlib


def mask_email(email: str) -> str | None:
    if not email or "@" not in email:
        return None
    name, domain = email.split("@", 1)
    masked_name = name[0] + "***" if len(name) > 1 else "*"
    return f"{masked_name}@{domain}"


def mask_phone(phone: str) -> str | None:
    if not phone:
        return None
    digits = "".join(ch for ch in str(phone) if ch.isdigit())
    if len(digits) < 7:
        return "*" * len(digits)
    return f"{digits[:3]}****{digits[-3:]}"


def hash_ssn(ssn: str) -> str | None:
    if not ssn:
        return None
    return hashlib.sha256(ssn.encode("utf-8")).hexdigest()


def mask_address(address: str) -> str | None:
    if not address:
        return None
    return "REDACTED_ADDRESS"


def mask_customer_record(record: dict) -> dict:
    masked = dict(record)
    masked["email"] = mask_email(record.get("email", ""))
    masked["phone_number"] = mask_phone(record.get("phone_number", ""))
    masked["ssn"] = hash_ssn(record.get("ssn", ""))
    masked["address"] = mask_address(record.get("address", ""))
    return masked
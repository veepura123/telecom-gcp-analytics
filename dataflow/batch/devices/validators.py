from datetime import date

REQUIRED_COLUMNS = {
    "device_id",
    "customer_id",
    "imei",
    "device_model",
    "manufacturer",
    "activation_date",
}


def validate_device_record(record: dict) -> tuple[bool, str]:
    missing = [col for col in REQUIRED_COLUMNS if col not in record]
    if missing:
        return False, f"Missing columns: {', '.join(sorted(missing))}"

    if not record.get("device_id"):
        return False, "device_id is required"

    if not record.get("customer_id"):
        return False, "customer_id is required"

    imei = record.get("imei", "")
    digits = "".join(ch for ch in str(imei) if ch.isdigit())
    if len(digits) != 15:
        return False, f"imei must be 15 digits, got '{imei}'"

    activation_date = record.get("activation_date", "")
    if activation_date:
        try:
            date.fromisoformat(activation_date)
        except ValueError:
            return False, f"activation_date must be YYYY-MM-DD, got '{activation_date}'"

    return True, ""

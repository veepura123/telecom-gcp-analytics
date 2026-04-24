from datetime import date

REQUIRED_COLUMNS = {
    "sim_id",
    "customer_id",
    "iccid",
    "activation_date",
    "status",
}

VALID_STATUSES = {"ACTIVE", "INACTIVE", "BLOCKED"}


def validate_sim_record(record: dict) -> tuple[bool, str]:
    missing = [col for col in REQUIRED_COLUMNS if col not in record]
    if missing:
        return False, f"Missing columns: {', '.join(sorted(missing))}"

    if not record.get("sim_id"):
        return False, "sim_id is required"

    if not record.get("customer_id"):
        return False, "customer_id is required"

    iccid = record.get("iccid", "")
    digits = "".join(ch for ch in str(iccid) if ch.isdigit())
    if not (18 <= len(digits) <= 19):
        return False, f"iccid must be 18-19 digits, got '{iccid}'"

    activation_date = record.get("activation_date", "")
    if activation_date:
        try:
            date.fromisoformat(activation_date)
        except ValueError:
            return False, f"activation_date must be YYYY-MM-DD, got '{activation_date}'"

    status = record.get("status", "").upper()
    if status and status not in VALID_STATUSES:
        return False, f"status must be one of {VALID_STATUSES}, got '{status}'"

    return True, ""

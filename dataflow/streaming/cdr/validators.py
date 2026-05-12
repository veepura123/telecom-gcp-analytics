from datetime import datetime

REQUIRED_FIELDS = {
    "cdr_id", "caller_number", "receiver_number",
    "call_start_time", "call_duration_seconds", "call_type",
    "cell_tower_id", "call_cost",
}
VALID_CALL_TYPES = {"VOICE", "SMS", "DATA"}


def validate_cdr_record(record: dict) -> tuple[bool, str]:
    missing = [f for f in REQUIRED_FIELDS if f not in record]
    if missing:
        return False, f"Missing fields: {', '.join(sorted(missing))}"

    if not record.get("cdr_id"):
        return False, "cdr_id is required"

    if not record.get("caller_number"):
        return False, "caller_number is required"

    if not record.get("receiver_number"):
        return False, "receiver_number is required"

    call_start_time = record.get("call_start_time", "")
    if call_start_time:
        try:
            datetime.fromisoformat(str(call_start_time))
        except ValueError:
            return False, f"call_start_time must be ISO format, got '{call_start_time}'"

    duration = record.get("call_duration_seconds", "")
    if duration not in (None, ""):
        try:
            if int(duration) < 0:
                return False, f"call_duration_seconds must be non-negative, got '{duration}'"
        except (ValueError, TypeError):
            return False, f"call_duration_seconds must be an integer, got '{duration}'"

    call_type = str(record.get("call_type", "")).upper()
    if call_type and call_type not in VALID_CALL_TYPES:
        return False, f"call_type must be one of {VALID_CALL_TYPES}, got '{call_type}'"

    cost = record.get("call_cost", "")
    if cost not in (None, ""):
        try:
            if float(cost) < 0:
                return False, f"call_cost must be non-negative, got '{cost}'"
        except (ValueError, TypeError):
            return False, f"call_cost must be a number, got '{cost}'"

    return True, ""

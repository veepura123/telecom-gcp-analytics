from datetime import datetime

REQUIRED_FIELDS = {"sms_id", "sender_number", "receiver_number", "sent_at", "status"}
VALID_STATUSES = {"DELIVERED", "FAILED", "PENDING"}
VALID_SMS_TYPES = {"P2P", "P2A", "A2P"}  # person-to-person, person-to-app, app-to-person


def validate_sms_record(record: dict) -> tuple[bool, str]:
    missing = [f for f in REQUIRED_FIELDS if f not in record]
    if missing:
        return False, f"Missing fields: {', '.join(sorted(missing))}"

    if not record.get("sms_id"):
        return False, "sms_id is required"

    if not record.get("sender_number"):
        return False, "sender_number is required"

    if not record.get("receiver_number"):
        return False, "receiver_number is required"

    sent_at = record.get("sent_at", "")
    if sent_at:
        try:
            datetime.fromisoformat(str(sent_at))
        except ValueError:
            return False, f"sent_at must be ISO format, got '{sent_at}'"

    status = str(record.get("status", "")).upper()
    if status and status not in VALID_STATUSES:
        return False, f"status must be one of {VALID_STATUSES}, got '{status}'"

    sms_type = str(record.get("sms_type", "")).upper()
    if sms_type and sms_type not in VALID_SMS_TYPES:
        return False, f"sms_type must be one of {VALID_SMS_TYPES}, got '{sms_type}'"

    msg_len = record.get("message_length", "")
    if msg_len not in (None, ""):
        try:
            if int(msg_len) < 0:
                return False, f"message_length must be non-negative, got '{msg_len}'"
        except (ValueError, TypeError):
            return False, f"message_length must be an integer, got '{msg_len}'"

    return True, ""

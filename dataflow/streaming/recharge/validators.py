from datetime import datetime

REQUIRED_FIELDS = {"transaction_id", "customer_id", "amount", "payment_method", "recharge_date", "status"}
VALID_STATUSES = {"SUCCESS", "FAILED", "PENDING"}
VALID_PAYMENT_METHODS = {"WALLET", "BANK_TRANSFER", "CREDIT_CARD", "DEBIT_CARD", "UPI", "CARD"}


def validate_recharge_record(record: dict) -> tuple[bool, str]:
    missing = [f for f in REQUIRED_FIELDS if f not in record]
    if missing:
        return False, f"Missing fields: {', '.join(sorted(missing))}"

    if not record.get("transaction_id"):
        return False, "transaction_id is required"

    if not record.get("customer_id"):
        return False, "customer_id is required"

    amount = record.get("amount", "")
    if amount not in (None, ""):
        try:
            if float(amount) <= 0:
                return False, f"amount must be positive, got '{amount}'"
        except (ValueError, TypeError):
            return False, f"amount must be a number, got '{amount}'"

    recharge_date = record.get("recharge_date", "")
    if recharge_date:
        try:
            datetime.fromisoformat(str(recharge_date))
        except ValueError:
            return False, f"recharge_date must be ISO format, got '{recharge_date}'"

    status = str(record.get("status", "")).upper()
    if status and status not in VALID_STATUSES:
        return False, f"status must be one of {VALID_STATUSES}, got '{status}'"

    payment_method = str(record.get("payment_method", "")).upper()
    if payment_method and payment_method not in VALID_PAYMENT_METHODS:
        return False, f"payment_method must be one of {VALID_PAYMENT_METHODS}, got '{payment_method}'"

    return True, ""

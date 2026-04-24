REQUIRED_COLUMNS = {
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "phone_number",
    "ssn",
    "address",
    "city",
    "state",
    "zip_code",
    "signup_date",
    "plan_type",
    "status",
}


def validate_customer_record(record: dict) -> tuple[bool, str]:
    missing = [col for col in REQUIRED_COLUMNS if col not in record]
    if missing:
        return False, f"Missing columns: {', '.join(sorted(missing))}"

    if not record.get("customer_id"):
        return False, "customer_id is required"

    if not record.get("email"):
        return False, "email is required"

    if not record.get("phone_number"):
        return False, "phone_number is required"

    if not record.get("signup_date"):
        return False, "signup_date is required"

    return True, ""
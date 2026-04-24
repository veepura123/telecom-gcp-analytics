import pandas as pd
import random
from faker import Faker
from pathlib import Path

fake = Faker()

NUM_CUSTOMERS = 1000
NUM_CDR = 5000
NUM_RECHARGES = 2000

def rand_phone():
    return f"{random.randint(200,999)}{random.randint(200,999)}{random.randint(1000,9999)}"

def generate_customers():
    rows = []
    for i in range(1, NUM_CUSTOMERS + 1):
        rows.append({
            "customer_id": f"CUST{i:05d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.email(),
            "phone_number": rand_phone(),
            "ssn": fake.ssn(),
            "address": fake.street_address(),
            "city": fake.city(),
            "state": fake.state_abbr(),
            "zip_code": fake.zipcode(),
            "signup_date": fake.date_between(start_date="-3y", end_date="today"),
            "plan_type": random.choice(["PREPAID", "POSTPAID"]),
            "status": random.choice(["ACTIVE", "SUSPENDED", "INACTIVE"])
        })
    return pd.DataFrame(rows)

def generate_devices():
    rows = []
    for i in range(1, NUM_CUSTOMERS + 1):
        rows.append({
            "device_id": f"DEV{i:05d}",
            "customer_id": f"CUST{i:05d}",
            "imei": "".join(str(random.randint(0, 9)) for _ in range(15)),
            "device_model": random.choice(["iPhone 14", "Samsung S23", "Pixel 8", "Moto G"]),
            "manufacturer": random.choice(["Apple", "Samsung", "Google", "Motorola"]),
            "activation_date": fake.date_between(start_date="-2y", end_date="today")
        })
    return pd.DataFrame(rows)

def generate_sim_cards():
    rows = []
    for i in range(1, NUM_CUSTOMERS + 1):
        rows.append({
            "sim_id": f"SIM{i:05d}",
            "customer_id": f"CUST{i:05d}",
            "iccid": "".join([str(random.randint(0, 9)) for _ in range(19)]),
            "activation_date": fake.date_between(start_date="-2y", end_date="today"),
            "status": random.choice(["ACTIVE", "INACTIVE", "BLOCKED"])
        })
    return pd.DataFrame(rows)

def generate_cdr(customer_phones: list[str]):
    rows = []
    for i in range(1, NUM_CDR + 1):
        rows.append({
            "cdr_id": f"CDR{i:07d}",
            "caller_number": random.choice(customer_phones),
            "receiver_number": random.choice(customer_phones),
            "call_start_time": fake.date_time_between(start_date="-30d", end_date="now"),
            "call_duration_seconds": random.randint(5, 3600),
            "call_type": random.choice(["VOICE", "SMS"]),
            "cell_tower_id": f"TOWER_{random.randint(100,999)}",
            "call_cost": round(random.uniform(0.01, 5.00), 2)
        })
    return pd.DataFrame(rows)

def generate_recharges():
    rows = []
    for i in range(1, NUM_RECHARGES + 1):
        rows.append({
            "transaction_id": f"TXN{i:06d}",
            "customer_id": f"CUST{random.randint(1, NUM_CUSTOMERS):05d}",
            "amount": random.choice([10, 20, 25, 30, 50, 75, 100]),
            "payment_method": random.choice(["CARD", "UPI", "BANK_TRANSFER", "WALLET"]),
            "recharge_date": fake.date_time_between(start_date="-90d", end_date="now"),
            "status": random.choice(["SUCCESS", "FAILED"])
        })
    return pd.DataFrame(rows)

if __name__ == "__main__":
    out = Path("data/sample_batch")
    out.mkdir(parents=True, exist_ok=True)

    customers_df = generate_customers()
    customers_df.to_csv(out / "customers.csv", index=False)
    generate_devices().to_csv(out / "devices.csv", index=False)
    generate_sim_cards().to_csv(out / "sim_cards.csv", index=False)
    generate_cdr(customers_df["phone_number"].tolist()).to_csv(out / "cdr.csv", index=False)
    generate_recharges().to_csv(out / "recharge.csv", index=False)

    print("Synthetic telecom data generated successfully.")
    print(f"Files saved in: {out.resolve()}")
    
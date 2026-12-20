import pandas as pd
import random
import os

from faker import Faker

# Initialize Faker
fake = Faker()

# Ensure reproducible synthetic data
Faker.seed(42)
random.seed(42)

# Get project directory
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Landing directory
LANDING_DIR = os.path.join(PROJECT_DIR, "data", "landing")

# Create landing directory if it doesn't exist
os.makedirs(LANDING_DIR, exist_ok=True)


def generate_sales_data(branch, row_count):

    products = [
        "Laptop",
        "Mouse",
        "Keyboard",
        "Monitor",
        "Headphones",
        "Mobile",
        "Tablet",
        "Printer",
        "Webcam",
        "Speaker"
    ]

    records = []

    # Generate valid transactions first
    for i in range(row_count):

        record = {
            "transaction_id": f"{branch[:3].upper()}-{i+1001}",
            "product_name": random.choice(products),
            "quantity": random.randint(1, 10),
            "unit_price": round(random.uniform(100, 50000), 2),
            "sale_date": fake.date_between(
                start_date="-2d",
                end_date="-1d"
            ).isoformat(),
            "status": random.choice(
                ["Completed", "Completed", "Completed", "Returned"]
            )
        }

        records.append(record)

    df = pd.DataFrame(records)

    # Introduce approximately 5% data quality issues
    issue_count = round(row_count * 0.05)

    issue_indices = random.sample(
        range(row_count),
        issue_count
    )

    # Divide the selected rows into three issue categories
    null_count = issue_count // 3
    negative_count = issue_count // 3
    duplicate_count = issue_count - null_count - negative_count

    null_indices = issue_indices[:null_count]

    negative_indices = issue_indices[
        null_count:null_count + negative_count
    ]

    duplicate_indices = issue_indices[
        null_count + negative_count:
    ]

    # Issue 1: Missing quantity
    df.loc[null_indices, "quantity"] = None

    # Issue 2: Negative unit price
    df.loc[negative_indices, "unit_price"] = -100

    # Issue 3: Duplicate transaction IDs
    for idx in duplicate_indices:

        df.loc[idx, "transaction_id"] = df.loc[
            idx - 1, "transaction_id"
        ]

    # Save CSV file
    filename = f"sales_{branch.lower()}.csv"

    filepath = os.path.join(LANDING_DIR, filename)

    df.to_csv(filepath, index=False)

    print(f"\nGenerated: {filename}")
    print(f"Total records: {len(df)}")
    print(f"Null quantities: {df['quantity'].isna().sum()}")
    print(f"Negative prices: {(df['unit_price'] < 0).sum()}")
    print(
        f"Duplicate transaction IDs: "
        f"{df['transaction_id'].duplicated().sum()}"
    )

    return df


# Generate all three branch datasets
generate_sales_data("North", 500)

generate_sales_data("South", 400)

generate_sales_data("West", 350)

print("\nAll sales datasets generated successfully!")

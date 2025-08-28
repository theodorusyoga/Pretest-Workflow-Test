from prefect import flow, task
import random

@task
def get_customer_ids() -> list[str]:
    # Fetch customer IDs from a database or API
    # log
    print("Fetching customer IDs...")
    customer_ids = [f"customer{n}" for n in random.choices(range(100), k=10)]
    print(f"Fetched customer IDs: {customer_ids}")
    return customer_ids

@task
def process_customer(customer_id: str) -> str:
    # Process a single customer
    result = f"Processed {customer_id}"
    print(result)
    return result

@flow
def main() -> list[str]:
    customer_ids = get_customer_ids()
    # Map the process_customer task across all customer IDs
    results = process_customer.map(customer_ids)
    return results


if __name__ == "__main__":
    main()
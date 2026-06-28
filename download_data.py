import argparse
import shutil
from pathlib import Path

import kagglehub


DATASET_HANDLE = "olistbr/brazilian-ecommerce"
BASE_DIR = Path(__file__).resolve().parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"

EXPECTED_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]


def copy_csv_files(download_dir, force=False):
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
    download_dir = Path(download_dir)
    copied_files = []

    for file_name in EXPECTED_FILES:
        source = download_dir / file_name
        destination = RAW_DATA_DIR / file_name

        if not source.exists():
            raise FileNotFoundError(f"Nie znaleziono pliku w datasecie: {file_name}")

        if destination.exists() and not force:
            copied_files.append(destination)
            continue

        shutil.copy2(source, destination)
        copied_files.append(destination)

    return copied_files


def main():
    parser = argparse.ArgumentParser(description="Pobieranie datasetu Olist z Kaggle.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Nadpisz lokalne pliki CSV, jesli juz istnieja.",
    )
    args = parser.parse_args()

    download_path = kagglehub.dataset_download(DATASET_HANDLE)
    copied_files = copy_csv_files(download_path, force=args.force)

    print(f"Pobrano dataset Kaggle: {DATASET_HANDLE}")
    print(f"Katalog zrodlowy Kaggle cache: {download_path}")
    print(f"Pliki CSV zapisane w: {RAW_DATA_DIR.relative_to(BASE_DIR)}")
    for path in copied_files:
        size_mb = path.stat().st_size / (1024 * 1024)
        print(f"- {path.name}: {size_mb:.2f} MB")


if __name__ == "__main__":
    main()

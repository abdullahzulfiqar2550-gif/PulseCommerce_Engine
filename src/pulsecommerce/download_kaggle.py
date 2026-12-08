from pathlib import Path

import kagglehub
from kagglehub import KaggleDatasetAdapter

from pulsecommerce.config import PROJECT_ROOT

DATASET = "akshayshirol/e-commerce-customer-order-dataset"
DATASET_FILE = "Ecommerce_2000.csv"


def download_csv() -> Path:
    dataframe = kagglehub.dataset_load(
        KaggleDatasetAdapter.PANDAS,
        DATASET,
        DATASET_FILE,
    )
    destination = PROJECT_ROOT / "data" / "inbox" / DATASET_FILE
    destination.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_csv(destination, index=False)
    return destination


if __name__ == "__main__":
    print("Downloaded dataset to:", download_csv())

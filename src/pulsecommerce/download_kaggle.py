import shutil
from pathlib import Path
from tempfile import NamedTemporaryFile

import kagglehub

from pulsecommerce.config import PROJECT_ROOT

DATASET = "akshayshirol/e-commerce-customer-order-dataset"
DATASET_FILE = "Ecommerce_2000.csv"


def download_csv() -> Path:
    source = Path(kagglehub.dataset_download(DATASET, path=DATASET_FILE))
    destination = PROJECT_ROOT / "data" / "inbox" / DATASET_FILE
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, suffix=".tmp", delete=False) as handle:
        temporary_path = Path(handle.name)
    try:
        shutil.copyfile(source, temporary_path)
        temporary_path.replace(destination)
    finally:
        temporary_path.unlink(missing_ok=True)
    return destination


if __name__ == "__main__":
    print("Downloaded dataset to:", download_csv())

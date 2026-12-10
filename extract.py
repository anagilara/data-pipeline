from pathlib import Path

import pandas as pd


def extract(csv_path: str | Path = "transacciones.csv") -> pd.DataFrame:
    """Lee el archivo CSV de transacciones."""
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"No existe el archivo: {path}")
    return pd.read_csv(path)

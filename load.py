import sqlite3
from pathlib import Path

import pandas as pd


def load(
    transacciones: pd.DataFrame,
    db_path: str | Path = "bcp.db",
) -> int:
    """Carga las transacciones en SQLite y reemplaza la tabla existente."""
    path = Path(db_path)
    with sqlite3.connect(path) as connection:
        transacciones.to_sql(
            "transacciones",
            connection,
            if_exists="replace",
            index=False,
        )
        loaded_rows = pd.read_sql_query(
            "SELECT COUNT(*) AS total FROM transacciones",
            connection,
        ).iloc[0]["total"]
    return int(loaded_rows)

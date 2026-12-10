from pathlib import Path

import pandas as pd
import pandera.pandas as pa

TRANSACCIONES_SCHEMA = pa.DataFrameSchema(
    {
        "id": pa.Column(pa.Int64),
        "fecha": pa.Column(pa.String, nullable=True),
        "cuenta": pa.Column(pa.String, nullable=True),
        "monto": pa.Column(pa.Float64, nullable=True),
        "moneda": pa.Column(pa.String, nullable=True),
        "canal": pa.Column(pa.String, nullable=True),
    },
    strict=True,
)


def extract(csv_path: str | Path = "transacciones.csv") -> pd.DataFrame:
    """Lee y valida el esquema del archivo CSV de transacciones."""
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"No existe el archivo: {path}")
    transacciones = pd.read_csv(path)
    return TRANSACCIONES_SCHEMA.validate(transacciones)

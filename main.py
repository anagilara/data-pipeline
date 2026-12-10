import sqlite3

import pandas as pd

from extract import extract
from load import load
from transform import transform


def main() -> None:
    datos = extract("transacciones.csv")
    datos_limpios = transform(datos, tipo_cambio=0.29)
    total = load(datos_limpios, "bcp.db")
    print(f"Filas cargadas: {total}")

    with sqlite3.connect("bcp.db") as connection:
        columnas = pd.read_sql_query(
            "PRAGMA table_info(transacciones)",
            connection,
        )
        print("Columnas de la tabla transacciones:")
        print(columnas[["name", "type"]].to_string(index=False))

        primeras_filas = pd.read_sql_query(
            "SELECT * FROM transacciones LIMIT 5",
            connection,
        )
        print("Primeras 5 filas:")
        print(primeras_filas.to_string(index=False))


if __name__ == "__main__":
    main()

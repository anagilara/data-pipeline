import pandas as pd


def transform(
    transacciones: pd.DataFrame,
    tipo_cambio: float = 0.29,
    *,
    tipo_cambio_pen_usd: float | None = None,
) -> pd.DataFrame:
    """Limpia y enriquece las transacciones."""
    if tipo_cambio_pen_usd is not None:
        tipo_cambio = tipo_cambio_pen_usd

    resultado = transacciones.dropna().drop_duplicates().copy()
    resultado["monto_usd"] = resultado["monto"].astype(float)

    es_pen = resultado["moneda"].astype(str).str.upper().eq("PEN")
    resultado.loc[es_pen, "monto_usd"] = (
        resultado.loc[es_pen, "monto"].astype(float) * tipo_cambio
    )
    resultado["monto_usd"] = resultado["monto_usd"].round(2)

    resultado["categoria"] = "Baja"
    resultado.loc[resultado["monto"] > 5000, "categoria"] = "Media"
    resultado.loc[resultado["monto"] > 10000, "categoria"] = "Alta"
    resultado["flag_alerta"] = (
        resultado["monto"] > 10000
    ).astype(int)

    return resultado

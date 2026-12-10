from __future__ import annotations

import logging
import re

import pandas as pd

try:
    from pyspark.sql import DataFrame as SparkDataFrame
    from pyspark.sql import functions as F
except ModuleNotFoundError:
    SparkDataFrame = None
    F = None

logger = logging.getLogger(__name__)

CODIGOS_CANALES = {
    "banca movil": "BM",
    "banca móvil": "BM",
    "agente": "AG",
    "ventanilla": "VE",
}


def validar_cuenta(cuenta: str | None) -> bool:
    """Valida cuentas con formato CTA seguido de cuatro dígitos."""
    return (
        isinstance(cuenta, str)
        and re.fullmatch(r"CTA-\d{4}", cuenta.strip()) is not None
    )


def total_por_cuenta_y_mes(transacciones: SparkDataFrame) -> SparkDataFrame:
    """Calcula el total transaccionado por cuenta y mes.

    Agrupa las transacciones por ``cuenta`` y por el mes derivado de ``fecha``
    con el formato ``yyyy-MM``. La suma de ``monto`` se expone en la columna
    ``total_transaccionado``.

    Args:
        transacciones: DataFrame de PySpark que contiene las columnas ``cuenta``,
            ``fecha`` y ``monto``.

    Returns:
        Un DataFrame de PySpark con las columnas ``cuenta``, ``mes`` y
        ``total_transaccionado``.

    Raises:
        RuntimeError: Si PySpark no está instalado.
    """
    _require_pyspark()
    assert F is not None
    return transacciones.groupBy(
        "cuenta",
        F.date_format(F.to_date("fecha"), "yyyy-MM").alias("mes"),
    ).agg(F.sum("monto").alias("total_transaccionado"))


def _require_pyspark() -> None:
    if SparkDataFrame is None or F is None:
        raise RuntimeError(
            "PySpark no está instalado; instálelo para procesar SparkDataFrame"
        )


def limpiar(transacciones: pd.DataFrame) -> pd.DataFrame:
    """Normaliza fechas, canales y elimina montos negativos."""
    resultado = transacciones.copy()
    resultado["fecha"] = pd.to_datetime(
        resultado["fecha"],
        format="mixed",
        errors="raise",
    ).dt.strftime("%Y-%m-%d")
    resultado["monto"] = pd.to_numeric(
        resultado["monto"],
        errors="raise",
    )

    if "canal" in resultado:
        canales_normalizados = (
            resultado["canal"].astype("string").str.strip().str.casefold()
        )
        resultado["canal"] = (
            canales_normalizados.map(CODIGOS_CANALES).fillna(
                resultado["canal"]
            )
        )

    filas_iniciales = len(resultado)
    resultado = resultado.loc[~resultado["monto"].lt(0)].copy()
    filas_descartadas = filas_iniciales - len(resultado)
    logger.info(
        "Filas descartadas por monto negativo: %d",
        filas_descartadas,
    )
    return resultado



def limpiar_spark(transacciones: SparkDataFrame) -> SparkDataFrame:
    """Normaliza fechas y canales y elimina transacciones con monto negativo."""
    _require_pyspark()
    assert SparkDataFrame is not None and F is not None

    resultado = transacciones

    fecha_original = F.col("fecha")
    parsear_fecha = (
        F.try_to_date
        if hasattr(F, "try_to_date")
        else F.to_date
    )
    fecha_normalizada = F.coalesce(
        parsear_fecha(fecha_original, "yyyy-MM-dd"),
        parsear_fecha(fecha_original, "yyyy/MM/dd"),
        parsear_fecha(fecha_original, "dd/MM/yyyy"),
        parsear_fecha(fecha_original, "MM/dd/yyyy"),
        parsear_fecha(fecha_original, "dd-MM-yyyy"),
        parsear_fecha(fecha_original, "yyyyMMdd"),
    )

    invalidas = resultado.filter(
        fecha_original.isNotNull() & fecha_normalizada.isNull()
    ).limit(1)
    if invalidas.count() > 0:
        raise ValueError("El campo fecha contiene un valor no válido")

    resultado = resultado.withColumn(
        "fecha",
        F.date_format(fecha_normalizada, "yyyy-MM-dd"),
    )

    monto_original = F.col("monto")
    monto_normalizado = (
        F.try_cast(monto_original, "double")
        if hasattr(F, "try_cast")
        else monto_original.cast("double")
    )
    montos_invalidos = resultado.filter(
        monto_original.isNotNull() & monto_normalizado.isNull()
    ).limit(1)
    if montos_invalidos.count() > 0:
        raise ValueError("El campo monto contiene un valor no válido")

    resultado = resultado.withColumn("monto", monto_normalizado)

    if "canal" in resultado.columns:
        canal_normalizado = F.lower(F.trim(F.col("canal")))
        resultado = resultado.withColumn(
            "canal",
            F.when(canal_normalizado == "banca movil", "BM")
            .when(canal_normalizado == "banca móvil", "BM")
            .when(canal_normalizado == "agente", "AG")
            .when(canal_normalizado == "ventanilla", "VE")
            .otherwise(F.col("canal")),
        )

    filas_iniciales = resultado.count()
    resultado = resultado.filter(
        F.col("monto").isNull() | (F.col("monto") >= 0)
    )
    filas_descartadas = filas_iniciales - resultado.count()
    logger.info(
        "Filas descartadas por monto negativo: %d",
        filas_descartadas,
    )

    return resultado


def transform(
    transacciones: pd.DataFrame,
    tipo_cambio: float = 0.29,
    *,
    tipo_cambio_pen_usd: float | None = None,
) -> pd.DataFrame:
    """Limpia y enriquece las transacciones."""
    if tipo_cambio_pen_usd is not None:
        tipo_cambio = tipo_cambio_pen_usd

    resultado = limpiar(transacciones).dropna().drop_duplicates()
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

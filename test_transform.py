import unittest

import pandas as pd
import pytest

from transform import limpiar, limpiar_spark, validar_cuenta


class LimpiarTest(unittest.TestCase):
    def test_validar_cuenta_acepta_el_formato_esperado(self) -> None:
        self.assertTrue(validar_cuenta("CTA-0001"))
        self.assertTrue(validar_cuenta(" CTA-1234 "))
        self.assertFalse(validar_cuenta("1234"))
        self.assertFalse(validar_cuenta("CTA-123"))
        self.assertFalse(validar_cuenta(None))

    def test_normaliza_fecha_descarta_negativos_y_registra_cantidad(self) -> None:
        transacciones = pd.DataFrame(
            {
                "fecha": ["15/01/2025", "2025-01-16", "17/01/2025"],
                "monto": [100, -25, "0"],
            }
        )

        with self.assertLogs("transform", level="INFO") as logs:
            resultado = limpiar(transacciones)

        self.assertEqual(
            resultado["fecha"].tolist(),
            ["2025-01-15", "2025-01-17"],
        )
        self.assertEqual(resultado["monto"].tolist(), [100, 0])
        self.assertIn("Filas descartadas por monto negativo: 1", logs.output[0])
        self.assertEqual(len(transacciones), 3)

    def test_no_descarta_montos_ausentes_como_negativos(self) -> None:
        transacciones = pd.DataFrame(
            {
                "fecha": ["2025-01-15"],
                "monto": [None],
            }
        )

        with self.assertLogs("transform", level="INFO") as logs:
            resultado = limpiar(transacciones)

        self.assertTrue(resultado["monto"].isna().all())
        self.assertIn("Filas descartadas por monto negativo: 0", logs.output[0])

    def test_convierte_canales_a_codigos(self) -> None:
        transacciones = pd.DataFrame(
            {
                "fecha": ["2025-01-15"] * 4,
                "monto": [10, 20, 30, 40],
                "canal": ["Banca Móvil", " agente ", "VENTANILLA", "app"],
            }
        )

        with self.assertLogs("transform", level="INFO"):
            resultado = limpiar(transacciones)

        self.assertEqual(
            resultado["canal"].tolist(),
            ["BM", "AG", "VE", "app"],
        )


@pytest.fixture(scope="module")
def spark_session():
    pyspark = pytest.importorskip("pyspark")
    spark = (
        pyspark.sql.SparkSession.builder.master("local[1]")
        .appName("limpiar-spark-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_limpiar_spark_conserva_nulos(spark_session) -> None:
    transacciones = spark_session.createDataFrame(
        [
            ("2025-01-15", 100.0, None),
            (None, None, "CTA-0002"),
        ],
        ["fecha", "monto", "cuenta"],
    )

    resultado = limpiar_spark(transacciones)
    filas = resultado.collect()

    assert filas[0]["cuenta"] is None
    assert filas[0]["monto"] == 100.0
    assert filas[1]["fecha"] is None
    assert filas[1]["monto"] is None


def test_limpiar_spark_conserva_filas_duplicadas(spark_session) -> None:
    transacciones = spark_session.createDataFrame(
        [
            ("2025-01-15", 100.0),
            ("2025-01-15", 100.0),
        ],
        ["fecha", "monto"],
    )

    resultado = limpiar_spark(transacciones)

    assert resultado.count() == 2


def test_limpiar_spark_descarta_montos_negativos(spark_session) -> None:
    transacciones = spark_session.createDataFrame(
        [
            ("2025-01-15", 100.0),
            ("2025-01-16", -25.0),
            ("2025-01-17", None),
        ],
        ["fecha", "monto"],
    )

    resultado = limpiar_spark(transacciones)

    filas = resultado.collect()

    assert sorted(fila["monto"] for fila in filas if fila["monto"] is not None) == [
        100.0
    ]
    assert sum(fila["monto"] is None for fila in filas) == 1


def test_limpiar_spark_rechaza_fecha_invalida(spark_session) -> None:
    transacciones = spark_session.createDataFrame(
        [("fecha-invalida", 100.0)],
        ["fecha", "monto"],
    )

    with pytest.raises(
        ValueError,
        match="El campo fecha contiene un valor no válido",
    ):
        limpiar_spark(transacciones)


if __name__ == "__main__":
    unittest.main()

import unittest

import pandas as pd

from transform import limpiar, validar_cuenta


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


if __name__ == "__main__":
    unittest.main()

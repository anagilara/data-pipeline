import tempfile
import unittest
from pathlib import Path

import pandera.errors as pa_errors

from extract import extract


class ExtractTest(unittest.TestCase):
    def test_extract_valida_columnas_y_tipos_esperados(self) -> None:
        contenido = "\n".join(
            [
                "id,fecha,cuenta,monto,moneda,canal",
                "1,2025-01-01,CTA-0001,100.5,PEN,app",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "transacciones.csv"
            path.write_text(contenido, encoding="utf-8")

            resultado = extract(path)

        self.assertEqual(
            resultado.columns.tolist(),
            ["id", "fecha", "cuenta", "monto", "moneda", "canal"],
        )
        self.assertEqual(resultado["id"].dtype.kind, "i")
        self.assertEqual(resultado["monto"].dtype.kind, "f")

    def test_extract_falla_si_falta_una_columna_esperada(self) -> None:
        contenido = "\n".join(
            [
                "id,fecha,cuenta,monto,moneda",
                "1,2025-01-01,CTA-0001,100.5,PEN",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "transacciones.csv"
            path.write_text(contenido, encoding="utf-8")

            with self.assertRaises(pa_errors.SchemaError):
                extract(path)

    def test_extract_falla_si_monto_no_es_numerico(self) -> None:
        contenido = "\n".join(
            [
                "id,fecha,cuenta,monto,moneda,canal",
                "1,2025-01-01,CTA-0001,monto_invalido,PEN,app",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "transacciones.csv"
            path.write_text(contenido, encoding="utf-8")

            with self.assertRaises(pa_errors.SchemaError):
                extract(path)

    def test_extract_falla_si_fecha_es_nula(self) -> None:
        contenido = "\n".join(
            [
                "id,fecha,cuenta,monto,moneda,canal",
                "1,,CTA-0001,100.5,PEN,app",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "transacciones.csv"
            path.write_text(contenido, encoding="utf-8")

            with self.assertRaises(pa_errors.SchemaError):
                extract(path)

    def test_extract_acepta_nulos_en_columnas_de_datos(self) -> None:
        contenido = "\n".join(
            [
                "id,fecha,cuenta,monto,moneda,canal",
                "1,2025-01-01,CTA-0001,,PEN,app",
                "2,2025-01-02,,,USD,",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp_dir:
            path = Path(tmp_dir) / "transacciones.csv"
            path.write_text(contenido, encoding="utf-8")

            resultado = extract(path)

        self.assertTrue(resultado["monto"].isna().all())
        self.assertEqual(resultado["cuenta"].isna().sum(), 1)


if __name__ == "__main__":
    unittest.main()

import gc
import json
import tempfile
import unittest
from pathlib import Path

import lab


class LabIntegrationTest(unittest.TestCase):
    def test_fluxo_completo_e_reexecucao(self):
        with tempfile.TemporaryDirectory() as tmp:
            lab.STATE = Path(tmp)
            lab.STORAGE = "local"
            lab.bronze("base")
            self.assertEqual(lab.silver("base")["total"], 50)
            cat = lab.catalog()
            before = cat.load_table(lab.TABLE).current_snapshot().snapshot_id

            lab.bronze("coluna_nova")
            with self.assertRaisesRegex(ValueError, "aprovação"):
                lab.silver("coluna_nova")
            self.assertEqual(cat.load_table(lab.TABLE).current_snapshot().snapshot_id, before)
            self.assertEqual(lab.silver("coluna_nova", True)["total"], 100)
            table = cat.load_table(lab.TABLE)
            rows = table.scan().to_arrow().to_pylist()
            self.assertEqual(sum(r["origem_coleta"] is None for r in rows), 50)
            self.assertEqual(sum(r["origem_coleta"] == "simulada" for r in rows), 50)

            lab.bronze("tipo")
            self.assertEqual(lab.silver("tipo"), {"validos": 49, "rejeitados": 1, "total": 149})
            q = json.loads(lab.get("quarentena/tipo.jsonl").decode().strip())
            self.assertEqual(q["registro"]["record_id"], 101)
            self.assertEqual(lab.silver("tipo")["total"], 149)

            for scenario in ("removida", "renomeada"):
                lab.bronze(scenario)
                with self.assertRaisesRegex(ValueError, "campos obrigatórios"):
                    lab.silver(scenario)
                q = json.loads(lab.get(f"quarentena/{scenario}.jsonl").decode().strip())
                self.assertIn("species", q["campos"])
            self.assertEqual(cat.load_table(lab.TABLE).scan().to_arrow().num_rows, 149)
            cat.engine.dispose()
            del cat, table
            gc.collect()  # Fecha conexões SQLite dos catálogos descartados antes de limpar no Windows.


if __name__ == "__main__":
    unittest.main()

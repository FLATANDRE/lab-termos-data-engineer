import hashlib
from pathlib import Path
import unittest

from backpressure import run_queue, experiment


class FilaTest(unittest.TestCase):
    def test_limitada_sem_perda(self):
        result = run_queue([["amostra"]], limit=3, items=40, delay=0.001, payload_size=512)
        self.assertEqual(result["consumidas"], 40)
        self.assertLessEqual(result["pico_fila_amostrado"], 3)
        self.assertGreater(result["tempo_produtor_em_put_s"], 0)

    def test_ilimitada_sem_perda(self):
        result = run_queue([["amostra"]], limit=0, items=40, delay=0.001, payload_size=512)
        self.assertEqual(result["consumidas"], 40)
        self.assertEqual(result["limite_fila"], 0)

    def test_conjunto_publico(self):
        data = (Path(__file__).parents[1] / "data" / "iris.data").read_bytes()
        self.assertEqual(hashlib.sha256(data).hexdigest(), "6f608b71a7317216319b4d27b4d9bc84e6abd734eda7872b71a458569e2656c0")
        result = experiment(data)
        self.assertEqual(result["metricas"]["limitada"]["consumidas"], 600)
        self.assertEqual(result["metricas"]["ilimitada"]["consumidas"], 600)


if __name__ == "__main__":
    unittest.main()

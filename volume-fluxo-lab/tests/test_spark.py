import os
from pathlib import Path
import unittest


@unittest.skipUnless(os.getenv("RUN_SPARK_INTEGRATION") == "1", "defina RUN_SPARK_INTEGRATION=1 para testar Spark local")
class SparkIntegrationTest(unittest.TestCase):
    def test_skew_salting_aqe(self):
        from skew import experiment
        data = (Path(__file__).parents[1] / "data" / "iris.data").read_bytes()
        result = experiment(data, rows=10000, partitions=8, salts=8)
        self.assertTrue(result["grupos_iguais"])
        self.assertEqual(sum(result["particoes_sem_salt"]), 10000)
        self.assertEqual(sum(result["particoes_com_salt"]), 10000)
        self.assertLess(max(result["particoes_com_salt"]), max(result["particoes_sem_salt"]))


if __name__ == "__main__":
    unittest.main()

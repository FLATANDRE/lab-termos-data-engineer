"""Join Spark com chave quente, seguido de salting determinístico."""
from __future__ import annotations

import csv
import io
import statistics
import time


def experiment(data: bytes, *, rows=300_000, partitions=16, salts=16, event_dir=None):
    from pyspark.sql import SparkSession, functions as F

    if rows < 1000 or partitions < 2 or salts < 2:
        raise ValueError("Configuração pequena demais")
    original = [r for r in csv.reader(io.StringIO(data.decode("utf-8"))) if r]
    if len(original) != 150 or any(len(r) != 5 for r in original):
        raise ValueError("Iris deve conter 150 registros com 5 campos")
    iris_rows = [(i, *(float(x) for x in r[:4]), r[4]) for i, r in enumerate(original)]
    builder = (SparkSession.builder.master("local[4]").appName("bloco3-skew-iris")
               .config("spark.sql.shuffle.partitions", str(partitions))
               .config("spark.sql.adaptive.enabled", "false")
               .config("spark.sql.autoBroadcastJoinThreshold", "-1")
               .config("spark.ui.enabled", "true"))
    if event_dir:
        builder = builder.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", event_dir)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        iris = spark.createDataFrame(iris_rows, "iris_id long, sepal_length double, sepal_width double, petal_length double, petal_width double, species string")
        # Cada evento é sintético e referencia um registro real; não são 300 mil plantas diferentes.
        events = (spark.range(rows, numPartitions=partitions)
                  .withColumnRenamed("id", "event_id")
                  .withColumn("iris_id", F.pmod(F.col("event_id"), F.lit(150)))
                  .withColumn("sensor", F.when(F.pmod(F.col("event_id"), F.lit(100)) < 90,
                                               F.lit("sensor_quente"))
                              .otherwise(F.concat(F.lit("sensor_"), F.pmod(F.col("event_id"), F.lit(100)) - 90))))
        facts = events.join(F.broadcast(iris), "iris_id").cache()
        assert facts.count() == rows
        counts = facts.groupBy("sensor").count().orderBy(F.desc("count")).collect()
        print("TOP CHAVES:", [(r.sensor, r['count']) for r in counts])
        dimension_rows = [("sensor_quente", "principal")] + [(f"sensor_{i}", "normal") for i in range(10)]
        dimension = spark.createDataFrame(dimension_rows, "sensor string, grupo string")
        salted_dim = spark.createDataFrame(
            [(name, group, salt) for name, group in dimension_rows for salt in (range(salts) if name == "sensor_quente" else [0])],
            "sensor string, grupo string, salt int")
        salted_facts = facts.withColumn("salt", F.when(F.col("sensor") == "sensor_quente",
                                                        F.pmod(F.xxhash64("event_id"), F.lit(salts)).cast("int"))
                                         .otherwise(F.lit(0)))

        def distribution(frame, *keys):
            by_pid = (frame.repartition(partitions, *keys).select(F.spark_partition_id().alias("pid"))
                      .groupBy("pid").count().collect())
            values = [0] * partitions
            for row in by_pid:
                values[row.pid] = row['count']
            return values

        spark.sparkContext.setJobGroup("distribuicao-sem-salt", "Distribuição por sensor sem salt")
        before = distribution(facts, "sensor")
        spark.sparkContext.setJobGroup("distribuicao-com-salt", "Distribuição por sensor e salt")
        after = distribution(salted_facts, "sensor", "salt")
        print("PARTIÇÕES SEM SALT:", before)
        print("PARTIÇÕES COM SALT:", after)

        def join_metrics(left, right, keys, label):
            spark.sparkContext.setJobGroup(label, label)
            joined = left.join(right, keys, "inner")
            print("PLANO", label)
            joined.explain()
            start = time.perf_counter()
            aggregate = joined.groupBy("sensor", "grupo", "species").count()
            grouped = aggregate.collect()
            duration = time.perf_counter() - start
            executed_plan = aggregate._jdf.queryExecution().executedPlan().toString()
            print("PLANO EXECUTADO", label, "\n", executed_plan)
            values = {(r.sensor, r.grupo, r.species): r['count'] for r in grouped}
            return values, duration, executed_plan

        baseline, sec_before, _ = join_metrics(facts, dimension, ["sensor"], "join-sem-salt")
        salted, sec_after, _ = join_metrics(salted_facts, salted_dim, ["sensor", "salt"], "join-com-salt")
        # Limiares reduzidos apenas para observação em máquina pequena, não são padrão de produção.
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
        spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64k")
        spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "16k")
        spark.conf.set("spark.sql.adaptive.forceOptimizeSkewedJoin", "true")
        adaptive, sec_aqe, aqe_plan = join_metrics(facts, dimension, ["sensor"], "join-com-aqe")
        aqe_applied = "isSkew=true" in aqe_plan or "skewed" in aqe_plan.lower()
        print("AQE SKEW DETECTADO NO PLANO:", aqe_applied)
        if baseline != salted or baseline != adaptive or sum(baseline.values()) != rows:
            raise AssertionError("Joins não produziram o mesmo resultado")
        def metrics(values, seconds):
            return {"linhas_join": rows, "max_linhas_particao": max(values),
                    "mediana_linhas_particao": statistics.median(values),
                    "maior_fracao": max(values) / rows, "tempo_join_s": seconds}
        return {"metricas": {"sem_salt": metrics(before, sec_before), "com_salt": metrics(after, sec_after),
                             "aqe": {"linhas_join": rows, "tempo_join_s": sec_aqe}},
                "particoes_sem_salt": before, "particoes_com_salt": after,
                "top_chaves": [{"sensor": r.sensor, "linhas": r['count']} for r in counts],
                "grupos_iguais": True, "aqe_skew_identificado_no_plano": aqe_applied,
                "observacao": "Salting comparado com AQE desligado; cenário AQE separado usa limiares didáticos. Não é benchmark."}
    finally:
        spark.stop()

"""Comparação finita entre fila sem limite e fila limitada, sem perda de mensagens."""
from __future__ import annotations

import csv
import io
import queue
import threading
import time
import tracemalloc


def run_queue(rows, *, limit, items=600, delay=0.002, payload_size=16384):
    if not rows or items < 1 or limit < 0 or delay < 0 or payload_size < 1:
        raise ValueError("Configuração inválida")
    buffer = queue.Queue(maxsize=limit)  # 0 = ilimitada
    sentinel = object()
    consumed = []
    producer_wait = 0.0
    max_queue = 0
    blocked_puts = 0

    def producer():
        nonlocal producer_wait, max_queue, blocked_puts
        for i in range(items):
            record = (i, rows[i % len(rows)], bytearray(payload_size))
            t = time.perf_counter()
            buffer.put(record)
            elapsed = time.perf_counter() - t
            producer_wait += elapsed
            if elapsed >= 0.001:
                blocked_puts += 1
            max_queue = max(max_queue, buffer.qsize())
        buffer.put(sentinel)

    def consumer():
        while True:
            record = buffer.get()
            try:
                if record is sentinel:
                    return
                time.sleep(delay)
                consumed.append(record[0])
            finally:
                buffer.task_done()

    tracemalloc.start()
    start = time.perf_counter()
    c = threading.Thread(target=consumer, name="consumidor")
    p = threading.Thread(target=producer, name="produtor")
    c.start()
    p.start()
    p.join()
    c.join()
    duration = time.perf_counter() - start
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    if consumed != list(range(items)):
        raise RuntimeError("Mensagens perdidas ou reordenadas")
    return {"mensagens": items, "consumidas": len(consumed), "limite_fila": limit,
            "pico_fila_amostrado": max_queue, "tempo_produtor_em_put_s": producer_wait,
            "puts_acima_1ms": blocked_puts, "tempo_total_s": duration,
            "pico_tracemalloc_bytes": peak}


def experiment(data):
    rows = [r for r in csv.reader(io.StringIO(data.decode("utf-8"))) if r]
    if len(rows) != 150:
        raise ValueError("Esperados 150 registros Iris")
    return {"metricas": {"ilimitada": run_queue(rows, limit=0),
                         "limitada": run_queue(rows, limit=20)},
            "observacao": "Carga e consumidor idênticos; o payload artificial torna o buffer observável."}

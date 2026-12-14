#!/usr/bin/env python3
"""Resumen de recursos por corrida: CPU media y RAM de los procesos Java.

Lee `resultados/monitor_<modelo>_<entorno>.csv` (una fila por segundo: cpu0..cpuN,
cpu_prom y ram_java_mb) y escribe `resultados/tablas/recursos.csv` con la media y
el máximo de cada corrida, que es lo que usan las tablas de CPU y memoria del
informe.

Uso: python3 -I code/resumen_monitor.py
"""
import csv
import glob
import json
import os
import statistics

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLAS = os.path.join(BASE, "resultados", "tablas")
SALIDA = os.path.join(TABLAS, "recursos.csv")

CONSULTA = {"10_mlp_regresion": "C1", "20_svm_regresion": "C2",
            "30_rf_clasificacion": "C3", "40_knn_clasificacion": "C4"}


def leer(ruta):
    cpu, ram, t = [], [], []
    with open(ruta, newline="") as fh:
        for fila in csv.DictReader(fh):
            cpu.append(float(fila["cpu_prom"]))
            ram.append(float(fila["ram_java_mb"]))
            t.append(float(fila["t_seg"]))
    return cpu, ram, t


def main():
    filas = []
    for ruta in sorted(glob.glob(os.path.join(BASE, "resultados", "monitor_*.csv"))):
        nombre = os.path.basename(ruta)[len("monitor_"):-len(".csv")]
        modelo, _, entorno = nombre.rpartition("_")
        cpu, ram, t = leer(ruta)
        if not cpu:
            continue
        filas.append({
            "consulta": CONSULTA.get(modelo, modelo),
            "modelo": modelo,
            "entorno": entorno,
            "muestras": len(cpu),
            "duracion_s": round(t[-1], 2),
            "cpu_prom": round(statistics.mean(cpu), 2),
            "cpu_max": round(max(cpu), 2),
            "ram_media_mb": round(statistics.mean(ram), 1),
            "ram_max_mb": round(max(ram), 1),
        })

    filas.sort(key=lambda f: (f["consulta"], f["entorno"]))
    with open(SALIDA, "w", newline="") as fh:
        campos = ["consulta", "modelo", "entorno", "muestras", "duracion_s",
                  "cpu_prom", "cpu_max", "ram_media_mb", "ram_max_mb"]
        w = csv.DictWriter(fh, fieldnames=campos)
        w.writeheader()
        w.writerows(filas)
    print(json.dumps(filas, indent=2, ensure_ascii=False))
    print(f"\n{len(filas)} corridas -> {SALIDA}")


if __name__ == "__main__":
    main()

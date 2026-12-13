#!/usr/bin/env python3
"""Construye las tablas de métricas del informe a partir de los JSON que deja
cada corrida de ML en resultados/ml/.

Los JSON vienen de `hdfs dfs -getmerge`, que concatena las líneas de varios
archivos sin separador: se parsean con raw_decode en bucle.

Salidas (en resultados/tablas/):
  metricas.csv / metricas.md     una fila por modelo y entorno
  curva_<modelo>_<entorno>.csv   curvas de pérdida / error vs hiperparámetro
"""
import csv
import json
import os
import sys

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIR_IN = os.path.join(BASE, "resultados", "ml")
DIR_OUT = os.path.join(BASE, "resultados", "tablas")
os.makedirs(DIR_OUT, exist_ok=True)

MODELOS = [
    ("q1_mlp", "MLP", "regresion"),
    ("q2_svm", "SVM", "regresion"),
    ("q3_rf", "RandomForest", "clasificacion"),
    ("q4_knn", "KNN", "clasificacion"),
]
METRICAS_REG = ["rmse", "mse", "mae", "r2"]
METRICAS_CLF = ["accuracy", "precision", "recall", "f1"]


def parsear_tolerante(texto):
    """Convierte '{"a":1}{"b":2}' o líneas sueltas en una lista de dicts."""
    dec = json.JSONDecoder()
    salida, i, n = [], 0, len(texto)
    while i < n:
        while i < n and texto[i] in " \t\r\n":
            i += 1
        if i >= n:
            break
        obj, j = dec.raw_decode(texto, i)
        salida.append(obj)
        i = j
    return salida


def valores(registros):
    """Los JSON son [{metrica, valor}, ...] -> dict."""
    if isinstance(registros, list) and registros and isinstance(registros[0], dict) and "metrica" in registros[0]:
        return {r["metrica"]: r["valor"] for r in registros}
    return {}


filas = []
for clave, nombre, tipo in MODELOS:
    for entorno in ("cluster", "nodo1"):
        ruta = os.path.join(DIR_IN, f"{clave}_{entorno}.json")
        if not os.path.exists(ruta):
            continue
        with open(ruta, encoding="utf-8") as fh:
            d = valores(parsear_tolerante(fh.read()))
        if not d:
            print(f"AVISO: {ruta} sin métricas reconocibles", file=sys.stderr)
            continue
        fila = {
            "modelo": nombre,
            "consulta": clave.split("_")[0].upper(),
            "tipo": tipo,
            "entorno": entorno,
            "filas_train": d.get("filas_train", ""),
            "filas_test": d.get("filas_test", ""),
            "tiempo_seg": d.get("tiempo_seg", ""),
        }
        for m in METRICAS_REG + METRICAS_CLF:
            if m in d:
                fila[m] = d[m]
        filas.append(fila)

        curva = d.get("curva", "")
        if curva:
            destino = os.path.join(DIR_OUT, f"curva_{clave}_{entorno}.csv")
            with open(destino, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["hiperparametro", "valor"])
                for par in curva.split(","):
                    if ":" in par:
                        k, v = par.split(":", 1)
                        w.writerow([k, v])

if not filas:
    sys.exit("No hay JSON de métricas en resultados/ml/")

columnas = ["consulta", "modelo", "tipo", "entorno", "tiempo_seg", "filas_train", "filas_test",
            "accuracy", "precision", "recall", "f1", "rmse", "mse", "mae", "r2"]
with open(os.path.join(DIR_OUT, "metricas.csv"), "w", newline="", encoding="utf-8") as fh:
    w = csv.DictWriter(fh, fieldnames=columnas, restval="")
    w.writeheader()
    for f in filas:
        w.writerow(f)

with open(os.path.join(DIR_OUT, "metricas.md"), "w", encoding="utf-8") as fh:
    fh.write("# Métricas por modelo y entorno\n\n")
    fh.write("| Consulta | Modelo | Tipo | Entorno | Tiempo (s) | Métricas |\n|---|---|---|---|---|---|\n")
    for f in filas:
        if f["tipo"] == "regresion":
            met = f"RMSE {f.get('rmse','')} · MAE {f.get('mae','')} · R² {f.get('r2','')}"
        else:
            met = (f"Acc {f.get('accuracy','')} · Prec {f.get('precision','')} · "
                   f"Rec {f.get('recall','')} · F1 {f.get('f1','')}")
        fh.write(f"| {f['consulta']} | {f['modelo']} | {f['tipo']} | {f['entorno']} | "
                 f"{f['tiempo_seg']} | {met} |\n")
    fh.write("\nGenerado por `code/tablas_metricas.py` a partir de `resultados/ml/*.json`.\n")

print(f"{len(filas)} filas escritas en {DIR_OUT}/metricas.csv")
for f in filas:
    print(f"  {f['consulta']:3s} {f['modelo']:12s} {f['entorno']:6s} t={f['tiempo_seg']:>7s}s")

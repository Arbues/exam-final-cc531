#!/usr/bin/env python3
"""Tiempos por entorno, speedup y eficiencia.

Fuentes (todas medidas, ninguna estimada):
  - clúster : resultados/tablas/metricas.csv (columna tiempo_seg, medida dentro del job)
              y la línea TIEMPO_PARED_SEG de evidencias/salidas/<modelo>_cluster.txt
  - nodo1   : resultados/ml/q*_nodo1.json (metrica tiempo_seg)
              y la línea TIEMPO_PARED_SEG de evidencias/salidas/<modelo>_nodo1.txt
  - ELT     : TIEMPO_PARED_SEG de evidencias/salidas/20_elt.txt y 21_elt_nodo1.txt

El speedup se define S = t_nodo1 / t_cluster: S < 1 significa que el clúster fue más
lento que el nodo único. La eficiencia E = S / 2 porque el clúster reparte el trabajo
entre dos workers con la misma capacidad total que el nodo único.

Escribe resultados/tablas/tiempos.csv.
"""
import csv
import glob
import json
import os
import re

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SALIDAS = os.path.join(BASE, "evidencias", "salidas")
TABLAS = os.path.join(BASE, "resultados", "tablas")
SALIDA = os.path.join(TABLAS, "tiempos.csv")

MODELOS = [("C1", "MLP", "10_mlp_regresion", "q1_mlp_nodo1.json"),
           ("C2", "SVM", "20_svm_regresion", "q2_svm_nodo1.json"),
           ("C3", "RandomForest", "30_rf_clasificacion", "q3_rf_nodo1.json"),
           ("C4", "KNN", "40_knn_clasificacion", "q4_knn_nodo1.json")]

PARED = re.compile(r"TIEMPO_PARED_SEG=([0-9.]+)")


def json_metricas(ruta):
    datos = {}
    with open(ruta) as fh:
        for linea in fh:
            linea = linea.strip()
            if not linea:
                continue
            obj = json.loads(linea)
            datos[obj["metrica"]] = obj["valor"]
    return datos


def pared(nombre):
    with open(os.path.join(SALIDAS, nombre)) as fh:
        for linea in fh:
            m = PARED.search(linea)
            if m:
                return float(m.group(1))
    return None


def main():
    cluster = {}
    with open(os.path.join(TABLAS, "metricas.csv"), newline="") as fh:
        for fila in csv.DictReader(fh):
            if fila["entorno"] == "cluster":
                cluster[fila["consulta"]] = float(fila["tiempo_seg"])

    filas = []
    for consulta, modelo, archivo, jsn in MODELOS:
        nodo = json_metricas(os.path.join(BASE, "resultados", "ml", jsn))
        t_clu = cluster["Q" + consulta[1:]]
        t_nod = float(nodo["tiempo_seg"])
        s = t_nod / t_clu
        filas.append({
            "consulta": consulta,
            "modelo": modelo,
            "t_cluster_s": round(t_clu, 2),
            "t_nodo_s": round(t_nod, 2),
            "speedup": round(s, 4),
            "eficiencia": round(s / 2, 4),
            "pared_cluster_s": pared(f"{archivo}_cluster.txt"),
            "pared_nodo_s": pared(f"{archivo}_nodo1.txt"),
        })

    t_elt_clu = pared("20_elt.txt")
    t_elt_nod = pared("21_elt_nodo1.txt")
    s_elt = t_elt_nod / t_elt_clu
    filas.insert(0, {
        "consulta": "ELT", "modelo": "ELT",
        "t_cluster_s": round(t_elt_clu, 2), "t_nodo_s": round(t_elt_nod, 2),
        "speedup": round(s_elt, 4), "eficiencia": round(s_elt / 2, 4),
        "pared_cluster_s": t_elt_clu, "pared_nodo_s": t_elt_nod,
    })

    with open(SALIDA, "w", newline="") as fh:
        campos = ["consulta", "modelo", "t_cluster_s", "t_nodo_s", "speedup",
                  "eficiencia", "pared_cluster_s", "pared_nodo_s"]
        w = csv.DictWriter(fh, fieldnames=campos)
        w.writeheader()
        w.writerows(filas)

    for f in filas:
        print(f"{f['consulta']:3s} {f['modelo']:13s} cluster {f['t_cluster_s']:7.2f} s · "
              f"nodo1 {f['t_nodo_s']:7.2f} s · S {f['speedup']:.4f} · E {f['eficiencia']:.4f} · "
              f"pared {f['pared_cluster_s']}/{f['pared_nodo_s']}")
    mejor = max(filas, key=lambda f: f["speedup"])
    print(f"\nSpeedup máximo: {mejor['speedup']:.4f} ({mejor['consulta']}), "
          f"eficiencia {mejor['eficiencia']:.4f}")
    print(f"Escrito {SALIDA}")


if __name__ == "__main__":
    main()

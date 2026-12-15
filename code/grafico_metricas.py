#!/usr/bin/env python3
"""Métricas de cada modelo en el clúster y en el nodo único, un panel por modelo.

Lee resultados/tablas/metricas.csv y escribe
evidencias/graficos/metricas_cluster_vs_nodo1.png. Cada modelo tiene su propio
eje porque sus métricas están en unidades distintas (mg/dL, días, proporción).
Uso: uv run --with matplotlib python3 code/grafico_metricas.py
"""
import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ENTRADA = os.path.join(BASE, "resultados", "tablas", "metricas.csv")
SALIDA = os.path.join(BASE, "evidencias", "graficos", "metricas_cluster_vs_nodo1.png")

AZUL = "#1F5FA9"
NARANJA = "#E08A3C"
TINTA = "#14273A"
TEXTO2 = "#5B6B7C"

PANELES = [
    ("Q1", "C1 · MLP", [("rmse", "RMSE"), ("mae", "MAE")], "mg/dL"),
    ("Q2", "C2 · SVM", [("rmse", "RMSE"), ("mae", "MAE")], "días"),
    ("Q3", "C3 · Random Forest", [("accuracy", "Acc."), ("precision", "Prec."), ("recall", "Recall"), ("f1", "F1")], "proporción"),
    ("Q4", "C4 · KNN", [("accuracy", "Acc."), ("precision", "Prec."), ("recall", "Recall"), ("f1", "F1")], "proporción"),
]

plt.rcParams.update({
    "font.size": 9.5, "axes.edgecolor": TEXTO2, "axes.labelcolor": TINTA,
    "xtick.color": TEXTO2, "ytick.color": TEXTO2, "axes.spines.top": False,
    "axes.spines.right": False, "grid.color": "#D8DFE7", "savefig.dpi": 200,
})


def leer_metricas(ruta):
    with open(ruta, newline="") as fh:
        return {(f["consulta"], f["entorno"]): f for f in csv.DictReader(fh)}


def dibujar_panel(ax, metricas, consulta, titulo, columnas, unidad):
    ancho = 0.38
    for desplazamiento, entorno, color, nombre in ((-ancho / 2, "cluster", AZUL, "Clúster"),
                                                   (ancho / 2, "nodo1", NARANJA, "Nodo único")):
        valores = [float(metricas[(consulta, entorno)][c]) for c, _ in columnas]
        posiciones = [i + desplazamiento for i in range(len(columnas))]
        barras = ax.bar(posiciones, valores, ancho, color=color, edgecolor="white", linewidth=1.5, label=nombre)
        for barra, valor in zip(barras, valores):
            ax.annotate(f"{valor:.2f}".replace(".", ","), (barra.get_x() + barra.get_width() / 2, valor),
                        xytext=(0, 2), textcoords="offset points", ha="center", va="bottom",
                        fontsize=7, color=TINTA)
    ax.set_xticks(range(len(columnas)), [etiqueta for _, etiqueta in columnas])
    ax.set_title(titulo, fontsize=11, color=TINTA)
    ax.set_ylabel(unidad, fontsize=9)
    ax.grid(axis="y", linewidth=0.6)
    ax.set_axisbelow(True)
    ax.margins(y=0.15)


def main():
    metricas = leer_metricas(ENTRADA)
    fig, ejes = plt.subplots(1, 4, figsize=(12, 3.4), gridspec_kw={"width_ratios": [1, 1, 1.7, 1.7]})
    for ax, (consulta, titulo, columnas, unidad) in zip(ejes, PANELES):
        dibujar_panel(ax, metricas, consulta, titulo, columnas, unidad)
    manejadores, etiquetas = ejes[0].get_legend_handles_labels()
    fig.legend(manejadores, etiquetas, loc="upper center", ncol=2, frameon=False, fontsize=9.5,
               bbox_to_anchor=(0.5, 1.06))
    fig.tight_layout()
    fig.savefig(SALIDA, bbox_inches="tight")
    print(f"gráfico escrito en {SALIDA}")


if __name__ == "__main__":
    main()

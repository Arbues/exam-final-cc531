#!/usr/bin/env python3
"""Gráficos del informe: curvas de pérdida y monitores de recursos del clúster.

Lee, sin recalcular nada:
  resultados/tablas/curva_*.csv   (hiperparametro, valor)  -> una PNG por consulta
  resultados/monitor_*.csv        (t_seg, cpu0..cpu15, cpu_prom, ram_java_mb)
                                  -> una PNG por corrida (CPU por núcleo + RAM)
  evidencias/salidas/30_rf_clasificacion_cluster.txt (matriz de confusión real)

Escribe en evidencias/graficos/:
  perdida_q1.png  perdida_q2.png  perdida_q3.png  perdida_q4.png
  monitor_mlp_cluster.png  monitor_svm_cluster.png
  monitor_rf_cluster.png   monitor_knn_cluster.png
  matriz_confusion_rf.png

Requiere matplotlib. En este WSL2 no está en el python del sistema; se ejecuta con
el intérprete que lo tiene instalado, por ejemplo:
    /home/arbues/macrodatos/PC4/.venv/bin/python -I code/graficos.py
"""

import csv
import os
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLAS = os.path.join(BASE, "resultados", "tablas")
MONITORES = os.path.join(BASE, "resultados")
SALIDAS = os.path.join(BASE, "evidencias", "salidas")
DESTINO = os.path.join(BASE, "evidencias", "graficos")
os.makedirs(DESTINO, exist_ok=True)

AZUL = "#1F5FA9"
ROJO = "#C0392B"
GRIS = "#9AA6B2"
TINTA = "#14273A"

plt.rcParams.update({
    "font.size": 9.5,
    "axes.edgecolor": "#5B6B7C",
    "axes.labelcolor": TINTA,
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.labelsize": 9.5,
    "xtick.labelsize": 8.5,
    "ytick.labelsize": 8.5,
    "legend.fontsize": 8.5,
    "axes.grid": True,
    "grid.color": "#D8DFE7",
    "grid.linewidth": 0.6,
    "savefig.dpi": 200,
})

def guardar(fig, ruta):
    """Ajusta márgenes y guarda con el tamaño exacto de la figura."""
    fig.tight_layout(pad=0.4)
    fig.savefig(ruta)
    plt.close(fig)


# ------------------------------------------------------------------ curvas
CURVAS = [
    ("curva_q1_mlp_cluster.csv", "perdida_q1.png",
     "C1 · MLP 9-16-1 (clúster)", "época",
     "pérdida (½·MSE)", AZUL),
    ("curva_q2_svm_cluster.csv", "perdida_q2.png",
     "C2 · SVR lineal ε-insensible (clúster)", "época",
     "pérdida (ε-insensible + L2)", AZUL),
    ("curva_q3_rf_cluster.csv", "perdida_q3.png",
     "C3 · Random forest (clúster)", "número de árboles",
     "error (1 − exactitud)", ROJO),
    ("curva_q4_knn_cluster.csv", "perdida_q4.png",
     "C4 · KNN (clúster)", "$k$ (número de vecinos)",
     "exactitud (prueba)", ROJO),
]


def leer_curva(ruta):
    xs, ys = [], []
    with open(ruta, newline="") as fh:
        for fila in csv.DictReader(fh):
            xs.append(float(fila["hiperparametro"]))
            ys.append(float(fila["valor"]))
    return xs, ys


def graficar_curva(archivo, destino, titulo, xlabel, ylabel, color):
    xs, ys = leer_curva(os.path.join(TABLAS, archivo))
    fig, ax = plt.subplots(figsize=(5.2, 3.0))
    if len(xs) <= 8:                       # árboles y k: puntos, no curva densa
        ax.plot(xs, ys, "-o", color=color, linewidth=1.6, markersize=5)
        for x, y in zip(xs, ys):
            ax.annotate(f"{y:.4f}", (x, y), textcoords="offset points",
                        xytext=(0, 8), ha="center", fontsize=8, color=TINTA)
    else:                                  # épocas: línea
        ax.plot(xs, ys, color=color, linewidth=1.8)
    ax.set_xlabel(xlabel, fontsize=11.5)
    ax.set_ylabel(ylabel, fontsize=11.5)
    ax.tick_params(labelsize=10.5)
    ax.set_title(titulo, fontsize=12.5)
    ax.text(0.99, 0.97, f"{len(xs)} puntos · de {ys[0]:.4f} a {ys[-1]:.4f}",
            transform=ax.transAxes, ha="right", va="top", fontsize=9.5, color="#5B6B7C")
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta


# ------------------------------------------------------------------ monitores
MONITORES_PNG = {
    "10_mlp_regresion_cluster": ("monitor_mlp_cluster.png", "C1 · MLP (clúster)"),
    "20_svm_regresion_cluster": ("monitor_svm_cluster.png", "C2 · SVR (clúster)"),
    "30_rf_clasificacion_cluster": ("monitor_rf_cluster.png", "C3 · RF (clúster)"),
    "40_knn_clasificacion_cluster": ("monitor_knn_cluster.png", "C4 · KNN (clúster)"),
    "10_mlp_regresion_nodo1": ("monitor_mlp_nodo1.png", "C1 · MLP (nodo único)"),
    "20_svm_regresion_nodo1": ("monitor_svm_nodo1.png", "C2 · SVR (nodo único)"),
    "30_rf_clasificacion_nodo1": ("monitor_rf_nodo1.png", "C3 · RF (nodo único)"),
    "40_knn_clasificacion_nodo1": ("monitor_knn_nodo1.png", "C4 · KNN (nodo único)"),
}


def leer_monitor(ruta):
    cpu, prom, ram, t = [], [], [], []
    with open(ruta, newline="") as fh:
        lector = csv.DictReader(fh)
        cols_cpu = [c for c in lector.fieldnames if re.fullmatch(r"cpu\d+", c)]
        for fila in lector:
            t.append(float(fila["t_seg"]))
            cpu.append([float(fila[c]) for c in cols_cpu])
            prom.append(float(fila["cpu_prom"]))
            ram.append(float(fila["ram_java_mb"]))
    return t, cpu, prom, ram, cols_cpu


def graficar_monitor(archivo, destino, titulo):
    t, cpu, prom, ram, cols_cpu = leer_monitor(os.path.join(MONITORES, archivo))
    media_cpu = sum(prom) / len(prom)
    media_ram = sum(ram) / len(ram)
    fig, ax = plt.subplots(figsize=(5.6, 2.9))
    for j in range(len(cols_cpu)):
        ax.plot(t, [fila[j] for fila in cpu], color=GRIS, linewidth=0.5, alpha=0.55,
                label="cada núcleo" if j == 0 else None)
    ax.plot(t, prom, color=AZUL, linewidth=1.8, label=f"CPU media ({media_cpu:.2f} %)")
    ax.axhline(media_cpu, color=AZUL, linestyle=":", linewidth=1.0)
    ax.set_xlabel("tiempo desde el arranque (s)", fontsize=11.5)
    ax.set_ylabel("CPU por núcleo (%)", color=AZUL, fontsize=11.5)
    ax.set_ylim(0, 105)
    ax.tick_params(axis="y", colors=AZUL, labelsize=10.5)
    ax.tick_params(axis="x", labelsize=10.5)

    ax2 = ax.twinx()
    ax2.plot(t, ram, color=ROJO, linewidth=1.6,
             label=f"RAM de java ({media_ram:.0f} MB)")
    ax2.set_ylabel("RAM java (MB)", color=ROJO, fontsize=11.5)
    ax2.tick_params(axis="y", colors=ROJO, labelsize=10.5)
    ax2.grid(False)

    ax.set_title(f"{titulo}\n{len(cols_cpu)} núcleos · {len(t)} muestras de 1 s\n"
                 f"CPU media {media_cpu:.2f} % · RAM media {media_ram:.0f} MB", fontsize=11)
    lineas = ax.get_legend_handles_labels()
    lineas2 = ax2.get_legend_handles_labels()
    ax.legend(lineas[0] + lineas2[0], lineas[1] + lineas2[1],
              loc="upper center", bbox_to_anchor=(0.5, -0.22), ncol=2,
              fontsize=10, frameon=False, columnspacing=1.2)
    ax.set_xlim(min(t), max(t))
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta, media_cpu, media_ram, max(ram)


# ------------------------------------------------------------------ matriz de confusión C3
def matriz_confusion():
    """Lee la matriz (label, prediction, count) impresa por 30_rf_clasificacion.scala."""
    ruta = os.path.join(SALIDAS, "30_rf_clasificacion_cluster.txt")
    celdas = {}
    with open(ruta) as fh:
        dentro = False
        for linea in fh:
            if linea.startswith("+"):
                continue
            partes = [p.strip() for p in linea.strip().strip("|").split("|")]
            if len(partes) != 3:
                continue
            if partes[0] == "label":       # cabecera de la tabla
                dentro = True
                continue
            if not dentro:
                continue
            try:
                celdas[(int(float(partes[0])), int(float(partes[1])))] = int(partes[2])
            except ValueError:
                dentro = False
    if not celdas:
        return None, None
    n = max(max(k) for k in celdas) + 1
    m = [[celdas.get((i, j), 0) for j in range(n)] for i in range(n)]
    return m, n


def graficar_matriz(destino="matriz_confusion_rf.png"):
    m, n = matriz_confusion()
    if m is None:
        return None
    # StringIndexer ordena por frecuencia decreciente: 0 Estadio 3, 1 No especificada,
    # 2 Estadio 5-6, 3 Leve 1-2, 4 Estadio 4 (se comprueba con la suma de cada fila,
    # que reproduce la distribución de clases del ml_dataset en el 70 % de entrenamiento).
    clases = ["0 · E3", "1 · N18.9", "2 · E5-6", "3 · E1-2", "4 · E4"]
    fig, ax = plt.subplots(figsize=(5.2, 4.4))
    tope = max(max(f) for f in m)
    im = ax.imshow(m, cmap="Blues", vmin=0, vmax=tope)
    for i in range(n):
        for j in range(n):
            ax.text(j, i, f"{m[i][j]}", ha="center", va="center", fontsize=8,
                    color="white" if m[i][j] > 0.55 * tope else TINTA)
    ax.set_xticks(range(n))
    ax.set_yticks(range(n))
    ax.set_xticklabels(clases, fontsize=7.5)
    ax.set_yticklabels(clases, fontsize=7.5)
    ax.set_xlabel("predicción")
    ax.set_ylabel("clase real")
    ax.grid(False)
    ax.set_title("C3 · matriz de confusión del random forest (prueba, clúster)", fontsize=9)
    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04, label="exámenes")
    total = sum(sum(f) for f in m)
    ax.text(0.0, 1.06, f"{total} exámenes de prueba · exactitud "
                       f"{sum(m[i][i] for i in range(n)) / total:.4f}",
            transform=ax.transAxes, fontsize=7.5, color="#5B6B7C")
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta


# ------------------------------------------------------------------ comparación de entornos
def leer_csv_tablas(nombre):
    ruta = os.path.join(TABLAS, nombre)
    with open(ruta, newline="") as fh:
        return list(csv.DictReader(fh))


def graficar_tiempos(destino="tiempos_cluster_vs_nodo1.png"):
    filas = leer_csv_tablas("tiempos.csv")
    etiquetas = [f["consulta"] for f in filas]
    cluster = [float(f["t_cluster_s"]) for f in filas]
    nodo = [float(f["t_nodo_s"]) for f in filas]
    # segundo panel: sin C3, que es 6 veces mayor y aplasta la escala
    sin_c3 = [i for i, e in enumerate(etiquetas) if e != "C3"]
    ancho = 0.38
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.4, 3.0),
                                   gridspec_kw={"width_ratios": [1, 1]})
    for ax, indices in ((ax1, list(range(len(filas)))), (ax2, sin_c3)):
        x = range(len(indices))
        b1 = ax.bar([i - ancho / 2 for i in x], [cluster[i] for i in indices], ancho,
                    label="clúster (3 nodos)", color=AZUL, edgecolor="white")
        b2 = ax.bar([i + ancho / 2 for i in x], [nodo[i] for i in indices], ancho,
                    label="nodo único", color="#E08A3C", edgecolor="white")
        for barras in (b1, b2):
            for b in barras:
                alto = b.get_height()
                if ax is ax1 and alto < 100:   # en el panel global solo se rotula C3
                    continue
                ax.annotate(f"{alto:.1f}", (b.get_x() + b.get_width() / 2, alto),
                            textcoords="offset points", xytext=(0, 3), ha="center", fontsize=8.5)
        ax.set_xticks(list(x))
        ax.set_xticklabels([etiquetas[i] for i in indices])
        ax.set_ylim(0, max([cluster[i] for i in indices] + [nodo[i] for i in indices]) * 1.18)
        ax.tick_params(labelsize=9.5)
    ax1.set_ylabel("tiempo medido dentro del job (s)", fontsize=10.5)
    ax1.set_title("las cinco etapas", fontsize=11)
    ax2.set_title("detalle sin C3", fontsize=11)
    ax1.legend(loc="upper left", fontsize=9, frameon=False)
    fig.suptitle("Tiempo por consulta y entorno", fontsize=12.5, fontweight="bold")
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta


def graficar_speedup(destino="speedup.png"):
    filas = leer_csv_tablas("tiempos.csv")
    etiquetas = [f["consulta"] for f in filas]
    s = [float(f["speedup"]) for f in filas]
    colores = [AZUL if v >= 1 else ROJO for v in s]
    fig, ax = plt.subplots(figsize=(6.2, 3.0))
    barras = ax.bar(etiquetas, s, 0.55, color=colores, edgecolor="white")
    ax.axhline(1.0, color=TINTA, linewidth=1.1, linestyle="--")
    ax.annotate("sin ganancia ($S=1$)", (len(s) - 0.5, 1.0), textcoords="offset points",
                xytext=(0, 5), ha="right", fontsize=9, color=TINTA)
    for b, v in zip(barras, s):
        ax.annotate(f"{v:.3f}", (b.get_x() + b.get_width() / 2, b.get_height()),
                    textcoords="offset points", xytext=(0, -12 if v < 1 else 4),
                    ha="center", fontsize=9.5)
    ax.set_ylim(min(s) - 0.06, 1.10)
    ax.set_ylabel("$S = T_{nodo1}/T_{clúster}$", fontsize=11.5)
    ax.set_title("Speedup por consulta (menos de 1 = el clúster fue más lento)", fontsize=11.5)
    ax.tick_params(labelsize=10.5)
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta


def graficar_recursos(destino="recursos_cluster_vs_nodo1.png"):
    filas = [f for f in leer_csv_tablas("recursos.csv") if f["consulta"].startswith("C")]
    orden = ["C1", "C2", "C3", "C4"]
    filas.sort(key=lambda f: (orden.index(f["consulta"]), f["entorno"]))
    consultas = []
    cpu = {"cluster": [], "nodo1": []}
    ram = {"cluster": [], "nodo1": []}
    for consulta in orden:
        consultas.append(consulta)
        for entorno in ("cluster", "nodo1"):
            fila = next(f for f in filas if f["consulta"] == consulta and f["entorno"] == entorno)
            cpu[entorno].append(float(fila["cpu_prom"]))
            ram[entorno].append(float(fila["ram_media_mb"]))

    x = range(len(consultas))
    ancho = 0.38
    fig, (axc, axr) = plt.subplots(1, 2, figsize=(7.2, 2.9))
    for ax, datos, titulo, unidad in ((axc, cpu, "CPU promedio", "%"),
                                      (axr, ram, "RAM de java promedio", "MB")):
        b1 = ax.bar([i - ancho / 2 for i in x], datos["cluster"], ancho, label="clúster",
                    color=AZUL, edgecolor="white")
        b2 = ax.bar([i + ancho / 2 for i in x], datos["nodo1"], ancho, label="nodo único",
                    color="#E08A3C", edgecolor="white")
        for barras in (b1, b2):
            for b in barras:
                ax.annotate(f"{b.get_height():.0f}", (b.get_x() + b.get_width() / 2,
                                                      b.get_height()),
                            textcoords="offset points", xytext=(0, 3), ha="center", fontsize=8)
        ax.set_xticks(list(x))
        ax.set_xticklabels(consultas)
        ax.set_title(f"{titulo} ({unidad})", fontsize=11)
        ax.tick_params(labelsize=9.5)
        ax.set_ylim(0, max(datos["cluster"] + datos["nodo1"]) * 1.22)
    axc.legend(loc="upper left", fontsize=9, frameon=False)
    ruta = os.path.join(DESTINO, destino)
    guardar(fig, ruta)
    return ruta


def main():
    generados = []
    for archivo, destino, titulo, xlabel, ylabel, color in CURVAS:
        ruta = graficar_curva(archivo, destino, titulo, xlabel, ylabel, color)
        generados.append((ruta, os.path.getsize(ruta)))
    for nombre, (destino, titulo) in MONITORES_PNG.items():
        if not os.path.exists(os.path.join(MONITORES, f"monitor_{nombre}.csv")):
            print(f"(sin monitor para {nombre}: se omite)")
            continue
        ruta, cpu, ram, rame = graficar_monitor(f"monitor_{nombre}.csv", destino, titulo)
        generados.append((ruta, os.path.getsize(ruta)))
        print(f"{destino}: CPU media {cpu:.2f} % · RAM media {ram:.0f} MB · máx {rame:.0f} MB")
    for ruta in (graficar_tiempos(), graficar_speedup(), graficar_recursos()):
        if ruta:
            generados.append((ruta, os.path.getsize(ruta)))
    ruta = graficar_matriz()
    if ruta:
        generados.append((ruta, os.path.getsize(ruta)))
    print("\nGráficos escritos en", DESTINO)
    for ruta, tam in generados:
        print(f"  {os.path.basename(ruta):32s} {tam / 1024:8.1f} KB")


if __name__ == "__main__":
    main()

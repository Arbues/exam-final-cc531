#!/usr/bin/env python3
"""Monitor de recursos del host durante una corrida de Spark.

Muestrea cada segundo el uso de CPU de cada núcleo (a partir de /proc/stat) y la
memoria residente de los procesos Java del clúster (a partir de /proc/<pid>/statm),
y escribe un CSV. Es el respaldo numérico de la captura de htop.
"""
import os, sys, time, csv, signal

DESTINO = sys.argv[1] if len(sys.argv) > 1 else "monitor.csv"
INTERVALO = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
DURACION = float(sys.argv[3]) if len(sys.argv) > 3 else 900.0

def leer_cpu():
    with open("/proc/stat") as f:
        filas = [l.split() for l in f if l.startswith("cpu") and not l.startswith("cpu ")]
    salida = {}
    for f in filas:
        n = f[0]
        vals = list(map(int, f[1:]))
        total = sum(vals)
        idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
        salida[n] = (total, idle)
    return salida

def java_rss_mb():
    rss_total = 0
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmd = f.read().decode("utf-8", "ignore")
            if "java" not in cmd or ("spark" not in cmd and "hadoop" not in cmd):
                continue
            with open(f"/proc/{pid}/statm") as f:
                rss_total += int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError):
            continue
    return rss_total / (1024 * 1024)

inicio = time.time()
prev = leer_cpu()
with open(DESTINO, "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["t_seg"] + [f"cpu{i}" for i in range(len(prev))] + ["cpu_prom", "ram_java_mb"])
    while time.time() - inicio < DURACION:
        time.sleep(INTERVALO)
        act = leer_cpu()
        usos = []
        for n, (tot, idle) in act.items():
            ptot, pidle = prev.get(n, (tot, idle))
            dt, di = tot - ptot, idle - pidle
            usos.append(100.0 * (dt - di) / dt if dt > 0 else 0.0)
        prev = act
        w.writerow([round(time.time() - inicio, 2)] + [round(u, 1) for u in usos]
                   + [round(sum(usos) / len(usos), 1) if usos else 0, round(java_rss_mb(), 1)])
        fh.flush()

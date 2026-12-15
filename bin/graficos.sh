#!/usr/bin/env bash
# Regenera todas las gráficas del informe a partir de resultados/tablas/*.csv y
# resultados/monitor_*.csv. matplotlib no está en el python del sistema, así que
# se ejecuta con uv (entorno efímero, sin instalar nada de forma global).
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$DIR"
uv run --with matplotlib --with numpy python3 code/graficos.py
uv run --with matplotlib python3 code/grafico_metricas.py
echo "gráficas en $DIR/evidencias/graficos/"

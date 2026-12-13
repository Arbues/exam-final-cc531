#!/usr/bin/env bash
# Sube los CSV crudos del dataset al HDFS con nombres ASCII (los originales
# llevan tildes y espacios en el nombre).
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CRUDOS="$DIR/data/raw/examenes-laboratorio-enfermedad-renal-essalud"
CL="$DIR/cluster/bin/cluster.sh"

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
cp "$CRUDOS"/Dataset_ExamenesLaboratorio_ConsultaExterna_*_202001_202404.csv "$tmp/erc_2020_2024.csv"
cp "$CRUDOS"/Dataset_ExamenesLaboratorio_ConsultaExterna_*_202405_202411.csv "$tmp/erc_2024_2025.csv"

bash "$CL" nodo master hdfs dfs -mkdir -p /datos/crudos >/dev/null
bash "$CL" nodo master hdfs dfs -put -f "$tmp/erc_2020_2024.csv" "$tmp/erc_2024_2025.csv" /datos/crudos/ >/dev/null
bash "$CL" nodo master hdfs dfs -ls -h /datos/crudos

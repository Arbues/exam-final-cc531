#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
perfilar_candidatos.py — Búsqueda, descarga y perfilado del dataset de SALUD
elegido de la Plataforma Nacional de Datos Abiertos (PNDA) para el Examen Final
de CC531 (UNI).

Qué hace
--------
1. `--tabla`      consulta la API CKAN de la PNDA (package_show) y arma la tabla
                  de candidatos evaluados (título, id, fecha de publicación,
                  recursos, tamaños) SIN descargar los archivos.
2. `--descargar`  descarga los recursos CSV/XLSX del dataset elegido a
                  data/raw/<slug>/ verificando tamaño, tipo de archivo y sha256.
3. `--perfilar`   perfila el dataset elegido (filas, columnas, tipos, % nulos,
                  estadísticos de columnas numéricas y distribución de las
                  variables objetivo) y escribe docs/perfil_elegido.json.

Uso
---
    uv run --with pandas,requests python scripts/perfilar_candidatos.py
    uv run --with pandas,requests python scripts/perfilar_candidatos.py --tabla
    uv run --with pandas,requests python scripts/perfilar_candidatos.py --descargar --perfilar

Notas de la API
---------------
El portal (www.datosabiertos.gob.pe) está detrás de un WAF: `package_search` con
`q=` responde 301/404, pero `package_list` y `package_show?id=` funcionan. Por eso
la búsqueda se hace sobre `package_list` + filtro local por palabra clave.
`package_show` devuelve `result` como lista de un elemento (no como dict).
"""

import argparse
import hashlib
import json
import re
import sys
import time
import unicodedata
from pathlib import Path

import pandas as pd
import requests

# --------------------------------------------------------------------------- #
# Configuración
# --------------------------------------------------------------------------- #
BASE = "https://www.datosabiertos.gob.pe"
API = f"{BASE}/api/3/action"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/131.0.0.0"}
REPO = Path(__file__).resolve().parents[1]
RAW = REPO / "data" / "raw"
DOCS = REPO / "docs"

# Dataset elegido: EsSalud — Exámenes de Laboratorio de Consulta Externa de
# pacientes con patologías relacionadas a Enfermedad Renal (2020-01 a 2024-11).
SLUG = "examenes-laboratorio-enfermedad-renal-essalud"
ELEGIDO_ID = "exámenes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patologías-11"

# Candidatos evaluados (todos de la PNDA, tema salud). Se consultan por id.
CANDIDATOS = [
    ELEGIDO_ID,
    "exámenes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patologías-7",   # hipertensión
    "exámenes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patologías-3",   # obesidad
    "exámenes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patologías",     # diabetes
    "atenciones-de-cobertura-de-hemodialisis-dialisis-peritonial-2024-fondo-intangible-solidario",  # FISSAL
    "atenciones-de-cobertura-de-enfermedad-renal-crónica-2022-fondo-intangible-solidario-de-salud",
    "prestaciones-de-salud-liquidadas-por-las-entidades-prestadoras-de-salud-iafas-eps",
    "vigilancia-epidemiológica-de-dengue",
    "vigilancia-epidemiologica-de-infecciones-respiratorias-agudas-ira",
    "vigilancia-epidemiológica-de-enfermedad-diarreica-aguda-eda",
    "vigilancia-epidemiológica-de-malaria",
    "listado-de-egresos-hospitalarios-2025-–-instituto-nacional-de-salud-del-niño-san-borja",
    "listado-de-pacientes-nuevos-enero-2022-noviembre-2026-instituto-nacional-de-enfermedades",
    "registro-padrón-de-vacunados-covid-19-gobierno-regional-de-tacna",
    "enfermedades-oncologicas-2023-2025",
    "información-de-fallecidos-del-sistema-informático-nacional-de-defunciones-sinadef-ministerio",
    "estado-nutricional-en-adultos-de-18-59-años-perú-2017-–-2018",
    "resultados-de-tamizajes-en-prevencion-cancer-de-cuello-uterino-de-los-establecimientos-de",
    "reporte-población-con-diagnósticos-de-salud-mental-gobierno-regional-de-tacna-grt",
]


# --------------------------------------------------------------------------- #
# Utilidades
# --------------------------------------------------------------------------- #
def get(path, params=None, tries=5, timeout=90):
    """GET con reintentos y backoff (el portal responde lento a ratos)."""
    last = None
    for i in range(tries):
        try:
            r = requests.get(f"{API}/{path}", params=params, headers=UA, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(2 * (i + 1))
    raise RuntimeError(f"API {path} falló tras {tries} intentos: {last!r}")


def package_show(pid):
    j = get("package_show", {"id": pid})
    if not j.get("success"):
        return None
    res = j["result"]
    return res[0] if isinstance(res, list) else res


def package_list():
    return get("package_list")["result"]


def fold(s):
    """normaliza acentos y mayúsculas para filtrar slugs/títulos"""
    s = unicodedata.normalize("NFKD", s or "")
    return "".join(c for c in s if not unicodedata.combining(c)).lower()


def sha256(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            b = fh.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def sniff(path):
    """detección de tipo real (equivalente a `file`), para no guardar HTML como CSV."""
    head = Path(path).open("rb").read(4096)
    if head.startswith(b"PK\x03\x04"):
        return "xlsx/zip (OOXML)"
    if re.match(rb"^\xef\xbb\xbf?\s*<!DOCTYPE|^\s*<html", head, re.I):
        return "HTML (PÁGINA, NO DATO)"
    m = re.search(rb"[\r\n]", head)
    first = head[: m.start()] if m else head
    n_semi, n_com, n_pipe, n_tab = (first.count(c) for c in (b";", b",", b"|", b"\t"))
    sep = max((n_semi, ";"), (n_com, ","), (n_pipe, "|"), (n_tab, "\\t"))[1]
    enc = "utf-8-sig" if head.startswith(b"\xef\xbb\xbf") else "utf-8/latin-1"
    return f"texto delimitado sep={sep!r} enc~{enc}"


def download(url, dest, tries=4):
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 1024:
        print(f"  [skip] ya existe {dest.name} ({dest.stat().st_size/1e6:.2f} MB)")
        return dest
    for i in range(tries):
        try:
            with requests.get(url, headers=UA, timeout=300, stream=True) as r:
                r.raise_for_status()
                tmp = dest.with_suffix(dest.suffix + ".part")
                with open(tmp, "wb") as fh:
                    for chunk in r.iter_content(1 << 16):
                        fh.write(chunk)
                tmp.replace(dest)
                return dest
        except Exception as exc:  # noqa: BLE001
            print(f"  [retry {i+1}] {desc_name(url)}: {exc}")
            time.sleep(3 * (i + 1))
    raise RuntimeError(f"no se pudo descargar {url}")


def desc_name(url):
    return url.rsplit("/", 1)[-1][:70]


# --------------------------------------------------------------------------- #
# 1) Tabla de candidatos
# --------------------------------------------------------------------------- #
def tabla():
    rows = []
    for pid in CANDIDATOS:
        v = package_show(pid)
        if not v:
            print(f"  [sin metadata] {pid}")
            continue
        res = v.get("resources", [])
        DATA_FMT = ("csv", "txt", "excel", "xlsx", "zip", "data")
        data_res = [r for r in res if (r.get("format") or "").lower().lstrip(".") in DATA_FMT]
        biggest = max(data_res, key=lambda r: _mb(r.get("size"))) if data_res else None
        rows.append({
            "id": v.get("name"),
            "titulo": v.get("title"),
            "publicado": v.get("metadata_created"),
            "revision": v.get("revision_timestamp"),
            "licencia": v.get("license_title"),
            "n_recursos": len(res),
            "formatos": sorted({(r.get("format") or "?").lower() for r in res}),
            "mb_datos_total": round(sum(_mb(r.get("size")) for r in data_res), 2),
            "recurso_datos_mb": _mb(biggest.get("size")) if biggest else None,
            "url_datos": biggest.get("url") if biggest else None,
            "url_dataset": f"{BASE}/dataset/{v.get('name')}",
        })
        print(f"  · {v.get('title','?')[:80]}  |  {v.get('metadata_created')}")
    out = DOCS / "candidatos_pnda.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n[ok] {len(rows)} candidatos -> {out}")
    return rows


def _mb(size):
    """'47.48 MB' -> 47.48 ; '' -> 0"""
    if not size:
        return 0.0
    m = re.search(r"([\d.]+)\s*(GB|MB|KB|B)?", str(size), re.I)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = (m.group(2) or "B").upper()
    return {"GB": val * 1024, "MB": val, "KB": val / 1024, "B": val / 1e6}[unit]


# --------------------------------------------------------------------------- #
# 2) Descarga del elegido
# --------------------------------------------------------------------------- #
def descargar():
    v = package_show(ELEGIDO_ID)
    dest_dir = RAW / SLUG
    dest_dir.mkdir(parents=True, exist_ok=True)
    (dest_dir / "pnda_package.json").write_text(
        json.dumps(v, ensure_ascii=False, indent=1), encoding="utf-8")

    files = []
    for r in v["resources"]:
        fmt = (r.get("format") or "").lower().lstrip(".")
        if fmt not in ("csv", "xlsx", "excel"):
            continue
        name = r["url"].rsplit("/", 1)[-1]
        name = requests.utils.unquote(name)
        p = download(r["url"], dest_dir / name)
        info = {
            "archivo": p.name,
            "bytes": p.stat().st_size,
            "mb": round(p.stat().st_size / 1e6, 2),
            "sha256": sha256(p),
            "tipo_detectado": sniff(p),
            "url": r["url"],
            "nombre_recurso": r.get("name"),
            "formato_declarado": r.get("format"),
            "tamano_declarado": r.get("size"),
            "creado": r.get("created"),
            "ultima_modificacion": r.get("last_modified"),
        }
        files.append(info)
        print(f"  [ok] {p.name}  {info['mb']} MB  {info['sha256'][:16]}…")

    meta = {
        "dataset": {
            "titulo": v.get("title"),
            "id_ckan": v.get("id"),
            "slug": v.get("name"),
            "url_dataset": f"{BASE}/dataset/{v.get('name')}",
            "organizacion": v.get("author"),
            "licencia": v.get("license_title"),
            "publicado": v.get("metadata_created"),
            "revision": v.get("revision_timestamp"),
            "cobertura_temporal": "2020-01-01 a 2024-11-30",
            "descripcion": re.sub(r"<[^>]+>", " ", v.get("notes") or "").split(),
        },
        "archivos": files,
        "descargado_en": time.strftime("%Y-%m-%d %H:%M:%S %z"),
        "sha256_conjunto": hashlib.sha256(
            "".join(f["sha256"] for f in files).encode()).hexdigest(),
    }
    meta["dataset"]["descripcion"] = " ".join(meta["dataset"]["descripcion"])
    (dest_dir / "meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n[ok] meta.json -> {dest_dir/'meta.json'}")
    return meta


# --------------------------------------------------------------------------- #
# 3) Perfilado
# --------------------------------------------------------------------------- #
def perfil():
    d = RAW / SLUG
    csvs = sorted(d.glob("*.csv"))
    frames = []
    files_info = []
    for f in csvs:
        # separador y encoding se detectan del propio archivo
        with open(f, "rb") as fh:
            head = fh.readline().decode("utf-8-sig", errors="replace")
        sep = ";" if head.count(";") > head.count(",") else ","
        enc = "utf-8-sig"
        try:
            df = pd.read_csv(f, sep=sep, encoding=enc, dtype=str, low_memory=False)
        except UnicodeDecodeError:
            df = pd.read_csv(f, sep=sep, encoding="latin-1", dtype=str, low_memory=False)
        df["__archivo"] = f.name
        files_info.append({"archivo": f.name, "filas": len(df), "columnas": len(df.columns) - 1,
                           "separador": sep, "mb": round(f.stat().st_size / 1e6, 2)})
        frames.append(df)
    df = pd.concat(frames, ignore_index=True)

    # ---- columnas -----------------------------------------------------
    # columnas que son códigos o fechas aunque contengan solo dígitos
    CODIGOS = {"UBIGEO", "FECHA_MUESTRA", "FEC_RESULTADO_1", "FEC_RESULTADO_2", "FECHA_CORTE"}
    cols = []
    for c in [c for c in df.columns if c != "__archivo"]:
        s = df[c]
        num = pd.to_numeric(s, errors="coerce")
        es_num = num.notna().mean() > 0.95 and s.nunique() > 10 and c not in CODIGOS
        cols.append({
            "columna": c,
            "tipo_inferido": "código/fecha (texto)" if c in CODIGOS else
                             ("numérica" if es_num else "categórica/texto"),
            "nulos_pct": round(s.isna().mean() * 100, 2),
            "n_unicos": int(s.nunique()),
            "ejemplo": next((x for x in s.dropna().tolist() if str(x).strip()), None),
        })

    # ---- numéricas ----------------------------------------------------
    df["creatinina_mgdl"] = pd.to_numeric(
        df.apply(lambda r: r["RESULTADO_1"] if "CREATININA" in str(r["PROCEDIMIENTO_1"]).upper()
                 else r["RESULTADO_2"], axis=1), errors="coerce")
    df["glucosa_mgdl"] = pd.to_numeric(
        df.apply(lambda r: r["RESULTADO_1"] if "GLUCOSA" in str(r["PROCEDIMIENTO_1"]).upper()
                 else r["RESULTADO_2"], axis=1), errors="coerce")
    df["edad_paciente"] = pd.to_numeric(df["EDAD_PACIENTE"], errors="coerce")
    df["edad_medico"] = pd.to_numeric(df["EDAD_MEDICO"], errors="coerce")

    numericas = {}
    for c in ["edad_paciente", "edad_medico", "creatinina_mgdl", "glucosa_mgdl"]:
        s = df[c].dropna()
        numericas[c] = {
            "n": int(s.size), "min": round(float(s.min()), 3), "max": round(float(s.max()), 3),
            "media": round(float(s.mean()), 3), "desvio": round(float(s.std()), 3),
            "p25": round(float(s.quantile(.25)), 3), "mediana": round(float(s.median()), 3),
            "p75": round(float(s.quantile(.75)), 3),
        }

    # ---- variable objetivo de clasificación ---------------------------
    diag = df["COD_DIAG"].fillna("SIN_DATO")
    hist_diag = (diag.value_counts().rename_axis("clase").reset_index(name="n")
                 .assign(pct=lambda x: (x.n / len(df) * 100).round(2)))
    mapa = {"N18.1": "Leve (estadio 1-2)", "N18.2": "Leve (estadio 1-2)",
            "N18.3": "Moderada (estadio 3)", "N18.4": "Avanzada (estadio 4)",
            "N18.5": "Terminal (estadio 5)", "N18.6": "Terminal (estadio 5)",
            "N18.9": "No especificada", "I12.0": "ERC hipertensiva",
            "I12.9": "ERC hipertensiva"}
    grupo = diag.map(mapa).fillna("Otro")
    hist_grupo = (grupo.value_counts().rename_axis("clase").reset_index(name="n")
                  .assign(pct=lambda x: (x.n / len(df) * 100).round(2)))

    # estado glucémico (criterios ADA sobre glucosa en ayunas)
    bins = [-1, 99.99, 125.99, 1e9]
    labs = ["Normoglucemia (<100)", "Prediabetes (100-125)", "Hiperglucemia (>=126)"]
    glu = pd.cut(df["glucosa_mgdl"], bins=bins, labels=labs)
    hist_glu = (glu.value_counts().rename_axis("clase").reset_index(name="n")
                .assign(pct=lambda x: (x.n / len(df) * 100).round(2)))

    # ---- outliers fisiológicamente imposibles -------------------------
    crea_bad = int(((df.creatinina_mgdl > 20) | (df.creatinina_mgdl <= 0)).sum())
    glu_bad = int(((df.glucosa_mgdl > 700) | (df.glucosa_mgdl < 20)).sum())

    # ---- dataset limpio (rangos fisiológicos) --------------------------
    limpio = df[(df.creatinina_mgdl > 0) & (df.creatinina_mgdl <= 20)
                & (df.glucosa_mgdl >= 20) & (df.glucosa_mgdl <= 600)].copy()
    pares = int((df["PROCEDIMIENTO_1"].str.contains("CREATININA", na=False)
                 & df["PROCEDIMIENTO_2"].str.contains("GLUCOSA", na=False)).sum())
    limpieza = {
        "filas_limpias": int(len(limpio)),
        "filas_descartadas": int(len(df) - len(limpio)),
        "pct_descartado": round((1 - len(limpio) / len(df)) * 100, 2),
        "creatinina_limpia": {k: round(float(v), 3) for k, v in {
            "min": limpio.creatinina_mgdl.min(), "p25": limpio.creatinina_mgdl.quantile(.25),
            "mediana": limpio.creatinina_mgdl.median(), "media": limpio.creatinina_mgdl.mean(),
            "p75": limpio.creatinina_mgdl.quantile(.75), "p99": limpio.creatinina_mgdl.quantile(.99),
            "max": limpio.creatinina_mgdl.max(), "desvio": limpio.creatinina_mgdl.std()}.items()},
        "glucosa_limpia": {k: round(float(v), 3) for k, v in {
            "min": limpio.glucosa_mgdl.min(), "p25": limpio.glucosa_mgdl.quantile(.25),
            "mediana": limpio.glucosa_mgdl.median(), "media": limpio.glucosa_mgdl.mean(),
            "p75": limpio.glucosa_mgdl.quantile(.75), "p99": limpio.glucosa_mgdl.quantile(.99),
            "max": limpio.glucosa_mgdl.max(), "desvio": limpio.glucosa_mgdl.std()}.items()},
        "creatinina_por_estadio": {
            str(k): {"n": int(g.size), "mediana": round(float(g.median()), 2), "media": round(float(g.mean()), 2)}
            for k, g in limpio.groupby("COD_DIAG")["creatinina_mgdl"]},
        "glucosa_por_estadio": {
            str(k): {"n": int(g.size), "media": round(float(g.mean()), 2)}
            for k, g in limpio.groupby("COD_DIAG")["glucosa_mgdl"]},
        "correlaciones": {
            "creat_edad": round(float(limpio.creatinina_mgdl.corr(limpio.edad_paciente)), 3),
            "creat_glucosa": round(float(limpio.creatinina_mgdl.corr(limpio.glucosa_mgdl)), 3),
            "glucosa_edad": round(float(limpio.glucosa_mgdl.corr(limpio.edad_paciente)), 3),
        },
        "orden_procedimientos_invertidos": pares,
        "extras": {
            "sexo": df["SEXO_PACIENTE"].value_counts().to_dict(),
            "unidades_1": df["UNIDADES_1"].value_counts().to_dict(),
            "unidades_2": df["UNIDADES_2"].value_counts().to_dict(),
            "servicio_top5": df["SERVICIO_HOSPITALARIO"].value_counts().head(5).to_dict(),
            "departamento_top5": df["DEPARTAMENTO"].value_counts().head(5).to_dict(),
            "anios": sorted(df["FECHA_MUESTRA"].str[:4].unique().tolist()),
        },
        "hist_estadio_limpio": (limpio["COD_DIAG"].map(mapa).fillna("Otro")
                                .value_counts().rename_axis("clase").reset_index(name="n")
                                .assign(pct=lambda x: (x.n / len(limpio) * 100).round(2))
                                .to_dict(orient="records")),
    }

    prof = {
        "dataset": {"titulo": "Exámenes de Laboratorio de Consulta Externa — Enfermedad Renal (EsSalud)",
                    "slug": SLUG, "id_ckan": ELEGIDO_ID},
        "archivos": files_info,
        "filas": int(len(df)),
        "columnas": int(len([c for c in df.columns if not c.startswith("__") and c not in
                             ("creatinina_mgdl", "glucosa_mgdl", "edad_paciente", "edad_medico")])),
        "tabla_columnas": cols,
        "numericas": numericas,
        "hist_estadio_cie10": hist_diag.to_dict(orient="records"),
        "hist_estadio_agrupado": hist_grupo.to_dict(orient="records"),
        "hist_estado_glucemico": hist_glu.to_dict(orient="records"),
        "duplicados_exactos": int(df.drop(columns=["__archivo"]).duplicated().sum()),
        "pacientes_unicos": int(df["ID_PACIENTE"].nunique()),
        "medicos_unicos": int(df["ID_MEDICO"].nunique()),
        "ipress_unicas": int(df["IPRESS"].nunique()),
        "departamentos": int(df["DEPARTAMENTO"].nunique()),
        "rango_fechas": [str(df["FECHA_MUESTRA"].min()), str(df["FECHA_MUESTRA"].max())],
        "outliers_creatinina": crea_bad,
        "outliers_glucosa": glu_bad,
        "limpieza": limpieza,
    }
    DOCS.mkdir(parents=True, exist_ok=True)
    (DOCS / "perfil_elegido.json").write_text(
        json.dumps(prof, ensure_ascii=False, indent=1), encoding="utf-8")

    # ---- salida legible ----------------------------------------------
    print(f"\nFILAS: {prof['filas']:,}  COLUMNAS: {prof['columnas']}")
    print("\nARCHIVOS:")
    for f in files_info:
        print(f"  {f['archivo']}: {f['filas']:,} filas x {f['columnas']} col  ({f['mb']} MB, sep={f['separador']!r})")
    print("\nNUMÉRICAS:")
    for k, v in numericas.items():
        print(f"  {k:16s} n={v['n']:,} min={v['min']} p25={v['p25']} med={v['mediana']} media={v['media']} p75={v['p75']} max={v['max']} sd={v['desvio']}")
    print("\nHISTOGRAMA COD_DIAG (CIE-10):")
    for r in prof["hist_estadio_cie10"]:
        print(f"  {r['clase']:8s} {r['n']:>7,}  {r['pct']:>6.2f}%")
    print("\nHISTOGRAMA ESTADIO AGRUPADO (target clasificación):")
    for r in prof["hist_estadio_agrupado"]:
        print(f"  {r['clase']:24s} {r['n']:>7,}  {r['pct']:>6.2f}%")
    print("\nHISTOGRAMA ESTADO GLUCÉMICO:")
    for r in prof["hist_estado_glucemico"]:
        print(f"  {r['clase']:24s} {r['n']:>7,}  {r['pct']:>6.2f}%")
    print(f"\nPacientes únicos: {prof['pacientes_unicos']:,} | duplicados exactos: {prof['duplicados_exactos']}")
    print(f"Outliers creatinina (>20 o <=0): {crea_bad} | glucosa (>700 o <20): {glu_bad}")
    print("\nLIMPIEZA (rangos fisiológicos):")
    L = prof["limpieza"]
    print(f"  filas limpias {L['filas_limpias']:,} ({L['pct_descartado']}% descartado)")
    print(f"  creatinina  min={L['creatinina_limpia']['min']} med={L['creatinina_limpia']['mediana']} media={L['creatinina_limpia']['media']} p99={L['creatinina_limpia']['p99']} max={L['creatinina_limpia']['max']} sd={L['creatinina_limpia']['desvio']}")
    print(f"  glucosa     min={L['glucosa_limpia']['min']} med={L['glucosa_limpia']['mediana']} media={L['glucosa_limpia']['media']} p99={L['glucosa_limpia']['p99']} max={L['glucosa_limpia']['max']} sd={L['glucosa_limpia']['desvio']}")
    print(f"  creatinina por estadio: {L['creatinina_por_estadio']}")
    print(f"  correlaciones: {L['correlaciones']}")
    print(f"  filas con PROCEDIMIENTO_1/2 invertidos: {L['orden_procedimientos_invertidos']:,}")
    print(f"Rango fechas: {prof['rango_fechas']}")
    print(f"\n[ok] perfil -> {DOCS/'perfil_elegido.json'}")
    return prof


# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tabla", action="store_true", help="tabla de candidatos vía API (sin descargar)")
    ap.add_argument("--descargar", action="store_true", help="descarga los recursos del elegido")
    ap.add_argument("--perfilar", action="store_true", help="perfila el elegido")
    a = ap.parse_args()
    if not (a.tabla or a.descargar or a.perfilar):
        a.tabla = a.descargar = a.perfilar = True

    if a.tabla:
        print("== TABLA DE CANDIDATOS (PNDA) ==")
        tabla()
    if a.descargar:
        print("\n== DESCARGA DEL DATASET ELEGIDO ==")
        descargar()
    if a.perfilar:
        print("\n== PERFILADO ==")
        perfil()


if __name__ == "__main__":
    sys.exit(main())

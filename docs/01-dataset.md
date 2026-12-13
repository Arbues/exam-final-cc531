# 01 — Dataset de SALUD elegido (PNDA) — Examen Final CC531

**Equipo:** Pezo Sergio + Pérez Arbués · **Curso:** CC531 Análisis en Macrodatos (UNI, 2026-2)
**Fecha de este informe:** 13-dic-2026 · **Estado:** dataset descargado, verificado y perfilado.

---

## 1. Veredicto en una tabla

| Campo | Valor |
|---|---|
| **Título exacto** | Exámenes de Laboratorio de Consulta Externa de Pacientes Diagnosticados con Patologías Relacionadas a Enfermedad Renal - [Seguro Social de Salud - EsSalud] |
| **Fuente** | Plataforma Nacional de Datos Abiertos del Perú (PNDA) — productor: **EsSalud** (sistema EsSI) |
| **URL del dataset** | https://www.datosabiertos.gob.pe/dataset/ex%C3%A1menes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patolog%C3%ADas-11 |
| **ID CKAN** | `d9636e10-f386-48de-8206-54ac70e0fdc1` |
| **Fecha de publicación** | **31/05/2024** (`metadata_created`); última revisión **05/12/2024** (`revision_timestamp`) |
| **Cobertura de los datos** | 01/01/2020 → **30/11/2024** (1,569 fechas de muestra distintas) |
| **Licencia** | Open Data Commons Attribution (ODC-BY) |
| **Volumen medido** | **139,161 filas** × 26/28 columnas · **60.17 MB** en disco (3 archivos) |
| **Variable objetivo regresión (MLP, SVM)** | `creatinina_mgdl` (mg/dL, continua) — alternativa `glucosa_mgdl` |
| **Variable objetivo clasificación (RF, KNN)** | `estadio_erc` — 5 clases, máx. **28.53 %** |
| **Carpeta local** | `data/raw/examenes-laboratorio-enfermedad-renal-essalud/` |

---

## 2. Método de búsqueda en la PNDA (y por qué no se usó `package_search`)

La API documentada `…/api/3/action/package_search?q=salud&rows=100` **no es usable hoy** desde este
entorno: el WAF del portal (`Server: CW`) responde **301 → `/salud`** (reescribe la ruta y pierde el
parámetro `q`) y con parámetros Solr (`q=title:salud`, `fq=…`) responde **404 con HTML**.

Comprobado:

```console
$ curl -sS -o /dev/null -D - "https://www.datosabiertos.gob.pe/api/3/action/package_search?q=salud&rows=2"
HTTP/1.1 301 Moved Permanently
Location: https://www.datosabiertos.gob.pe/salud?rows=2
$ curl -sS -o /dev/null -D - "https://www.datosabiertos.gob.pe/api/3/action/package_list"
HTTP/1.1 200 OK
Content-Type: application/json
```

Ruta alternativa usada (la que implementa `scripts/perfilar_candidatos.py`):

1. `package_list` → **3,652 datasets** en el portal.
2. Filtro local por 60 palabras clave de salud (`salud, mortalidad, nacid, vacun, epidemi, nutric,
   hospital, atencion, enferm, cancer, oncol, mental, dialisis, anemia, dengue, …`) → **344 slugs**.
3. `package_show?id=<slug>` para cada candidato → título, fechas, licencia, recursos, tamaños.
4. Descarga con `curl`/`requests` + `-L`, verificación de tipo real (cabecera mágica, no extensión),
   `sha256`, y perfilado con pandas.

> Nota técnica: `package_show` en este portal devuelve `result` como **lista de un elemento**, no como
> objeto; el script lo normaliza.

---

## 3. Candidatos evaluados (19) y motivo de descarte

Tamaños = suma de recursos de datos declarados por la API (columna `mb_datos_total` de
`docs/candidatos_pnda.json`, generado por el script). "Medido" = verificado abriendo el archivo.

| # | Dataset (PNDA) | Publicado | Tamaño datos | Veredicto / motivo |
|---|---|---|---|---|
| **1** | **Exámenes de Laboratorio… Enfermedad Renal (EsSalud)** | **31/05/2024** | **57.38 MB** | **ELEGIDO** — decimales reales + 5 clases balanceadas + 139k filas |
| 2 | Exámenes de Laboratorio… **Hipertensión** (EsSalud) | 31/05/2024 | 217.12 MB | Descartado **con medición**: 503,638 filas pero `COD_DIAG` = **I10 en 88.5 %** → clasificación degenerada (>70 % en una clase) |
| 3 | Exámenes de Laboratorio… **Obesidad** (EsSalud) | 31/05/2024 | 139.14 MB | Misma familia y esquema; no se perfiló a fondo porque el de ERC ya cumplía todos los criterios con balance de clases verificado |
| 4 | Exámenes de Laboratorio… **Diabetes** (EsSalud) | 31/05/2024 | 272.29 MB | Tema **diabetes** ya ocupado por otro grupo (SIS, ítem 4 del listado de prohibidos); se evita cualquier solapamiento temático |
| 5 | ATENCIONES DE COBERTURA DE **HEMODIÁLISIS–DIÁLISIS PERITONIAL 2024** (FISSAL) | 28/06/2024 | 81.15 MB | Descartado **con medición**: cabecera leída — todas las columnas son texto/fecha (`TIPO_IPRESS, SEXO, PRESTACION, HEMODIALISIS=SI/NO`); **no hay ninguna variable decimal** para regresión |
| 6 | ATENCIONES DE COBERTURA DE **ENFERMEDAD RENAL CRÓNICA 2022** (FISSAL) | 30/05/2023 | 239.36 MB | Sí tiene `MONTO_BRUTO` decimal, pero es la **misma familia "atenciones de cobertura FISSAL"** que el dataset oncológico ya expuesto por otro grupo, y es de 2022 |
| 7 | **Prestaciones de salud liquidadas – IAFAS EPS** (SUSALUD) | 14/11/2025 | **8,136 MB** | Rechazado por **doble motivo**: (a) es la data de cobertura prestacional del **sector privado de SUSALUD**, solapa con el ítem 2 de los prohibidos; (b) 478 MB **por mes** y 8.1 GB el conjunto → supera el límite de 500 MB de la consigna |
| 8 | Vigilancia Epidemiológica de **dengue** | 22/11/2023 | 112.41 MB | Caso a caso y actualizado a 2025, pero **sin variable decimal continua**: sus numéricas son códigos (`ano`, `semana`, `edad`, `ubigeo`); habría que inventar el target |
| 9 | Vigilancia epidemiológica de **IRA** | 24/11/2023 | 135.07 MB | Agregado distrito-semana con conteos (`ira_no_neumonia`, `neumonias_men5`, …): distribución **inflada en ceros** → regresión sin señal útil |
| 10 | Vigilancia epidemiológica de **EDA** | 24/11/2023 | 110.41 MB | Idéntico problema: conteos agregados por distrito y semana |
| 11 | Vigilancia epidemiológica de **Malaria** | 24/11/2023 | 69.30 MB | Igual que dengue: caso a caso, sin decimales |
| 12 | **Egresos Hospitalarios 2025** – INSNSB | 06/02/2026 | 0.48 MB | Muy reciente pero **volumen insuficiente** (<1 MB, unos miles de filas) y solo edad/fechas |
| 13 | **Pacientes Nuevos 2022-2026** – INEN | 17/04/2023 | 10.02 MB | Solo edad, ubigeo y `CANT_ATENCIONES_CEX`; sin variable decimal con variabilidad |
| 14 | **Padrón de Vacunados COVID-19** – Tacna | 01/04/2026 | 76.41 MB | Muy reciente y con volumen, pero **7 columnas sin ningún decimal** (fecha, género, edad, dosis, riesgo, establecimiento, fabricante) |
| 15 | **Enfermedades Oncológicas 2023-2025** (FISSAL) | 05/12/2025 | 284.76 MB | **Es el mismo archivo** `reporte_datos_abiertos.txt` que el dataset *fissal-atenciones-de-cobertura-oncológica-2025* ya ocupado → **prohibido** |
| 16 | **Fallecidos SINADEF** (MINSA) | 21/05/2020 | 0.01 MB | El dato no está en la PNDA: es un enlace a `drive.minsa.gob.pe` que responde **HTTP 403**; no se puede verificar tamaño ni formato |
| 17 | Estado nutricional en adultos 18-59 (CENAN) | 10/04/2023 | 9.38 MB (zip) | Encuesta 2017-2018, volumen bajo y sin actualización |
| 18 | Tamizajes cáncer de cuello uterino – DIRIS Lima Centro 2023 | 19/07/2023 | 1.61 MB | Volumen insuficiente |
| 19 | Población con diagnósticos de Salud Mental – Tacna | 06/04/2026 | 0.91 MB | Muy reciente pero volumen insuficiente |

**Verificación de no-duplicidad** contra los 7 datasets prohibidos y contra las evaluaciones previas
(SalesJan2009, OSINERGMIN, red de gas): ninguno de los 19 coincide. El elegido es de **EsSalud**
(no SIS, no SUSALUD, no FISSAL, no MINSA-CNV, no INS-CENAN) y su tema es **enfermedad renal crónica
medida por laboratorio**, no morbilidad regional ni nacidos vivos.

---

## 4. Por qué este dataset sirve para MLlib (con números medidos)

### 4.1 Variable objetivo de REGRESIÓN — `creatinina_mgdl`

Cada fila trae **dos** resultados de laboratorio (creatinina y glucosa), pero el orden de las columnas
está **invertido en 90,804 de 139,161 filas** (65 %): `PROCEDIMIENTO_1` puede ser creatinina o glucosa.
Es decir, la columna `RESULTADO_1` **no es comparable consigo misma** hasta hacer el *unpivot*
(`CASE WHEN PROCEDIMIENTO_1 LIKE '%CREATININA%' THEN RESULTADO_1 ELSE RESULTADO_2 END`).
Este es justamente el trabajo de transformación del ELT y queda documentado aquí.

Estadísticos medidos (mg/dL):

| | n | mín | p25 | mediana | media | p75 | p99 | máx | desv. |
|---|---|---|---|---|---|---|---|---|---|
| crudo (`RESULTADO_1/2` sin filtrar) | 139,161 | 0.0 | 1.08 | 1.60 | 6.11 | 4.27 | — | **1000.0** | 37.74 |
| **limpio** (0 < x ≤ 20 y glucosa 20-600) | **135,941** | 0.01 | 1.07 | **1.60** | **3.34** | 4.00 | 15.58 | 20.0 | **3.67** |

- Los valores `1000`, `997`, `0.0` son errores de digitación: se descarta **2.31 %** (3,220 filas) con
  el filtro fisiológico. Se conserva el 97.7 % del dataset.
- **Variabilidad real**: desvío 3.67 sobre media 3.34 (CV ≈ 110 %); el rango útil va de 0.01 a 20 mg/dL.
- **Señal medida** (media de creatinina por estadio CIE-10): N18.1 **0.87** → N18.2 **1.06** →
  N18.3 **1.53** → N18.4 **2.64** → N18.5 **5.49** → N18.6 **8.98** mg/dL. Monótona y con separación
  amplia: hay estructura que un MLP/SVM puede aprender.
- Correlaciones: `creatinina ~ edad` = **−0.393** (los mayores llegan con menos masa muscular),
  `creatinina ~ glucosa` = −0.068, `glucosa ~ edad` = 0.006.
- **Recomendación**: entrenar sobre `log1p(creatinina)` para estabilizar la cola derecha y reportar
  RMSE/MAE en la escala original (destransformando).

Alternativa igual de válida: `glucosa_mgdl` (limpia: mediana 98, media 111.19, p99 318.3, máx 600,
desv. 46.50).

### 4.2 Variable objetivo de CLASIFICACIÓN — `estadio_erc` (5 clases)

Derivada de `COD_DIAG` (CIE-10), agrupando los estadios:

| Clase | Códigos CIE-10 | Filas | % |
|---|---|---|---|
| Moderada (estadio 3) | N18.3 | 39,701 | **28.53 %** |
| Terminal (estadio 5) | N18.5 + N18.6 | 35,351 | **25.40 %** |
| No especificada | N18.9 | 34,972 | **25.13 %** |
| Leve (estadio 1-2) | N18.1 + N18.2 | 14,247 | **10.24 %** |
| Avanzada (estadio 4) | N18.4 | 13,945 | **10.02 %** |
| *(excluida)* ERC hipertensiva | I12.0 + I12.9 | 945 | 0.68 % |

→ **Ninguna clase supera el 28.53 %** y la menor pesa 10.02 %: pasa el criterio de no degeneración
con holgura (el límite era 60-70 %). La clase residual `I12.x` (0.68 %) se excluye por tamaño.

> Sobre el dataset **limpio** (135,941 filas, el que se usará para modelar) la proporción se mantiene
> prácticamente igual: 28.99 % / 25.38 % / 24.42 % / 10.43 % / 10.14 % (+ 0.65 % ERC hipertensiva).
> Es decir, el filtro de outliers **no altera el balance de clases**.

Distribución cruda por código, para trazabilidad:

| N18.3 | N18.9 | N18.6 | N18.4 | N18.2 | N18.5 | N18.1 | I12.0 | I12.9 |
|---|---|---|---|---|---|---|---|---|
| 39,701 (28.53 %) | 34,972 (25.13 %) | 29,314 (21.06 %) | 13,945 (10.02 %) | 10,468 (7.52 %) | 6,037 (4.34 %) | 3,779 (2.72 %) | 849 (0.61 %) | 96 (0.07 %) |

**Alternativa de clasificación de 3 clases** (criterios ADA sobre glucosa en ayunas), si se prefiere un
problema con etiqueta clínica más "externa":

| Clase | Regla | Filas | % |
|---|---|---|---|
| Normoglucemia | < 100 mg/dL | 76,266 | 54.80 % |
| Prediabetes | 100 – 125 mg/dL | 37,077 | 26.64 % |
| Hiperglucemia | ≥ 126 mg/dL | 25,818 | 18.55 % |

> ⚠️ **Fuga de información (leakage) a evitar**: el estadio CIE-10 se *define* a partir de la
> creatinina (vía TFG estimada). Por eso:
> - para **clasificar el estadio**, las features NO deben incluir `creatinina_mgdl` (sí edad, sexo,
>   glucosa, servicio, red, departamento, año/mes);
> - para **regresar la creatinina**, se puede usar el estadio como feature, pero entonces el R² alto es
>   esperable y hay que decirlo en el informe. La variante honesta es sin `COD_DIAG`.
> - El split train/test debe ser **por `ID_PACIENTE`** (65,612 pacientes), no por fila: hay pacientes
>   con varias atenciones y partir por fila infla las métricas.

### 4.3 Volumen y forma

- **139,161 filas** × 26 columnas (archivo 1) / 28 columnas (archivo 2, añade `DIFERIMIENTO_1/2`).
- 60.17 MB en disco → cabe en HDFS sin problema y es suficiente para que el *speedup* cluster vs.
  1 nodo se note (no es un juguete de 5 mil filas ni un monstruo de 2 GB).
- 25 departamentos, 236 IPRESS, 31 redes asistenciales, 48 servicios, 3,480 médicos.
- 5 duplicados exactos (se eliminan en la capa *Transform*).

---

## 5. Columnas, tipos y % de nulos (calculado con pandas sobre los archivos descargados)

Salida de `scripts/perfilar_candidatos.py --perfilar` (JSON completo en `docs/perfil_elegido.json`):

| Columna | Tipo inferido | % nulos | N únicos |
|---|---|---|---|
| `FECHA_CORTE` | código/fecha (texto) | 0.00 | 2 |
| `DEPARTAMENTO` | categórica/texto | 0.00 | 25 |
| `PROVINCIA` | categórica/texto | 0.00 | 94 |
| `DISTRITO` | categórica/texto | 0.00 | 193 |
| `UBIGEO` | código/fecha (texto) | 0.00 | 198 |
| `RED` | categórica/texto | 0.00 | 31 |
| `IPRESS` | categórica/texto | 0.00 | 236 |
| `ID_PACIENTE` | categórica/texto (anonimizado) | 0.00 | 65,612 |
| `EDAD_PACIENTE` | **numérica** (entero) | 0.00 | 106 |
| `SEXO_PACIENTE` | categórica/texto | 0.00 | 2 |
| `EDAD_MEDICO` | **numérica** (entero) | 0.00 | 54 |
| `ID_MEDICO` | categórica/texto (anonimizado) | 0.00 | 3,480 |
| `COD_DIAG` | categórica/texto (CIE-10) | 0.00 | 9 |
| `DIAGNOSTICO` | categórica/texto | 0.00 | 9 |
| `AREA_HOSPITALARIA` | categórica/texto (constante) | 0.00 | 1 |
| `SERVICIO_HOSPITALARIO` | categórica/texto | 0.00 | 48 |
| `ACTIVIDAD_HOSPITALARIA` | categórica/texto | 0.00 | 10 |
| `FECHA_MUESTRA` | código/fecha (texto, `YYYYMMDD`) | 0.00 | 1,569 |
| `FEC_RESULTADO_1` | código/fecha (texto) | 0.00 | 1,601 |
| `PROCEDIMIENTO_1` | categórica/texto | 0.00 | 2 |
| `RESULTADO_1` | **numérica** (decimal) | 0.00 | 7,655 |
| `UNIDADES_1` | categórica/texto | 0.00 | 2 |
| `FEC_RESULTADO_2` | código/fecha (texto) | 0.00 | 1,601 |
| `PROCEDIMIENTO_2` | categórica/texto | 0.00 | 2 |
| `RESULTADO_2` | **numérica** (decimal) | 0.00 | 8,895 |
| `UNIDADES_2` | categórica/texto | 0.00 | 2 |
| `DIFERIMIENTO_1` | categórica/texto (solo archivo 2) | **82.89** | 53 |
| `DIFERIMIENTO_2` | categórica/texto (solo archivo 2) | **82.89** | 50 |

Observaciones de calidad:

- **No hay nulos** en ninguna columna sustantiva; la única con nulos es `DIFERIMIENTO_*` (82.89 %),
  que además **solo existe en el segundo archivo** → es un cambio de esquema entre cortes.
- `AREA_HOSPITALARIA` es constante (`CONSULTA EXTERNA`): se descarta como feature.
- `UNIDADES_1/2` mezcla `mg/dL` con `mmol/lt`: **2,880 filas en mmol/L (2.07 %)** frente a 275,442 en
  mg/dL → hay que normalizar unidades (×88.4 para creatinina) o filtrar a mg/dL antes de modelar.
- `SEXO_PACIENTE`: 74,520 masculino (53.6 %) / 64,641 femenino (46.4 %). `SERVICIO_HOSPITALARIO`:
  NEFROLOGÍA 94,926 (68.2 %), MEDICINA GENERAL 17,548, MEDICINA INTERNA 9,502.
- Los identificadores de paciente y médico están **cifrados con base64** (anonimización de EsSalud);
  no son datos personales utilizables, pero sirven para agrupar.
- Codificación: **UTF-8 sin BOM**, separador **`;`**, saltos CRLF, años 2020-2024.

---

## 6. Archivos descargados (verificados en disco)

Carpeta: `data/raw/examenes-laboratorio-enfermedad-renal-essalud/`

| Archivo | Bytes | MB | Filas × Cols | SHA-256 |
|---|---|---|---|---|
| `Dataset_ExamenesLaboratorio_ConsultaExterna_PatologíasRelacionadas_EnfermedadRenal_202001_202404.csv` | 49,791,254 | 49.79 | 115,349 × 26 | `a803a58545d3d8f1f5dbfea27c95334f7d76c701dcffc2b48c00068b0b3d31c4` |
| `Dataset_ExamenesLaboratorio_ConsultaExterna_PatologíasRelacionadas_EnfermedadRenal_202405_202411.csv` | 10,368,496 | 10.37 | 23,812 × 28 | `0bcd5a2a5c4e1a9a8ac800024b67414301f990a7113662f2779164cf9dbfc303` |
| `Diccionario_ExamenesLaboratorio_ConsultaExterna_PatologíasRelacionadas_EnfermedadRenal.xlsx` | 12,684 | 0.01 | — (diccionario) | `ada374af7e49e760260694c447ab0afef140e9689b4c27fc60fd0ef473082a3d` |
| `meta.json` | — | — | metadatos + URLs + sha256 | — |
| `pnda_package.json` | — | — | respuesta cruda de `package_show` | — |

SHA-256 del conjunto (concatenación de los hashes): `5b0818b8ac399f7a6f81dff09ef8f2bf88026200c1015b965d81a58202e9dd6c`

**Control cruzado con el propio publicador**: la descripción del recurso dice *"De las 256,930 filas
obtenidas, el Dataset fue refinado a 115,349 filas"*. Nuestro conteo del primer archivo es
**exactamente 115,349** → la descarga está íntegra.

URLs de los recursos:

- https://www.datosabiertos.gob.pe/sites/default/files/Dataset_ExamenesLaboratorio_ConsultaExterna_Patolog%C3%ADasRelacionadas_EnfermedadRenal_202001_202404.csv
- https://www.datosabiertos.gob.pe/sites/default/files/Dataset_ExamenesLaboratorio_ConsultaExterna_Patolog%C3%ADasRelacionadas_EnfermedadRenal_202405_202411.csv
- https://www.datosabiertos.gob.pe/sites/default/files/Diccionario_ExamenesLaboratorio_ConsultaExterna_Patolog%C3%ADasRelacionadas_EnfermedadRenal.xlsx

---

## 7. Reproducibilidad

```bash
cd /home/arbues/macrodatos/exam_final

# entorno (no se instala nada global)
uv run --with pandas,requests python scripts/perfilar_candidatos.py

# o por etapas
uv run --with pandas,requests python scripts/perfilar_candidatos.py --tabla      # 19 candidatos vía API
uv run --with pandas,requests python scripts/perfilar_candidatos.py --descargar  # baja a data/raw/<slug>/
uv run --with pandas,requests python scripts/perfilar_candidatos.py --perfilar   # perfil + docs/perfil_elegido.json
```

Salidas del script:

- `docs/candidatos_pnda.json` — tabla de los 19 candidatos con fechas, licencia, tamaños y URLs.
- `docs/perfil_elegido.json` — perfil completo (columnas, nulos, numéricas, histogramas, limpieza y
  `extras` con sexo, unidades y servicios).
- `data/raw/examenes-laboratorio-enfermedad-renal-essalud/meta.json` — metadatos + sha256.

Comandos de verificación manual usados:

```console
$ cd data/raw/examenes-laboratorio-enfermedad-renal-essalud
$ file *.csv
…: Unicode text, UTF-8 text, with very long lines (461)
$ wc -l Dataset_ExamenesLaboratorio_ConsultaExterna_PatologíasRelacionadas_EnfermedadRenal_202001_202404.csv
115350        # 115,349 filas + cabecera
$ sha256sum *.csv
```

---

## 8. Riesgos y salvaguardas para la fase Spark

| Riesgo | Salvaguarda |
|---|---|
| `RESULTADO_1/2` con procedimientos invertidos (65 % de filas) | Unpivot explícito por `PROCEDIMIENTO_1/2` en el ELT (Spark SQL `CASE WHEN`) |
| Outliers de digitación (creatinina 1000, glucosa 0) | Filtro fisiológico; se documenta el 2.31 % descartado |
| Leakage estadio ↔ creatinina | Clasificación sin creatinina como feature; regresión sin `COD_DIAG` en la variante honesta |
| Fugas por paciente repetido | `train/test` split por `ID_PACIENTE` (65,612 pacientes) |
| Cambio de esquema entre cortes (`DIFERIMIENTO_*` solo en el 2.º archivo) | `unionByName(allowMissingColumns=True)` o SELECT explícito |
| Unidades mezcladas (`mmol/lt`, 2,880 filas) | Normalizar a mg/dL o filtrar a mg/dL |
| `AREA_HOSPITALARIA` constante | Excluir del vector de features |

---

## 9. Candidatos de respaldo

Si el docente observara algún problema con el elegido, los dos respaldos —ya explorados, no solo
listados— son:

1. **Exámenes de Laboratorio… Hipertensión (EsSalud, 31/05/2024, 217.12 MB, 503,638 filas).**
   *Motivo por el que no se eligió:* `COD_DIAG` está dominado por `I10` (**88.5 %**), así que la
   clasificación sería degenerada; habría que inventar la etiqueta (p. ej. banda de creatinina), lo que
   la vuelve circular con la variable de regresión. Ventaja: el doble de filas.
2. **Vigilancia Epidemiológica de Dengue (MINSA, 22/11/2023, 112.41 MB, 15 columnas, datos 2000-2025).**
   *Motivo por el que no se eligió:* **no tiene ninguna variable decimal continua**; todas sus
   numéricas son códigos (`ano`, `semana`, `edad`, `ubigeo`) y el target tendría que fabricarse por
   agregación (casos por distrito-semana), lo que traslada el problema a un conteo con exceso de ceros.
   Ventaja: es el dataset más "grande" en filas caso a caso y el más citado en epidemiología peruana.

---

## 10. Referencia del dataset (para el informe y la presentación)

> EsSalud (2024). *Exámenes de Laboratorio de Consulta Externa de Pacientes Diagnosticados con
> Patologías Relacionadas a Enfermedad Renal*. Plataforma Nacional de Datos Abiertos del Perú.
> Publicado el 31/05/2024, revisado el 05/12/2024. Licencia ODC-BY.
> https://www.datosabiertos.gob.pe/dataset/exámenes-de-laboratorio-de-consulta-externa-de-pacientes-diagnosticados-con-patologías-11

No se localizaron publicaciones académicas que hayan usado *esta* extracción específica (búsqueda
web del 13-dic-2026); el propio diccionario del dataset documenta el proceso de refinamiento
(256,930 → 115,349 filas) y la fuente primaria (sistema EsSI de EsSalud, implementado en 2019), que es
la referencia metodológica a citar. Como referencia institucional de la publicación:

> EsSalud (2024). *EsSalud publica datos abiertos sobre exámenes de laboratorio relacionados a
> enfermedades crónicas*. Nota de prensa, gob.pe.
> http://www.gob.pe/institucion/essalud/noticias/964428-essalud-publica-datos-abiertos-sobre-examenes-de-laboratorio-relacionados-a-enfermedades-cronicas

La nota confirma que EsSalud publicó **cuatro** datasets de laboratorio a la vez (obesidad,
hipertensión, **enfermedad renal** e hiperlipidemia) con asistencia técnica de la PCM/OEA/ILDA; por eso
en la tabla de candidatos los ítems 2-4 se tratan como "misma familia" y solo se eligió uno.


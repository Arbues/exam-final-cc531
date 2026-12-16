# 90 — Datos y marcadores del informe y la presentación

**Curso:** CC531 A Análisis en Macrodatos · Examen Final · entrega 16-dic-2026
**Archivos que se alimentan:** `informe/informe.tex`, `presentacion/secciones/*.tex`
**Convención:** cada cifra faltante se escribía en el `.tex` como `\pend{clave}` (se compilaba como
`⟨clave⟩` en rojo). Al escribir el valor real se borra el `\pend` y se escribe la cifra con el
formato del resto del documento (miles con `\,`, decimales con `{,}`).

Nada se rellena con una estimación: si la ejecución no se hizo, la fila se declara no medida.

**Estado al 16-dic-2026 (verificado compilando desde cero):** los dos entornos corrieron completos
(clúster de 3 nodos y nodo único). **No queda ningún `\pend` en el `.tex` ni ninguna marca `⟨` en
los PDF**: informe de 31 páginas, presentación de 26 láminas, 0 errores de LaTeX. Los datos que no
se midieron se declaran explícitamente en el texto y se listan en la sección 2.

---

## 1. Gráficos y tablas

`bash bin/graficos.sh` ejecuta `code/graficos.py` y `code/grafico_metricas.py` con `uv run`
(entorno efímero, sin instalar nada global) y escribe en `evidencias/graficos/`:

| Archivo | Contenido | Aparece en |
|---|---|---|
| `perdida_q1.png` … `perdida_q4.png` | curvas de pérdida/exactitud por consulta (datos de `resultados/tablas/curva_q*.csv`) | informe §10; anexo A4 (RF) |
| `monitor_{mlp,svm,rf,knn}_cluster.png` | CPU por núcleo + RAM de cada corrida en el clúster | informe §8.4 |
| `monitor_{mlp,svm,rf,knn}_nodo1.png` | idem en el nodo único | informe §8.4; anexo A2 (C1) |
| `tiempos_cluster_vs_nodo1.png` | barras de tiempo por etapa en los dos entornos | informe §8.2; anexo A3 |
| `speedup.png` | speedup $S=T_{nodo1}/T_{clúster}$ con la línea de $S=1$ | informe §8.2 |
| `recursos_cluster_vs_nodo1.png` | CPU y RAM promedio por consulta y entorno | informe §8.3 |
| `matriz_confusion_rf.png` | matriz de confusión de C3 leída de la salida real | informe §7.3 |

Tablas generadas por los scripts (`resultados/tablas/`): `metricas.csv` / `metricas.md`
(`code/tablas_metricas.py` a partir de `resultados/ml/*.json`), `tiempos.csv`
(`code/tiempos_speedup.py`) y `recursos.csv` (`code/resumen_monitor.py`).

---

## 2. Datos no medidos (declarados así en el informe, no son marcadores pendientes)

| Dato | Dónde | Por qué no está | Cómo se cubre |
|---|---|---|---|
| `etapa dominante` por consulta (UI de Spark) | informe §8.1, caption de la tabla de tiempos | no se capturaron las pestañas de *stages* en su momento | se usa el tiempo de pared, que sí está medido (`tiempos.csv`); el caption lo advierte |
| CPU y memoria del ELT | informe §8.2, caption de la tabla de recursos | el monitor de `run_modelo.sh` cubre las cuatro consultas, no el ELT | la fila del ELT en recursos queda `---` y el caption indica que solo se cronometró |

El cuerpo del informe y la presentación no tienen claves pendientes.

## 3. Capturas del informe (14 de 14 presentes)

`\captura{ruta}{...}` incluye el PNG si existe; si no, dibuja una caja roja punteada. Todas las
capturas están en `evidencias/capturas/`:

| Archivo | Aparece en |
|---|---|
| `evidencias/capturas/01-generar-conf.png` | informe 1.4, fig. `fig:cap-generar` |
| `evidencias/capturas/02-hdfs-format.png` | informe 1.4, fig. `fig:cap-format` |
| `evidencias/capturas/03-datanodes.png` | informe 1.4, fig. `fig:cap-dn` |
| `evidencias/capturas/04-spark-workers.png` | informe 1.4, fig. `fig:cap-workers` |
| `evidencias/capturas/05-dfsadmin-report.png` | informe 1.5, fig. `fig:cap-report` |
| `evidencias/capturas/06-nodo-unico.png` | informe 1.6, fig. `fig:cap-nodounico` |
| `evidencias/capturas/07-catalogo-compartido.png` | informe 2.5, fig. `fig:cap-catalogo` |
| `evidencias/capturas/08-scraping-log.png` | informe 5.3, fig. `fig:cap-scr1` |
| `evidencias/capturas/09-hdfs-raw.png` | informe 5.4, fig. `fig:cap-scr2` |
| `evidencias/capturas/10-parquet-hdfs.png` | informe 6.4, fig. `fig:cap-parquet` |
| `evidencias/capturas/11-show-tables.png` | informe 6.4, fig. `fig:cap-tables` |
| `evidencias/capturas/12-htop.png` | informe 8.4, fig. `fig:htop`; anexo A1 |
| `evidencias/capturas/13-c1-input.png` | informe 11, fig. `fig:io-c1`; anexo A5 |
| `evidencias/capturas/14-c1-output.png` | informe 11, fig. `fig:io-c1o` |

La verificación también está respaldada por texto en `evidencias/salidas/`: `status_cluster.txt`,
`dfsadmin.txt`, `fsck.txt`, `smoke.txt`, `hdfs-ls-slave1.txt` y `24_recursos_entornos.txt`.

## 4. Discrepancias corregidas entre el `.tex` y el código real

Se contrastó cada extracto y cada ruta citada con los archivos del repositorio y se corrigió lo que
no coincidía:

- la base lógica es **`salud_erc`** (no `examen_cc531`, que quedó como base de prueba del
  metastore) y las tablas son `stg_examenes`, `examen_limpio`, `fact_examen`, `dim_*` y
  `ml_dataset` (no `raw_laboratorio` / `curado_laboratorio` / `vistas vw_*`);
- los nombres de archivo son `code/scraping/scraping_pnda.py` (PySpark, no Scala),
  `code/elt/10_elt_erc.sql`, `code/ml/10_mlp_regresion.scala`, `20_svm_regresion.scala`,
  `30_rf_clasificacion.scala` y `40_knn_clasificacion.scala`;
- **C2 no predice glucosa sino días de demora** (`dias_muestra_resultado`);
- **C3 sí usa la creatinina** (importancia 0,7321): el texto lo dice en lugar de afirmar la
  exclusión por fuga;
- C4 es **KNN con $k=5$** por producto cartesiano, no $k=15$ con LSH;
- el MLP es **9-16-1 con etiqueta estandarizada**, no un `MultilayerPerceptronRegressor` de 32-16
  con $\log(1+x)$;
- la partición 70/30 es **al azar por fila** con semilla fija, no por paciente;
- el Parquet del scraping aterriza en **`/parquet/pnda_erc`** (59 particiones `anio_mes`), no en
  `/datalake/raw`;
- el metastore del nodo único escucha en **9084** (`thrift://nodo1:9084`), no en 9083.

## 5. Verificación antes de entregar

```bash
cd exam_final/informe      && latexmk -pdf -interaction=nonstopmode informe.tex
cd exam_final/presentacion && latexmk -pdf -interaction=nonstopmode presentacion.tex

# no debe quedar ninguna clave pendiente en los PDF
pdftotext informe.pdf - | grep -c "⟨"        # esperado: 0
pdftotext presentacion.pdf - | grep -c "⟨"   # esperado: 0
```

Estado de la última compilación (16-dic-2026): **informe 31 páginas, presentación 26 láminas, 0
errores de LaTeX**, 0 marcas `⟨clave⟩` en ambos PDF.

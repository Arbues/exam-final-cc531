# 90 — Datos por completar en el informe y la presentación

**Curso:** CC531 A Análisis en Macrodatos · Examen Final · entrega 16-dic-2026
**Archivos que se alimentan:** `informe/informe.tex`, `presentacion/secciones/*.tex`
**Convención:** cada cifra faltante está en el `.tex` como `\pend{clave}` (se compila como
`⟨clave⟩` en rojo). Al escribir el valor real, se borra el `\pend` y se escribe la cifra con el
formato del resto del documento (miles con `\,`, decimales con `{,}`).

Nada de lo que sigue debe rellenarse con una estimación: si la ejecución no se hizo, el marcador
se queda y esa fila del informe se declara no medida.

---

## 1. Cifras de la ejecución (fuente: `resultados/`)

| Clave | Dónde va (archivo · sección del `.tex`) | Qué cifra es | Sale de |
|---|---|---|---|
| `jps_master`, `jps_slave1`, `jps_slave2` | `informe.tex` · 1.5, tabla `tab:verificacion` | daemons vivos por nodo | `evidencias/salidas/jps.txt` |
| `report_datanodes` | `informe.tex` · 1.5, tabla `tab:verificacion` | DataNodes vivos y capacidad | `evidencias/salidas/dfsadmin.txt` |
| `fsck_replicas` | `informe.tex` · 1.5, tabla `tab:verificacion` | réplicas por bloque | `evidencias/salidas/fsck.txt` |
| `spark_workers` | `informe.tex` · 1.5, tabla `tab:verificacion` | workers registrados en 7077 | captura UI 8080 / log del master |
| `smoke_test` | `informe.tex` · 1.5, tabla `tab:verificacion` | resultado del job de humo | `evidencias/salidas/smoke.txt` |
| `lectura_esclavo` | `informe.tex` · 1.5, tabla `tab:verificacion` | `hdfs dfs -ls /` desde `slave1` | `evidencias/salidas/hdfs-ls-slave1.txt` |
| `tiempo_scraping` | `informe.tex` · 5.4, tabla `tab:manifiesto`; `presentacion/secciones/03-elt.tex` · lámina 10 | duración del job de scraping | `resultados/scraping.json` |
| `filas_scraping` | igual que la anterior | filas aterrizadas en HDFS | `resultados/scraping.json` |
| `filas_curado` | `informe.tex` · 6.4, tabla `tab:eltmetricas`; `03-elt.tex` · lámina 11 | filas tras el filtro fisiológico | `resultados/elt_tablas.json` |
| `particiones_curado`, `filas_hecho`, `particiones_hecho` | `informe.tex` · 6.4, tabla `tab:eltmetricas` | particiones y filas del hecho | `resultados/elt_tablas.json` |
| `bytes_raw`, `bytes_curado`, `bytes_hecho`, `bytes_dim_paciente`, `bytes_dim_tiempo` | `informe.tex` · 6.4, tabla `tab:eltmetricas`; `03-elt.tex` · lámina 12 | tamaño por tabla en HDFS | `hdfs dfs -du -h /datalake/* /user/hive/warehouse` |
| `filas_c1`, `filas_c2`, `filas_c3`, `filas_c4` | `informe.tex` · 7.1–7.4 y tabla `tab:consultas`; `04-consultas.tex` · lámina 14 | filas usadas por consulta | `resultados/metricas.csv` |
| `columnas_c1` | `informe.tex` · 7.1 (texto de entrada/salida) | columnas del vector de entrada | `resultados/c1_mlp.json` |
| `c1_metricas`, `c2_metricas`, `c3_metricas`, `c4_metricas` | `informe.tex` · 7.1–7.4, párrafo «Resultado» | métricas de cada consulta | `resultados/c*.json` |
| `c1_interpretacion`, `c2_interpretacion`, `c3_interpretacion`, `c4_interpretacion` | `informe.tex` · 7.1–7.4, párrafo «Interpretación»; `04-consultas.tex` · lámina 14 | lectura de los resultados | `resultados/c*.json` |
| `t_elt_*`, `t_c1_*` … `t_c4_*` | `informe.tex` · 8.2, tabla `tab:tiempos`; `05-rendimiento.tex` · lámina 15 | tiempos por entorno | `resultados/tiempos.csv` |
| `s_elt`, `s_c1` … `s_c4` | igual | speedup $S = T_{\text{nodo}}/T_{\text{clúster}}$ | `resultados/tiempos.csv` |
| `e_elt`, `e_c1` … `e_c4` | igual | eficiencia $E = S/2$ | `resultados/tiempos.csv` |
| `etapa_elt`, `etapa_c1` … `etapa_c4` | `informe.tex` · 8.2, tabla `tab:tiempos` | etapa dominante según la UI de Spark | captura de *stages* por consulta |
| `cpu_*_nodo`, `cpu_*_clúster`, `mem_*_nodo`, `mem_*_clúster` | `informe.tex` · 8.3, tabla `tab:recursos`; `05-rendimiento.tex` · lámina 16 | CPU (%) y memoria (MB) promedio | `resultados/recursos.csv` |
| `acc_*`, `pre_*`, `rec_*`, `f1_*` | `informe.tex` · 9.1, tabla `tab:clasificacion`; `06-metricas.tex` · lámina 17 | métricas de clasificación por entorno | `resultados/metricas.csv` |
| `rmse_*`, `mse_*`, `mae_*`, `r2_*` | `informe.tex` · 9.2, tabla `tab:regresion`; `06-metricas.tex` · lámina 18 | métricas de regresión por entorno | `resultados/metricas.csv` |
| `lectura_rf`, `lectura_knn`, `lectura_mlp`, `lectura_svm` | `informe.tex` · 9.3, tabla `tab:conjunta` | una línea de lectura por modelo | tablas 9.1 y 9.2 |
| `speedup_maximo`, `eficiencia_paralela` | `informe.tex` · resumen (abstract) | mejor speedup y su eficiencia | `resultados/tiempos.csv` |
| `speedup_conclusion`, `eficiencia_conclusion` | `informe.tex` · 13, conclusiones | cifra que cierra el trabajo | `resultados/tiempos.csv` |
| `explicacion_rendimiento` | `informe.tex` · 8.5; `05-rendimiento.tex` · lámina 15 | por qué el speedup es el observado | `resultados/tiempos.csv` + UI de Spark |
| `discusion_resultados` | `informe.tex` · 12.2 | síntesis de resultados | todas las anteriores |
| `delta_metricas` | `informe.tex` · 13 y tabla `tab:conjunta`; `06-metricas.tex` · láminas 17-18 | diferencia máxima de métricas entre entornos | `resultados/metricas.csv` |
| `lectura_perdida` | `informe.tex` · 10; `06-metricas.tex` · lámina 19 | convergencia observada en las curvas | `evidencias/graficos/` |

---

## 2. Capturas que faltan (se insertan solas si el archivo existe)

`informe.tex` y las láminas usan `\captura{ruta}{...}`: si el PNG existe se incluye; si no, sale
una caja roja punteada. Basta con dejar el archivo en la ruta indicada y recompilar.

| Archivo esperado | Aparece en |
|---|---|
| `evidencias/capturas/01-generar-conf.png` | informe 1.4, fig. `fig:cap-generar` |
| `evidencias/capturas/02-hdfs-format.png` | informe 1.4, fig. `fig:cap-format`; lámina 4 |
| `evidencias/capturas/03-datanodes.png` | informe 1.4, fig. `fig:cap-dn`; lámina 4 |
| `evidencias/capturas/04-spark-workers.png` | informe 1.4, fig. `fig:cap-workers`; lámina 4 |
| `evidencias/capturas/05-dfsadmin-report.png` | informe 1.5, fig. `fig:cap-report`; lámina 4 |
| `evidencias/capturas/06-nodo-unico.png` | informe 1.6, fig. `fig:cap-nodounico` |
| `evidencias/capturas/07-catalogo-compartido.png` | informe 2.5, fig. `fig:cap-catalogo` |
| `evidencias/capturas/08-scraping-log.png` | informe 5.3, fig. `fig:cap-scr1`; lámina 10 |
| `evidencias/capturas/09-hdfs-raw.png` | informe 5.4, fig. `fig:cap-scr2` |
| `evidencias/capturas/10-parquet-hdfs.png` | informe 6.4, fig. `fig:cap-parquet` |
| `evidencias/capturas/11-show-tables.png` | informe 6.4, fig. `fig:cap-tables`; lámina 12 |
| `evidencias/capturas/12-htop.png` | informe 8.4, fig. `fig:htop`; lámina 16 |
| `evidencias/capturas/13-c1-input.png` | informe 11, fig. `fig:io-c1` |
| `evidencias/capturas/14-c1-output.png` | informe 11, fig. `fig:io-c1o` |

## 3. Gráficos que faltan

| Archivo esperado | Aparece en | Contenido |
|---|---|---|
| `evidencias/graficos/01-perdida-mlp.png` | informe 10, fig. `fig:perd-mlp`; lámina 19 | pérdida del MLP por iteración |
| `evidencias/graficos/02-rmse-svm.png` | informe 10, fig. `fig:perd-svm` | RMSE de validación del SVM |
| `evidencias/graficos/03-f1-rf.png` | informe 10, fig. `fig:f1-rf`; lámina 19 | F1 frente a número de árboles |
| `evidencias/graficos/04-accuracy-knn.png` | informe 10, fig. `fig:acc-knn` | exactitud frente a $k$ |
| `evidencias/graficos/matriz_confusion_rf.png` | informe 7.3, fig. `fig:matriz` | matriz de confusión de C3 |

## 4. Código que debe existir para que las rutas citadas sean reales

El informe nombra archivos que todavía están por escribir (`code/` está vacío). Antes de entregar,
los nombres deben coincidir exactamente con los del repositorio; si cambian, se actualizan la
tabla `tab:codigo` (anexo A) y las menciones del cuerpo.

- `code/scraping/10_scraping.scala`
- `code/elt/20_elt.sql`, `code/elt/21_dimensiones.sql`
- `code/ml/10_regresion_mlp.scala`, `11_regresion_svm.scala`, `20_clasificacion_rf.scala`,
  `21_clasificacion_knn.scala`, `30_metricas.scala`
- `scripts/tablas.py`, `scripts/graficos.py` (generan `resultados/*.csv` y `evidencias/graficos/`)

Los listados Scala y SQL del informe son extractos coherentes con el diseño documentado en
`docs/01-dataset.md` y `docs/03-hive-metastore.md`; al escribir el código final hay que
contrastarlos línea por línea (nombres de columnas, rutas y parámetros).

## 5. Texto que depende de una decisión, no de una medición

| Punto | Dónde | Qué falta decidir |
|---|---|---|
| Referencias bibliográficas | `informe.tex`, `thebibliography` | verificar que las 12 entradas siguen siendo las que se citan en el texto |
| Lámina de cierre | `07-cierre.tex` | confirmar el reparto de la exposición (quién dice qué) |
| Anexo B | `informe.tex`, `anexo:repro` | los comandos deben coincidir con los scripts finales |

## 6. Verificación antes de entregar

```bash
cd exam_final/informe      && latexmk -pdf -interaction=nonstopmode informe.tex
cd exam_final/presentacion && latexmk -pdf -interaction=nonstopmode presentacion.tex

# no debe quedar ninguna clave pendiente en el PDF
pdftotext informe.pdf - | grep -c "⟨"        # esperado: 0
pdftotext presentacion.pdf - | grep -c "⟨"   # esperado: 0
```

Además: `grep -rn "pend{" informe/informe.tex presentacion/secciones/` debe devolver vacío salvo
en el anexo C del informe, que se conserva como registro de lo medido.

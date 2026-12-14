-- =====================================================================
-- ELT del Examen Final CC531 — dataset ERC (EsSalud, PNDA)
-- Flujo: Parquet extraído por el web scraping -> base de datos lógica
--        (Hive/Spark SQL) con modelo dimensional -> tabla lista para ML.
-- Ejecutar: code/elt/run_elt.sh        (sustituye @SRC@ y @LOC@ por las rutas reales)
-- Almacenamiento físico: HDFS, /user/hive/warehouse/salud_erc.db
--
-- Hallazgo de calidad que gobierna la transformación: la pareja
-- (PROCEDIMIENTO_i, RESULTADO_i) NO está ordenada de forma fija. En 78 471
-- filas la creatinina está en la columna 1 y en 36 878 está en la 2 (la glucosa
-- ocupa la otra). Por eso los exámenes se extraen por NOMBRE del procedimiento,
-- nunca por posición. Además hay resultados en mmol/lt que se convierten a mg/dL
-- (creatinina x88.4, glucosa x18.0).
-- =====================================================================

-- ---------- 1. Base de datos lógica (crea la carpeta .db en HDFS) ----------
CREATE DATABASE IF NOT EXISTS salud_erc
  COMMENT 'Enfermedad renal cronica - examenes de laboratorio EsSalud (PNDA)'
  -- el metastore corre fuera del namespace de los nodos y no resuelve los
  -- hostnames de los entornos: la ubicación usa la IP del NameNode del entorno
  -- elegido. @LOC@ lo sustituye run_elt.sh con el URI del NameNode
  -- (hdfs://127.0.1.11:9000 clúster, hdfs://127.0.2.11:9000 nodo único).
  LOCATION '@LOC@/user/hive/warehouse/salud_erc.db';
USE salud_erc;

-- ---------- 2. LOAD: aterrizaje del Parquet del web scraping ----------
DROP TABLE IF EXISTS stg_examenes;
CREATE TABLE stg_examenes USING PARQUET AS
SELECT * FROM parquet.`@SRC@`;

-- ---------- 3. TRANSFORM: tipado y extracción de los exámenes por procedimiento ----------
DROP TABLE IF EXISTS examen_limpio;
CREATE TABLE examen_limpio USING PARQUET AS
SELECT
  TRIM(CAST(UBIGEO AS STRING))                                  AS ubigeo,
  UPPER(TRIM(DEPARTAMENTO))                                     AS departamento,
  UPPER(TRIM(PROVINCIA))                                        AS provincia,
  UPPER(TRIM(DISTRITO))                                         AS distrito,
  UPPER(TRIM(RED))                                              AS red,
  UPPER(TRIM(IPRESS))                                           AS ipress,
  CAST(ID_PACIENTE AS STRING)                                   AS id_paciente,
  CAST(EDAD_PACIENTE AS INT)                                    AS edad_paciente,
  CASE WHEN UPPER(TRIM(SEXO_PACIENTE)) LIKE 'MASC%' THEN 1 ELSE 0 END AS sexo_masculino,
  CAST(EDAD_MEDICO AS INT)                                      AS edad_medico,
  UPPER(TRIM(COD_DIAG))                                         AS cod_diag,
  UPPER(TRIM(DIAGNOSTICO))                                      AS diagnostico,
  UPPER(TRIM(SERVICIO_HOSPITALARIO))                            AS servicio,
  UPPER(TRIM(AREA_HOSPITALARIA))                                AS area,
  UPPER(TRIM(ACTIVIDAD_HOSPITALARIA))                           AS actividad,
  TO_DATE(CAST(FECHA_MUESTRA AS STRING), 'yyyyMMdd')            AS fecha_muestra,

  -- creatinina: la columna donde el procedimiento sea de creatinina
  CASE WHEN UPPER(PROCEDIMIENTO_1) LIKE '%CREATININA%' THEN
         CASE WHEN UPPER(COALESCE(UNIDADES_1,'')) LIKE 'MMOL%'
              THEN CAST(REPLACE(CAST(RESULTADO_1 AS STRING), ',', '.') AS DOUBLE) * 88.4
              ELSE CAST(REPLACE(CAST(RESULTADO_1 AS STRING), ',', '.') AS DOUBLE) END
       WHEN UPPER(PROCEDIMIENTO_2) LIKE '%CREATININA%' THEN
         CASE WHEN UPPER(COALESCE(UNIDADES_2,'')) LIKE 'MMOL%'
              THEN CAST(REPLACE(CAST(RESULTADO_2 AS STRING), ',', '.') AS DOUBLE) * 88.4
              ELSE CAST(REPLACE(CAST(RESULTADO_2 AS STRING), ',', '.') AS DOUBLE) END
  END                                                           AS creatinina_mgdl,

  -- glucosa: idem, por nombre del procedimiento
  CASE WHEN UPPER(PROCEDIMIENTO_1) LIKE '%GLUCOSA%' THEN
         CASE WHEN UPPER(COALESCE(UNIDADES_1,'')) LIKE 'MMOL%'
              THEN CAST(REPLACE(CAST(RESULTADO_1 AS STRING), ',', '.') AS DOUBLE) * 18.0
              ELSE CAST(REPLACE(CAST(RESULTADO_1 AS STRING), ',', '.') AS DOUBLE) END
       WHEN UPPER(PROCEDIMIENTO_2) LIKE '%GLUCOSA%' THEN
         CASE WHEN UPPER(COALESCE(UNIDADES_2,'')) LIKE 'MMOL%'
              THEN CAST(REPLACE(CAST(RESULTADO_2 AS STRING), ',', '.') AS DOUBLE) * 18.0
              ELSE CAST(REPLACE(CAST(RESULTADO_2 AS STRING), ',', '.') AS DOUBLE) END
  END                                                           AS glucosa_mgdl,

  -- fecha del resultado y días de demora del examen de creatinina
  CASE WHEN UPPER(PROCEDIMIENTO_1) LIKE '%CREATININA%'
       THEN TO_DATE(CAST(FEC_RESULTADO_1 AS STRING), 'yyyyMMdd')
       ELSE TO_DATE(CAST(FEC_RESULTADO_2 AS STRING), 'yyyyMMdd') END AS fecha_resultado_creatinina,
  -- días de demora: el diferimiento informado y, si falta, la diferencia de fechas
  COALESCE(
    CASE WHEN UPPER(PROCEDIMIENTO_1) LIKE '%CREATININA%' THEN CAST(DIFERIMIENTO_1 AS INT) END,
    CASE WHEN UPPER(PROCEDIMIENTO_2) LIKE '%CREATININA%' THEN CAST(DIFERIMIENTO_2 AS INT) END,
    DATEDIFF(CASE WHEN UPPER(PROCEDIMIENTO_1) LIKE '%CREATININA%'
                  THEN TO_DATE(CAST(FEC_RESULTADO_1 AS STRING), 'yyyyMMdd')
                  ELSE TO_DATE(CAST(FEC_RESULTADO_2 AS STRING), 'yyyyMMdd') END,
             TO_DATE(CAST(FECHA_MUESTRA AS STRING), 'yyyyMMdd'))
  )                                                             AS dias_muestra_resultado
FROM stg_examenes
WHERE EDAD_PACIENTE IS NOT NULL;

-- ---------- 4. Modelo dimensional ----------
DROP TABLE IF EXISTS dim_tiempo;
CREATE TABLE dim_tiempo USING PARQUET AS
SELECT DISTINCT
  DATE_FORMAT(fecha_muestra, 'yyyyMMdd') AS id_tiempo,
  fecha_muestra,
  YEAR(fecha_muestra)                    AS anio,
  MONTH(fecha_muestra)                   AS mes,
  QUARTER(fecha_muestra)                 AS trimestre,
  DATE_FORMAT(fecha_muestra, 'yyyy-MM')  AS anio_mes
FROM examen_limpio
WHERE fecha_muestra IS NOT NULL;

DROP TABLE IF EXISTS dim_geografia;
CREATE TABLE dim_geografia USING PARQUET AS
SELECT DISTINCT ubigeo, departamento, provincia, distrito FROM examen_limpio;

DROP TABLE IF EXISTS dim_establecimiento;
CREATE TABLE dim_establecimiento USING PARQUET AS
SELECT ubigeo, ipress, red FROM (
  SELECT ubigeo, ipress, red, ROW_NUMBER() OVER (PARTITION BY ipress ORDER BY red) AS rn
  FROM (SELECT DISTINCT ubigeo, ipress, red FROM examen_limpio)
) WHERE rn = 1;

DROP TABLE IF EXISTS dim_diagnostico;
CREATE TABLE dim_diagnostico USING PARQUET AS
SELECT
  cod_diag,
  MAX(diagnostico) AS diagnostico,
  CASE
    WHEN cod_diag IN ('N18.1','N18.2') THEN 'Leve (estadio 1-2)'
    WHEN cod_diag = 'N18.3'            THEN 'Estadio 3 (moderada)'
    WHEN cod_diag = 'N18.4'            THEN 'Estadio 4 (avanzada)'
    WHEN cod_diag IN ('N18.5','N18.6') THEN 'Estadio 5-6 (terminal)'
    WHEN cod_diag = 'N18.9'            THEN 'No especificada'
    ELSE 'Otra patologia renal'
  END AS estadio,
  CASE
    WHEN cod_diag IN ('N18.1','N18.2') THEN 1
    WHEN cod_diag = 'N18.3'            THEN 3
    WHEN cod_diag = 'N18.4'            THEN 4
    WHEN cod_diag IN ('N18.5','N18.6') THEN 5
    WHEN cod_diag = 'N18.9'            THEN 0
    ELSE -1
  END AS estadio_num
FROM examen_limpio
GROUP BY cod_diag;

DROP TABLE IF EXISTS dim_servicio;
CREATE TABLE dim_servicio USING PARQUET AS
SELECT DISTINCT servicio, area, actividad FROM examen_limpio;

DROP TABLE IF EXISTS dim_paciente;
CREATE TABLE dim_paciente USING PARQUET AS
SELECT id_paciente,
       MAX(edad_paciente)  AS edad_paciente,
       MAX(sexo_masculino) AS sexo_masculino,
       COUNT(*)            AS n_examenes
FROM examen_limpio
WHERE id_paciente IS NOT NULL
GROUP BY id_paciente;

DROP TABLE IF EXISTS fact_examen;
CREATE TABLE fact_examen USING PARQUET AS
SELECT
  ROW_NUMBER() OVER (ORDER BY e.fecha_muestra, e.ipress) AS id_examen,
  DATE_FORMAT(e.fecha_muestra, 'yyyyMMdd')               AS id_tiempo,
  e.ubigeo                                               AS id_geografia,
  e.ipress                                               AS id_establecimiento,
  e.cod_diag                                             AS id_diagnostico,
  e.servicio                                             AS id_servicio,
  e.edad_paciente,
  e.sexo_masculino,
  e.edad_medico,
  e.glucosa_mgdl,
  e.creatinina_mgdl,
  e.dias_muestra_resultado,
  d.estadio,
  d.estadio_num
FROM examen_limpio e
JOIN dim_diagnostico d USING (cod_diag);

-- ---------- 5. Tabla lista para Machine Learning (se lee de la BD, no del CSV) ----------
DROP TABLE IF EXISTS ml_dataset;
CREATE TABLE ml_dataset USING PARQUET AS
SELECT
  id_examen,
  CAST(edad_paciente AS DOUBLE)                        AS edad,
  CAST(sexo_masculino AS DOUBLE)                       AS sexo_masculino,
  CAST(edad_medico AS DOUBLE)                          AS edad_medico,
  CAST(glucosa_mgdl AS DOUBLE)                         AS glucosa_mgdl,
  CAST(creatinina_mgdl AS DOUBLE)                      AS creatinina_mgdl,
  CAST(COALESCE(dias_muestra_resultado, 0) AS DOUBLE)  AS dias_muestra_resultado,
  CAST(YEAR(TO_DATE(id_tiempo, 'yyyyMMdd')) AS DOUBLE) AS anio,
  CAST(MONTH(TO_DATE(id_tiempo, 'yyyyMMdd')) AS DOUBLE) AS mes,
  estadio,
  CAST(estadio_num AS DOUBLE)                          AS estadio_num,
  id_geografia,
  id_servicio
FROM fact_examen
WHERE creatinina_mgdl BETWEEN 0.2 AND 25          -- descarta lecturas imposibles
  AND glucosa_mgdl   BETWEEN 20  AND 600          -- descarta lecturas imposibles
  AND edad_paciente BETWEEN 18 AND 105
  AND estadio <> 'Otra patologia renal';

-- ---------- 6. Resumen del ELT (JSON para el informe) ----------
INSERT OVERWRITE DIRECTORY '@LOC@/resultados/elt' USING json
SELECT 'filas_stg'          AS metrica, CAST(COUNT(*) AS BIGINT) AS valor FROM stg_examenes
UNION ALL SELECT 'filas_limpias',        CAST(COUNT(*) AS BIGINT) FROM examen_limpio
UNION ALL SELECT 'con_creatinina',       CAST(COUNT(*) AS BIGINT) FROM examen_limpio WHERE creatinina_mgdl IS NOT NULL
UNION ALL SELECT 'con_glucosa',          CAST(COUNT(*) AS BIGINT) FROM examen_limpio WHERE glucosa_mgdl IS NOT NULL
UNION ALL SELECT 'filas_fact',           CAST(COUNT(*) AS BIGINT) FROM fact_examen
UNION ALL SELECT 'filas_ml',             CAST(COUNT(*) AS BIGINT) FROM ml_dataset
UNION ALL SELECT 'pacientes',            CAST(COUNT(*) AS BIGINT) FROM dim_paciente
UNION ALL SELECT 'establecimientos',     CAST(COUNT(*) AS BIGINT) FROM dim_establecimiento;

SELECT estadio, COUNT(*) AS n
FROM ml_dataset GROUP BY estadio ORDER BY n DESC;

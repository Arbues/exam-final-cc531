-- Parquet de desarrollo: los dos CSV crudos que están en HDFS, cada uno leído con
-- SU propio header. Son esquemas distintos (26 vs 28 columnas, con DIFERIMIENTO_1
-- en el segundo), y Spark mezcla por POSICIÓN cuando se lee el directorio completo
-- con mergeSchema: la segunda mitad de las filas queda corrida. Se normaliza a las
-- 28 columnas canónicas del segundo archivo.
CREATE OR REPLACE TEMPORARY VIEW c1
USING csv OPTIONS (path 'hdfs://master:9000/datos/crudos/erc_2020_2024.csv',
                   header 'true', sep ';', inferSchema 'false');

CREATE OR REPLACE TEMPORARY VIEW c2
USING csv OPTIONS (path 'hdfs://master:9000/datos/crudos/erc_2024_2025.csv',
                   header 'true', sep ';', inferSchema 'false');

INSERT OVERWRITE DIRECTORY 'hdfs://master:9000/parquet/_dev_erc' USING parquet
SELECT FECHA_CORTE, DEPARTAMENTO, PROVINCIA, DISTRITO, UBIGEO, RED, IPRESS,
       ID_PACIENTE, EDAD_PACIENTE, SEXO_PACIENTE, EDAD_MEDICO, ID_MEDICO,
       COD_DIAG, DIAGNOSTICO, AREA_HOSPITALARIA, SERVICIO_HOSPITALARIO,
       ACTIVIDAD_HOSPITALARIA, FECHA_MUESTRA, FEC_RESULTADO_1,
       CAST(NULL AS STRING) AS DIFERIMIENTO_1, PROCEDIMIENTO_1, RESULTADO_1,
       UNIDADES_1, FEC_RESULTADO_2, PROCEDIMIENTO_2, RESULTADO_2, UNIDADES_2,
       CAST(NULL AS STRING) AS DIFERIMIENTO_2
FROM c1
UNION ALL
SELECT FECHA_CORTE, DEPARTAMENTO, PROVINCIA, DISTRITO, UBIGEO, RED, IPRESS,
       ID_PACIENTE, EDAD_PACIENTE, SEXO_PACIENTE, EDAD_MEDICO, ID_MEDICO,
       COD_DIAG, DIAGNOSTICO, AREA_HOSPITALARIA, SERVICIO_HOSPITALARIO,
       ACTIVIDAD_HOSPITALARIA, FECHA_MUESTRA, FEC_RESULTADO_1, DIFERIMIENTO_1,
       PROCEDIMIENTO_1, RESULTADO_1, UNIDADES_1, FEC_RESULTADO_2, PROCEDIMIENTO_2,
       RESULTADO_2, UNIDADES_2, DIFERIMIENTO_2
FROM c2;

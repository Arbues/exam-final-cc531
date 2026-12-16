# Demo en vivo del Examen Final: qué preparar, qué ejecutar y qué decir

**Quién:** Arbués, en su laptop (WSL2, donde está instalado y cargado todo).
**Cuándo:** al final de todo, después de la lámina 18 («Conclusiones»). Sergio la anuncia con su última frase y Arbués cambia directo a la terminal de su laptop.
**Duración:** unos 3 minutos 45 segundos, casi todo esperando a que Spark termine (unos 87 s en el clúster y 80 s en el nodo único). Los 12 minutos de la exposición incluyen la demo.
**Qué exige el enunciado:** «Durante la exposición se debe mostrar la ejecución del clúster implementado
distribuido y el de un solo nodo» y «Muestreo en clase EN VIVO de la ejecución del clúster».

La consulta de la demo es la **C1 (MLP de regresión)**. Tiene dos ventajas: la curva de pérdida baja de forma
visible época por época y termina en unos 85 segundos.

Todos los comandos parten de la carpeta del proyecto:

```bash
cd /home/arbues/macrodatos/exam_final
```

---

## 1. Antes de entrar al aula (30 minutos antes)

Si WSL se reinició, todos los daemons se apagaron. Levanta todo en este orden (el arranque completo tarda unos minutos: espera a que HDFS salga de modo seguro y suben 11 daemons):

```bash
bash cluster/bin/cluster.sh up all        # HDFS + Spark del clúster y del nodo único
bash hive/bin/hms.sh start                # PostgreSQL :5433 + metastore del clúster :9083
bash hive/bin/hms_nodo1.sh start          # metastore del nodo único :9084
```

Comprueba que todo esté arriba:

```bash
bash cluster/bin/cluster.sh status
bash hive/bin/hms.sh status
bash hive/bin/hms_nodo1.sh status
```

Las 11 filas de `cluster.sh status` deben decir `UP`:

| Nodo | IP | Daemons |
|---|---|---|
| master | 127.0.1.11 | NameNode 9000, SecondaryNameNode 9868, Spark-Master 7077 |
| slave1 | 127.0.1.12 | DataNode 9866, Spark-Worker 7078 |
| slave2 | 127.0.1.13 | DataNode 9886, Spark-Worker 7078 |
| nodo1 | 127.0.2.11 | NameNode 9000, DataNode 9966, Spark-Master 7077, Spark-Worker 7078 |

Comprueba que la base lógica responde en los dos catálogos (tarda unos 20 s cada una):

```bash
bash cluster/bin/cluster.sh nodo master spark-sql --master spark://master:7077 \
  -e "SELECT COUNT(*) FROM salud_erc.ml_dataset" 2>/dev/null
bash cluster/bin/cluster.sh nodo nodo1 spark-sql --master spark://nodo1:7077 \
  -e "SELECT COUNT(*) FROM salud_erc.ml_dataset" 2>/dev/null
```

Las dos deben imprimir **134606**.

**Ensayo obligatorio:** corre la demo completa una vez (sección 2) antes de la clase, con el reloj en la mano.
Si algo falla, todavía hay tiempo de arreglarlo.

### Ventanas que debes dejar abiertas

| Ventana | Contenido |
|---|---|
| Presentación | `presentacion.pdf` en pantalla completa |
| Terminal 1 | en la carpeta del proyecto, para lanzar los comandos |
| Terminal 2 | `htop` ya abierto (pulsa `F4` y escribe `java` para ver solo Spark y Hadoop) |
| Terminal 3 | en la carpeta del proyecto, para seguir la salida |

Sube el tamaño de letra de las terminales (`Ctrl` + `+`) para que se lea desde el fondo del aula.

**Importante:** el nodo único es independiente del clúster. Sus scripts de ML escriben el JSON de
resultados en `hdfs://master:9000/resultados/ml/`, pero dentro de nodo1 `master` es un alias de
`127.0.2.11` (`nodo_unico/etc/hosts`, lo genera `cluster/bin/generar-conf.sh`), así que el JSON cae en
el HDFS propio del nodo único y el clúster no necesita estar encendido para esa corrida.

---

## 2. La demo (unos 3 minutos 45 segundos)

### Paso 1 · Estado de los daemons (unos 20 s)

En la terminal 1:

```bash
bash cluster/bin/cluster.sh status
```

Señala las filas mientras hablas.

> **Di:** «Gracias, Sergio. Este es el clúster funcionando ahora mismo. El maestro tiene el NameNode y el
> Master de Spark; slave1 y slave2, su DataNode y su Worker; y abajo está el nodo único, con todo en una
> sola máquina. Todos dicen UP.»

### Paso 2 · C1 en el clúster (unos 90 s, que se llenan con los pasos 3 y 4)

En la terminal 1:

```bash
bash code/ml/run_modelo.sh 10_mlp_regresion.scala cluster
```

En la terminal 3, sigue la salida a medida que se escribe:

```bash
tail -F evidencias/salidas/10_mlp_regresion_cluster.txt
```

Las líneas `[Q1][curva] epoca=… loss_train=…` aparecen **por bloques**, no una por una, porque la salida pasa
por un filtro antes de llegar al archivo. Es normal.

> **Di:** «Ahora lanzamos la primera consulta, el perceptrón multicapa, contra el Master del clúster. El
> script lee la tabla ml_dataset desde la base lógica en HDFS y entrena durante sesenta épocas. En cada
> época, cada worker calcula el gradiente con su parte de los datos, y luego el driver los suma. Estas
> líneas que aparecen son la pérdida de entrenamiento; salen en bloques, y vean cómo va bajando.»

### Paso 3 · Ver el trabajo repartido (mientras corre)

En la terminal 2 (`htop`), señala que varios núcleos suben y que hay varios procesos `java`.

En la terminal 1 se está ejecutando la consulta; abre otra pestaña y consulta al Master de Spark:

```bash
curl -s http://127.0.1.11:8080/json/ | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('workers vivos:', d.get('aliveworkers'), '| núcleos usados:', d.get('coresused'), 'de', d.get('cores'))
for w in d.get('workers', []):
    print('  worker', w.get('host'), '| núcleos usados:', w.get('coresused'), 'de', w.get('cores'))
for a in d.get('activeapps', []):
    print('  aplicación en curso:', a.get('name'), '|', a.get('cores'), 'núcleos')
"
```

Esperado mientras corre: `workers vivos: 2`, núcleos usados mayor que 0 y **los dos workers** con núcleos en uso.

> **Di:** «Mientras entrena, comprobemos que el trabajo de verdad está repartido. Le preguntamos al Master
> de Spark qué está usando: hay dos workers vivos, y los dos tienen núcleos ocupados por nuestra aplicación.
> Además, en htop se ven los procesos Java de los nodos trabajando al mismo tiempo.»

### Paso 4 · Resultado del clúster

Cuando la terminal 1 termine, imprime una línea como esta:

```
entorno=cluster script=10_mlp_regresion.scala codigo=0 tiempo_pared_seg=86.56
```

Muestra las métricas:

```bash
grep -h "MLP_regresion\|TIEMPO_SEG" evidencias/salidas/10_mlp_regresion_cluster.txt
```

Esperado (la última cifra puede variar ligeramente; el RMSE ronda 3,25, por ejemplo 3,2510 o 3,2506):

```
[Q1] MLP_regresion rmse=3.2510 mse=10.5689 mae=2.3812 r2=0.2214
[Q1] TIEMPO_SEG=57.48 entorno=cluster
```

> **Di:** «Terminó. El error es de tres coma veinticinco miligramos por decilitro, y el entrenamiento tomó
> unos cincuenta y siete segundos.»

### Paso 5 · La misma consulta en el nodo único (unos 80 s)

En la terminal 1:

```bash
bash code/ml/run_modelo.sh 10_mlp_regresion.scala nodo1
```

En la terminal 3 (`Ctrl+C` para cortar el `tail` anterior):

```bash
tail -F evidencias/salidas/10_mlp_regresion_nodo1.txt
```

Mientras corre, muestra que el nodo único tiene un solo worker con los 8 núcleos:

```bash
curl -s http://127.0.2.11:8085/json/ | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('workers vivos:', d.get('aliveworkers'), '| núcleos usados:', d.get('coresused'), 'de', d.get('cores'))
"
```

> **Di:** «Ahora corremos exactamente el mismo script, sin cambiar una línea, pero contra el Master del nodo
> único. La diferencia es que aquí hay un solo worker, con los mismos ocho núcleos y cuatro gigas que suman
> los dos esclavos. Además, este nodo tiene su propio HDFS y su propio metastore, así que es un entorno
> completamente aparte. Mientras corre, les adelanto qué esperamos: si el código es el mismo y la semilla es
> la misma, el resultado también debería ser el mismo.»
>
> **Reserva, solo si todavía no termina:** «Lo único que cambia es cómo viaja el trabajo. En el clúster, el
> driver manda tareas a dos máquinas y espera sus gradientes por la red. Aquí, en cambio, todo ocurre dentro
> de la misma máquina, sin red de por medio. Por eso, como vimos en el speedup, los tiempos casi empatan.»

### Paso 6 · Comparar y cerrar (unos 20 s)

```bash
grep -h "MLP_regresion\|TIEMPO_SEG" evidencias/salidas/10_mlp_regresion_cluster.txt evidencias/salidas/10_mlp_regresion_nodo1.txt
```

Esperado: RMSE prácticamente igual (alrededor de 3,25 en ambos) y tiempos parecidos (alrededor de 57 s y 55 s).

> **Di:** «Comparemos. El error es prácticamente igual en los dos entornos, tres coma veinticinco, y el
> tiempo también: cincuenta y siete segundos en el clúster y cincuenta y cinco en el nodo único. Es lo mismo
> que mostramos en los resultados, ahora en vivo. Muchas gracias; quedamos atentos a sus preguntas.»

Aquí termina la exposición y empiezan las preguntas. Deja la presentación a mano por si hay que volver a una lámina o a un anexo.

---

## 3. Si algo falla durante la exposición (plan B)

No intentes depurar delante del profesor. Muestra la ejecución guardada de la corrida real:

```bash
less -S evidencias/salidas/10_mlp_regresion_cluster.txt
less -S evidencias/salidas/10_mlp_regresion_nodo1.txt
cat evidencias/salidas/status_cluster.txt
cat evidencias/salidas/24_recursos_entornos.txt
```

(`q` para salir de `less`). También están la captura de htop (anexo A1) y el nodo único en el diagrama de arquitectura (lámina 3).

> **Di:** «El entorno no responde en este momento; esta es la salida completa de la corrida que hicimos en el
> clúster, con su fecha y su identificador de aplicación de Spark.»

---

## 4. Problemas frecuentes

| Situación | Qué hacer |
|---|---|
| `cluster.sh status` muestra filas `DOWN` | `bash cluster/bin/cluster.sh up all` (solo arranca lo que falta). |
| HDFS tarda en salir de modo seguro tras arrancar | Esperar; `cluster.sh up` ya espera hasta 80 s. |
| La consulta falla al leer `salud_erc.ml_dataset` | Falta un metastore: `bash hive/bin/hms.sh status` y `bash hive/bin/hms_nodo1.sh status`; arrancar el que falte. |
| `hms_nodo1.sh start` falla | Requiere PostgreSQL arriba: primero `bash hive/bin/hms.sh start`. |
| La corrida del nodo único falla al final, al escribir el JSON | Falta el alias `master` en `nodo_unico/etc/hosts`: `bash cluster/bin/generar-conf.sh` lo regenera (debe apuntar a `127.0.2.11`). |
| Daemons a medias tras una corrida cortada | `bash cluster/bin/cluster.sh down all` y luego `up all`. |
| `curl` no responde | Verificar el estado con `cluster.sh status`; el Master del clúster está en `127.0.1.11:8080` y el del nodo único en `127.0.2.11:8085`. |

---

## 5. Después de la exposición

La demo sobrescribe `evidencias/salidas/10_mlp_regresion_{cluster,nodo1}.txt` y los monitores en `resultados/`.
Las cifras salen iguales, pero si quieres volver a las salidas entregadas:

```bash
git status
git checkout -- evidencias/salidas resultados
```

Apagar todo:

```bash
bash cluster/bin/cluster.sh down all
bash hive/bin/hms_nodo1.sh stop
bash hive/bin/hms.sh stop
```

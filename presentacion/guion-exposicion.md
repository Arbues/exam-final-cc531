# Guion de la exposición — Examen Final CC531

Arbués Enrique Pérez Villegas y Sergio Sebastián Pezo Jiménez · 16 de diciembre de 2026.

Este guion es el texto exacto que se dice, palabra por palabra. Las líneas en cursiva que empiezan con «→» son
indicaciones de lo que hay que señalar o hacer; no se leen en voz alta. Los números están escritos como se
pronuncian, para no trabarse al leerlos.

## Cuánto texto cabe en 12 minutos

**Ritmo de cálculo: 180 palabras por minuto (3 palabras por segundo).**

- El Instituto Cervantes indica que en español una velocidad normal oscila entre 150 y 200 palabras por
  minuto ([CVC, «Velocidad de habla»](https://cvc.cervantes.es/ensenanza/biblioteca_ele/diccio_ele/diccionario/velocidadhabla.htm)).
- Schwab reúne estudios previos con valores entre 126 y 179 palabras por minuto
  ([Redalyc](https://www.redalyc.org/pdf/332/33267121002.pdf)).
- Emma Rodero (Universitat Pompeu Fabra) encontró que la velocidad óptima para que el oyente procese la
  información está entre 170 y 190 palabras por minuto, y que cuanto más compleja es la información, más lenta
  debe ser ([resumen](https://mariajosebayo.com/2022/09/07/velocidad-habla-comunicacion-efectiva/)).

Usamos 180, el centro del rango óptimo de Rodero: es un ritmo ágil, que deja decir el porqué de cada
decisión, pero sin llegar a las 200 palabras por minuto, donde la comprensión empieza a caer. Para que se
entienda a ese ritmo, las frases son cortas y cada cifra va seguida de una pausa breve.

| Bloque | Láminas | Quién | Palabras | Tiempo |
|---|---|---|---|---|
| Apertura, arquitectura y Hive Metastore | 1–4 | Arbués | 349 | 1:56 |
| Dataset y antecedentes | 5–6 | Arbués | 137 | 0:46 |
| Web scraping, ELT y modelo lógico | 7–10 | Sergio | 399 | 2:13 |
| Consultas de machine learning | 11–15 | Sergio | 383 | 2:08 |
| Resultados y conclusiones | 16–18 | Sergio | 198 | 1:06 |
| Demostración en vivo | después de la 18 | Arbués | 402, dichas mientras corre Spark | 3:35 |
| **Total** | | Arbués 6:17 · Sergio 5:27 | **1 466 + demo** | **11:44** |

**Cómo se calculó la demo.** La demo dura lo que tarda Spark, no lo que dura el texto: la C1 tarda unos 87
segundos de reloj en el clúster y unos 80 en el nodo único. Lo que se dice en los pasos 2, 3 y 5 se dice
**mientras corre**, así que no suma tiempo. Lo que sí suma es lo que se dice fuera de las ejecuciones (pasos 1,
4 y 6, unos 35 segundos) y el tecleo de los comandos (unos 15). En total: 87 + 80 + 35 + 15 ≈ 3:35.

**Margen.** Quedan unos 15 segundos sobre los 12 minutos, así que el ensayo con reloj es obligatorio. Si se
pasan, el orden de recorte es este: primero, el párrafo de **reserva** de la demo (que solo se dice si el nodo
único todavía no termina); después, la oración sobre Derby en la lámina 4 y la de la muestra de diez mil en la
lámina 15, que también están en las preguntas probables.

## Consejos para exponer

1. **No memorizar palabra por palabra.** Lean el guion en voz alta tres o cuatro veces hasta que suene natural
   y después expongan con las ideas, no con el papel. La guía de la UPC recomienda memorizar las ideas
   principales y su orden como hoja de ruta ([UPC](https://www.upc.edu/slt/comcomunicar/assets/files/consells_oral_es.pdf)).
2. **Usar los conectores tal como están escritos.** «Primero, segundo, tercero», «por un lado, por otro»,
   «por eso», «en cambio», «finalmente». Son los que le dicen al profesor que pasamos de una idea a otra. Si
   empiezan con «primero», sigan con «segundo», no con «por otro lado».
3. **Señalar lo que se dice.** Cada vez que nombren una pieza del diagrama, señálenla. El profesor mira la
   pantalla, no a ustedes.
4. **Pausa después de cada cifra importante.** Un segundo de silencio después de «sesenta y siete por ciento»
   vale más que tres frases más.
5. **Frases cortas y una idea por frase.** Si se traban, terminen la frase y sigan con la siguiente; nadie
   conoce el guion excepto ustedes.
6. **Ensayar los dos relevos.** Primero, la última frase de Arbués en la lámina 6 nombra a Sergio, y Sergio
   empieza con «Gracias, Arbués». Después, la última frase de Sergio en la lámina 18 anuncia la demo, y Arbués
   empieza con «Gracias, Sergio» con la terminal ya abierta en su laptop.
7. **Ensayar con reloj, de pie y en voz alta,** al menos dos veces completas, demo incluida.
8. **Mirar al profesor al decir la conclusión de cada lámina,** no a la pantalla.

---

## Bloque de Arbués

### Lámina 1 · Portada · 41 palabras · 14 s

Buenos días, profesor. Somos Arbués Pérez y Sergio Pezo. Montamos un clúster de Spark sobre HDFS con Hive
Metastore y lo usamos para analizar exámenes de laboratorio de pacientes renales de EsSalud, comparándolo con
un nodo único de la misma capacidad.

### Lámina 2 · Contenido · 43 palabras · 14 s

*→ Señala la cadena de cajas de abajo, de izquierda a derecha.*

Seguimos el orden del enunciado. Primero, la infraestructura. Después, el camino del dato que ven abajo: Spark
lo extrae del portal, lo guarda en HDFS como Parquet, lo transforma con Spark SQL y cuatro modelos lo
analizan. Al final, lo ejecutamos en vivo.

### Lámina 3 · Arquitectura del clúster y del nodo único · 141 palabras · 47 s

*→ Señala el maestro, después los dos esclavos y al final la caja naranja.*

Empecemos por la arquitectura. El maestro no procesa datos, sino que coordina: tiene el NameNode, que sabe
dónde está cada bloque; el Master de Spark, que reparte las tareas; y el Hive Metastore. En cambio, los que
trabajan son los dos esclavos, cada uno con un DataNode y un Worker de cuatro núcleos. En naranja está el nodo
único, con ocho núcleos, lo mismo que suman los dos esclavos. Lo hicimos así para que la comparación mida solo
el efecto de distribuir, y no el de tener más máquina.

Ahora bien, ¿cómo armamos tres máquinas en una laptop? En WSL no hay VirtualBox ni permisos de administrador,
así que cada nodo es una máquina virtual ligera hecha con namespaces de Linux, con su propio nombre, IP y
directorios. Y usamos Spark standalone porque el enunciado pide justamente un Master y Workers.

### Lámina 4 · Hive Metastore compartido · 124 palabras · 41 s

*→ Señala PostgreSQL, después el metastore del centro, después las tres flechas de arriba y al final la flecha
punteada hacia HDFS.*

Pasemos al catálogo. Sin un metastore, las tablas de Spark SQL desaparecen al cerrar la sesión; por eso
configuramos Hive Metastore. El catálogo lo guardamos en PostgreSQL y no en Derby, porque Derby embebido
acepta una sola conexión a la vez, y aquí son tres nodos. Encima corre Hive tres punto uno y no la versión
cuatro, porque Spark tres punto cinco solo acepta metastores hasta la tres punto uno. Además, creamos las
setenta y cuatro tablas del catálogo con schematool antes de arrancar, para que ningún proceso las cree a
medias. Como ven, los tres nodos apuntan al mismo servicio, así que el catálogo es uno solo, mientras que los
datos se quedan en HDFS. Con la infraestructura lista, veamos qué datos procesa.

### Lámina 5 · Dataset usado · 66 palabras · 22 s

*→ Señala el título del dataset y después las cuatro cifras de abajo.*

El enunciado pide un dataset de salud, y elegimos este: exámenes de laboratorio de pacientes renales,
publicados por EsSalud en la Plataforma Nacional de Datos Abiertos. Lo elegimos por tres razones. Tiene campos
decimales, como la creatinina y la glucosa, que sirven para regresión. Tiene volumen: ciento treinta y nueve
mil exámenes de sesenta y cinco mil pacientes. Y tiene licencia abierta, así que podemos procesarlo.

### Lámina 6 · Antecedentes del dataset · 71 palabras · 24 s

*→ Señala cada recuadro mientras lo nombras.*

Sobre los antecedentes, ningún artículo usa todavía esta extracción, pero tres referencias respaldan lo que
hicimos. En lo institucional, EsSalud la publicó junto con otros tres datasets de laboratorio. En lo clínico,
la guía KDIGO define los estadios renales con la creatinina; por eso la usamos en dos consultas. Y en lo
metodológico, Tangri predice la falla renal con datos de laboratorio. Ahora, Sergio explica cómo llegaron los
datos al clúster.

---

## Bloque de Sergio

### Lámina 7 · Web scraping automatizado con Spark · 136 palabras · 45 s

*→ Señala el portal, después el driver, después los ejecutores y al final HDFS, siguiendo los números.*

Gracias, Arbués. La extracción del dataset también la hace Spark, sin descargas manuales. Primero, el driver
pide al portal su lista de tres mil seiscientos cincuenta y dos datasets y se queda con trescientos trece de
salud. Luego, los ejecutores consultan esos candidatos en paralelo, eligen el de EsSalud y descargan sus dos
archivos. Repartimos ese trabajo porque es lento por la red, no por la CPU.

Aquí tomamos dos decisiones. Por un lado, el buscador de la API está bloqueado por el firewall del portal:
redirige y pierde los parámetros. Por eso listamos todo y consultamos uno por uno. Por otro lado, un archivo
tiene veintiséis columnas y el otro veintiocho, en distinto orden; leídos por posición, la mitad de los datos
quedaba corrida. Por eso ubicamos cada valor por el nombre de su columna.

### Lámina 8 · Web scraping · pasos, código y resultado en HDFS · 67 palabras · 22 s

*→ Señala el código de la izquierda y después las carpetas de la derecha.*

Este es el código. A la izquierda, mapPartitions le da a cada ejecutor un lote de candidatos. Luego,
partitionBy escribe el Parquet en una carpeta por año y mes; lo particionamos así porque, cuando una consulta
filtra por fecha, Spark solo lee las carpetas que necesita. A la derecha, HDFS lo confirma. Además, el script
cuenta las filas a la entrada y a la salida, y coinciden.

### Lámina 9 · Proceso ELT paso a paso · 127 palabras · 42 s

*→ Recorre la tabla fila por fila mientras dices «primero», «segundo», «tercero».*

Pasamos al ELT, todo con Spark SQL. Es ELT y no ETL porque cargamos el dato crudo antes de transformarlo
dentro del clúster; así, si una regla falla, solo volvemos a correr el SQL, sin descargar nada. Primero,
creamos la base lógica salud_erc en HDFS. Segundo, cargamos el Parquet tal cual. Tercero, transformamos, y
aquí hubo una decisión clave: cada fila trae dos exámenes sin orden fijo, y la creatinina está en la primera
columna en noventa mil filas y en la segunda en cuarenta y ocho mil. Por eso la buscamos por el nombre del
examen y la pasamos a miligramos por decilitro. Cuarto, armamos el modelo dimensional. Y quinto, descartamos
lecturas imposibles, como creatininas mayores a veinticinco: quedan ciento treinta y cuatro mil seiscientas
filas.

### Lámina 10 · Modelo lógico de la base de datos salud_erc · 69 palabras · 23 s

*→ Señala el centro, después las dimensiones alrededor y al final la caja naranja.*

Este es el modelo lógico, en estrella. Al centro está la tabla de hechos, con una fila por examen y medidas
como la creatinina y la glucosa. Alrededor están las dimensiones de tiempo, geografía, establecimiento,
diagnóstico y servicio. Elegimos la estrella porque cualquier análisis se resuelve con un solo nivel de joins.
Y en naranja está ml_dataset, una tabla plana para que los cuatro modelos lean exactamente lo mismo.

### Lámina 11 · Las cuatro consultas de machine learning · 71 palabras · 24 s

*→ Señala las filas de la tabla, de C1 a C4.*

Sobre esa tabla hicimos cuatro preguntas. Dos de regresión: qué creatinina tendrá el paciente y cuántos días
tardará su resultado. Y dos de clasificación: en qué estadio renal está y si su glucosa es normal, prediabetes
o diabetes. Pusimos un objetivo distinto por modelo para no repetir la misma pregunta. Además, MLlib no trae
el perceptrón ni la SVM para regresión, ni tampoco KNN, así que esos tres los programamos nosotros.

### Lámina 12 · C1, regresión con perceptrón multicapa · 79 palabras · 26 s

*→ Señala la entrada, después el código y al final la curva.*

La primera consulta predice la creatinina con nueve datos del paciente, como la edad, el sexo y la glucosa. En
el código, cada worker calcula el gradiente de su partición con mapPartitions, y treeReduce los suma por
niveles, para que el driver no reciba todo de golpe. La pérdida baja de uno coma tres a cero coma treinta y
nueve en sesenta épocas, así que la red aprende. En prueba, se equivoca en promedio por dos coma cuatro
miligramos.

### Lámina 13 · C2, regresión con máquina de vectores de soporte · 71 palabras · 24 s

*→ Señala la línea de código del margen y después la curva.*

La segunda consulta predice cuántos días tarda el resultado, con una SVM de regresión que solo castiga los
errores mayores que un margen. La elegimos porque casi todos los resultados salen el mismo día o al siguiente,
y así los pocos casos extremos no dominan el ajuste. La pérdida baja y oscila alrededor de cero coma treinta,
algo normal con paso fijo. El error medio es de uno coma veintiséis días.

### Lámina 14 · C3, clasificación con Random Forest · 76 palabras · 25 s

*→ Señala la diagonal de la matriz y después la última fila.*

La tercera consulta clasifica el estadio renal en cinco clases, con un Random Forest de cien árboles. Lo
elegimos porque capta relaciones no lineales y además dice qué variable pesa más. La diagonal de la matriz son
los aciertos: sesenta y siete por ciento, y el estadio terminal llega al noventa y dos. Incluimos la
creatinina a propósito, porque la guía KDIGO define el estadio con ella; de hecho, pesa el setenta y tres por
ciento.

### Lámina 15 · C4, clasificación con KNN · 86 palabras · 29 s

*→ Señala el código y después la curva que sube con k.*

La última consulta clasifica la glucosa con KNN, que resolvimos en Spark SQL: un crossJoin calcula todas las
distancias y una ventana se queda con los k vecinos más cercanos. Usamos una muestra de diez mil contra mil,
porque el crossJoin crece al cuadrado: con todos los datos serían miles de millones de distancias. Con más
vecinos, el acierto sube de cero coma cuarenta a cero coma cuarenta y seis. Es modesto, porque la glucosa
depende del ayuno y la dieta, que el dataset no trae.

### Lámina 16 · Métricas en el clúster y en el nodo único · 61 palabras · 20 s

*→ Señala un par de barras azul y naranja y después las tablas de abajo.*

Pasemos a los resultados. Cada barra azul del clúster tiene al lado una naranja del nodo único, y miden lo
mismo; debajo están las tablas que pide el enunciado. En el Random Forest y el KNN coinciden exactamente. En
las regresiones solo cambia la cuarta cifra, porque las sumas en paralelo se hacen en otro orden, y eso mueve
los últimos decimales.

### Lámina 17 · Tiempos, speedup, CPU y memoria · 72 palabras · 24 s

*→ Señala la columna de speedup y después la línea punteada del gráfico.*

Ahora, el rendimiento. El speedup es el tiempo del nodo único entre el del clúster: si pasa de uno, ganó el
clúster. Quedó entre cero coma noventa y cinco y uno coma cero cuatro, es decir, empataron. Hay dos razones.
Primero, sesenta megas caben de sobra en una sola máquina. Segundo, los tres nodos comparten el mismo
procesador. Por eso, lo que el clúster gana repartiendo, lo pierde coordinando por la red.

### Lámina 18 · Conclusiones · 65 palabras · 22 s

*→ Mira al profesor, no a la pantalla.*

En conclusión, el clúster y el nodo único funcionan, el catálogo de Hive se comparte, y el scraping y el ELT
son automáticos con Spark. Los cuatro modelos dan los mismos resultados en ambos entornos. La lección es que
distribuir tiene un costo, que solo se recupera con datos grandes. Para cerrar, Arbués va a ejecutar en vivo
la primera consulta en los dos entornos.

---

## Cierre de Arbués

### Demostración en vivo, después de la lámina 18 · 402 palabras · unos 3:35 con las esperas de Spark

*→ Arbués cambia a la terminal de su laptop y sigue los comandos de `DEMO.md`, sección 2.*

**Paso 1 · Estado de los daemons.** *→ Ejecuta `cluster.sh status` y señala las filas.*

Gracias, Sergio. Este es el clúster funcionando ahora mismo. El maestro tiene el NameNode y el Master de
Spark; slave1 y slave2, su DataNode y su Worker; y abajo está el nodo único, con todo en una sola máquina.
Todos dicen UP.

**Paso 2 · La consulta C1 en el clúster.** *→ Lanza `run_modelo.sh … cluster` y abre el `tail -F`. Lo que
sigue se dice mientras corre.*

Ahora lanzamos la primera consulta, el perceptrón multicapa, contra el Master del clúster. El script lee la
tabla ml_dataset desde la base lógica en HDFS y entrena durante sesenta épocas. En cada época, cada worker
calcula el gradiente con su parte de los datos, y luego el driver los suma. Estas líneas que aparecen son la
pérdida de entrenamiento; salen en bloques, y vean cómo va bajando.

**Paso 3 · El trabajo repartido.** *→ Ejecuta el `curl` al Master y señala htop. Sigue corriendo.*

Mientras entrena, comprobemos que el trabajo de verdad está repartido. Le preguntamos al Master de Spark qué
está usando: hay dos workers vivos, y los dos tienen núcleos ocupados por nuestra aplicación. Además, en htop
se ven los procesos Java de los nodos trabajando al mismo tiempo.

**Paso 4 · Resultado del clúster.** *→ Ejecuta el `grep` de las métricas.*

Terminó. El error es de tres coma veinticinco miligramos por decilitro, y el entrenamiento tomó unos cincuenta
y siete segundos.

**Paso 5 · La misma consulta en el nodo único.** *→ Lanza `run_modelo.sh … nodo1`, abre su `tail -F` y ejecuta
el `curl` al Master del nodo único. Lo que sigue se dice mientras corre.*

Ahora corremos exactamente el mismo script, sin cambiar una línea, pero contra el Master del nodo único. La
diferencia es que aquí hay un solo worker, con los mismos ocho núcleos y cuatro gigas que suman los dos
esclavos. Además, este nodo tiene su propio HDFS y su propio metastore, así que es un entorno completamente
aparte. Mientras corre, les adelanto qué esperamos: si el código es el mismo y la semilla es la misma, el
resultado también debería ser el mismo.

**Reserva, solo si la ejecución todavía no termina.** Lo único que cambia es cómo viaja el trabajo. En el
clúster, el driver manda tareas a dos máquinas y espera sus gradientes por la red. Aquí, en cambio, todo
ocurre dentro de la misma máquina, sin red de por medio. Por eso, como vimos en el speedup, los tiempos casi
empatan.

**Paso 6 · Comparar y cerrar.** *→ Ejecuta el `grep` de las dos salidas y señala RMSE y TIEMPO_SEG.*

Comparemos. El error es prácticamente igual en los dos entornos, tres coma veinticinco, y el tiempo también:
cincuenta y siete segundos en el clúster y cincuenta y cinco en el nodo único. Es lo mismo que mostramos en
los resultados, ahora en vivo. Muchas gracias; quedamos atentos a sus preguntas.

*→ Fin de la exposición. Si preguntan por algo, vuelve a la lámina o al anexo que corresponda.*

---

## Preguntas probables del profesor

Las respuestas también están escritas para decirlas tal cual. Son verdaderas: no inventen cifras que no estén
en las salidas. Si ayuda, abran el anexo correspondiente.

**¿Por qué no usaron VirtualBox?**

La laptop corre WSL, donde VirtualBox no está disponible, y el enunciado permite otro virtualizador a nuestro
criterio. Por eso, cada nodo es una máquina virtual ligera hecha con namespaces de Linux: tiene su propio
nombre, su propio archivo de hosts, su propia IP y sus propios directorios de datos y de logs. Para Hadoop y
Spark, son máquinas distintas que se comunican por la red.

**¿Por qué usaron Spark standalone y no YARN?**

Porque el enunciado describe un Master de Spark en el maestro y Workers en los esclavos, y eso es justamente
el modo standalone. YARN agregaría un gestor de recursos que no se pide.

**¿Por qué la réplica de HDFS es dos y no tres?**

Porque solo hay dos DataNodes. Con réplica tres, HDFS marcaría todos los bloques como subreplicados, porque no
tiene un tercer nodo donde copiarlos. Con réplica dos, cada bloque está en los dos esclavos, y si uno cae no se
pierde nada. Por eso el chequeo de HDFS da estado sano, sin bloques subreplicados.

**¿Por qué PostgreSQL y no Derby para el metastore?**

Porque Derby embebido, que es el que trae Hive por defecto, acepta una sola conexión a la vez. Aquí el
catálogo lo consultan tres nodos, así que necesitábamos una base de datos de verdad. PostgreSQL lo instalamos
en espacio de usuario, en el puerto cinco mil cuatrocientos treinta y tres, porque no teníamos permisos de
administrador y el puerto por defecto es del sistema.

**¿Por qué el KNN usa una muestra y no todos los datos?**

Porque el crossJoin compara cada examen de prueba contra todos los de entrenamiento: con los noventa y cuatro
mil de entrenamiento y los cuarenta mil de prueba serían casi cuatro mil millones de distancias. Con diez mil
contra mil son diez millones, que caben en memoria y terminan en un minuto. La muestra se ordena antes de
limitarla, para que sea la misma en los dos entornos.

**¿Por qué el clúster no es más rápido?**

Por dos razones. Primero, los sesenta megas caben en un solo nodo. Segundo, los tres nodos comparten la misma
CPU física. Entonces, el clúster paga la red, la serialización y la coordinación, y con este volumen no
alcanza a recuperarlo. Con varios gigas, o con máquinas físicas separadas, el reparto sí compensaría.

**¿Por qué Hive tres punto uno y no la versión cuatro?**

Porque Spark tres punto cinco solo puede usar metastores hasta la versión tres punto uno punto tres. La
versión cuatro arranca, pero Spark no la puede usar como catálogo.

**¿Por qué el nodo único tiene su propio metastore en otro puerto?**

Porque el metastore del clúster ya ocupa el puerto nueve mil ochenta y tres en todas las interfaces. Por eso,
el del nodo único usa el nueve mil ochenta y cuatro y tiene su propia base en PostgreSQL. Así, los dos
entornos quedan completamente separados.

**¿Por qué el R cuadrado de la SVM es negativo?**

Porque la SVM de regresión minimiza el error absoluto: aprende el valor típico, que es cero o un día, y por
eso su error medio es bueno, uno coma veintiséis días. En cambio, el R cuadrado compara errores al cuadrado,
y unos pocos resultados que tardaron semanas pesan muchísimo. En resumen, el modelo acierta el caso típico,
pero no anticipa los retrasos excepcionales.

**El KNN acierta cuarenta y seis por ciento, ¿no es poco?**

Sí, y es un hallazgo. La glucosa de un paciente depende sobre todo de cosas que el dataset no tiene, como el
ayuno, la dieta o el tratamiento; la edad, el sexo y la creatinina casi no la explican. La curva confirma que
el modelo mejora con más vecinos, pero el techo lo pone la información disponible.

**¿No es trampa usar la creatinina para predecir el estadio?**

La clínica define el estadio a partir de la creatinina, así que la incluimos a propósito. El Random Forest le
da el setenta y tres por ciento de la importancia, lo que confirma que el código de diagnóstico es coherente
con el laboratorio. Además, lo decimos explícitamente en el informe.

**¿Por qué programaron el MLP y la SVM a mano?**

Porque Spark solo trae el perceptrón para clasificación y la SVM para clasificación binaria. Para hacer
regresión, implementamos el descenso de gradiente distribuido sobre RDD: cada partición calcula su gradiente
con mapPartitions y el driver los suma con treeReduce. Además, eso nos da la curva de pérdida época por
época, que pide el enunciado.

**¿Qué hace exactamente el Hive Metastore?**

Guarda en PostgreSQL el catálogo: qué bases y tablas existen, cuáles son sus columnas y dónde están en HDFS.
Sin él, las tablas de Spark SQL desaparecen al cerrar la sesión. Con él, la base salud_erc persiste y
cualquier nodo la ve.

**¿Cómo saben que el scraping no se saltó filas?**

El script cuenta las filas de cada archivo y las vuelve a contar en el Parquet: ciento treinta y nueve mil
ciento sesenta y uno en los dos lados, es decir, diferencia cero. Además, verifica la huella SHA doscientos
cincuenta y seis de cada archivo.

**¿Cómo encontraron la creatinina si cambia de columna?**

Cada fila trae dos exámenes, pero no en un orden fijo: en noventa mil filas la creatinina está en la primera
columna y en cuarenta y ocho mil, en la segunda. Por eso, el SQL la busca por el nombre del procedimiento y,
si viene en milimoles por litro, la convierte a miligramos por decilitro.

---

## Mapa del código para estudiarlo

Lean los archivos en este orden, que es el mismo orden en que corre el proyecto.

| Orden | Archivo | Qué mirar |
|---|---|---|
| 1 | `cluster/bin/comun.sh` | La tabla de nodos con sus IP y `en_nodo()`, que mete cada daemon en su propio namespace. |
| 2 | `cluster/bin/generar-conf.sh` | `core-site.xml`, `hdfs-site.xml` y `spark-defaults` de cada nodo. |
| 3 | `cluster/bin/cluster.sh` | `arriba_cluster()`: el orden NameNode → DataNodes → Master → Workers. |
| 4 | `hive/bin/hms.sh` | Cómo se levanta PostgreSQL sin root y el metastore en el puerto 9083. |
| 5 | `code/scraping/scraping_pnda.py` | `consultar_paquetes()` en `mapPartitions` y la escritura a Parquet. |
| 6 | `code/elt/10_elt_erc.sql` | `CREATE DATABASE … LOCATION`, el `CASE WHEN` de la creatinina y `ml_dataset`. |
| 7 | `code/ml/10_mlp_regresion.scala` | `mapPartitions` (gradiente por partición) + `treeReduce` (suma en el driver). |
| 8 | `code/ml/20_svm_regresion.scala` | El mismo patrón con la pérdida epsilon-insensible. |
| 9 | `code/ml/30_rf_clasificacion.scala` | El Random Forest de MLlib y la curva de error según el número de árboles. |
| 10 | `code/ml/40_knn_clasificacion.scala` | `crossJoin` + distancia + `row_number()` sobre una ventana. |
| 11 | `code/ml/run_modelo.sh` | Cómo se lanza cada consulta en `cluster` o `nodo1` y se mide el tiempo. |

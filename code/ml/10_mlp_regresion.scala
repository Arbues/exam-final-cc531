// =====================================================================
// Q1 [Regresión] — Perceptrón multicapa (MLP) con descenso de gradiente
// distribuido sobre RDDs.
// Pregunta: ¿qué nivel de creatinina sérica (mg/dL) cabe esperar en un
// paciente con ERC según su glucosa, edad, sexo, edad del médico y el
// servicio donde se atendió?
//
// Spark MLlib solo trae MultilayerPerceptronClassifier (clasificación), así
// que la regresión se implementa como un MLP 9-16-1 con activación tanh:
// cada iteración calcula el gradiente por partición en los executors y el
// driver suma y actualiza los pesos. La pérdida por iteración es la curva de
// pérdida de entrenamiento que pide el enunciado.
// Entrada : salud_erc.ml_dataset (base lógica creada por el ELT con Spark SQL)
// =====================================================================
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{VectorAssembler, StringIndexer, StandardScaler}
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.linalg.Vector
import scala.util.Random

val t0 = System.nanoTime()
val entorno = sys.env.getOrElse("ENTORNO", "cluster")
spark.sql("USE salud_erc")

val base = spark.table("salud_erc.ml_dataset")
  .join(spark.table("salud_erc.dim_geografia").select(col("ubigeo").as("id_geografia"), col("departamento")), Seq("id_geografia"), "left")
val total = base.count()
println(s"[Q1] filas en ml_dataset = $total")

// ---------- preparación: categóricas indexadas + estandarización ----------
val idxServ = new StringIndexer().setInputCol("id_servicio").setOutputCol("i_servicio").setHandleInvalid("keep")
val idxDep  = new StringIndexer().setInputCol("departamento").setOutputCol("i_departamento").setHandleInvalid("keep")
val cols = Array("edad", "sexo_masculino", "edad_medico", "glucosa_mgdl",
                 "dias_muestra_resultado", "anio", "mes", "i_servicio", "i_departamento")
val asm  = new VectorAssembler().setInputCols(cols).setOutputCol("crudo")
val esc  = new StandardScaler().setInputCol("crudo").setOutputCol("features")
   .setWithMean(true).setWithStd(true)
val prep = new Pipeline().setStages(Array(idxServ, idxDep, asm, esc)).fit(base)

// objetivo estandarizado: el MLP converge mucho mejor con la etiqueta centrada
val etiqueta = base.select(mean(col("creatinina_mgdl")).as("mu"), stddev_pop(col("creatinina_mgdl")).as("sd")).head()
val mu = etiqueta.getAs[Double]("mu"); val sd = etiqueta.getAs[Double]("sd")
println(f"[Q1] objetivo creatinina: media=$mu%.4f sd=$sd%.4f")

val datos = prep.transform(base)
  .select(col("features"), ((col("creatinina_mgdl") - lit(mu)) / lit(sd)).as("label"))
  .rdd.map(r => (r.getAs[Vector](0).toArray, r.getDouble(1))).cache()

val Array(trainRDD, testRDD) = datos.randomSplit(Array(0.7, 0.3), seed = 42)
val nTrain = trainRDD.count(); val nTest = testRDD.count()
val nEnt = cols.length; val nOcu = 16; val nSal = 1
println(s"[Q1] train=$nTrain test=$nTest features=$nEnt ocultas=$nOcu particiones=${trainRDD.getNumPartitions}")

// ---------- MLP 9-16-1 con tanh ----------
val rnd = new Random(42)
var W1 = Array.fill(nOcu * nEnt)(rnd.nextGaussian() * math.sqrt(2.0 / nEnt))
var b1 = Array.fill(nOcu)(0.0)
var W2 = Array.fill(nOcu)(rnd.nextGaussian() * math.sqrt(2.0 / nOcu))
var b2 = 0.0
val nPar = nOcu * nEnt + nOcu + nOcu + 1

def forward(x: Array[Double]): (Array[Double], Double) = {
  val a = new Array[Double](nOcu)
  var j = 0
  while (j < nOcu) {
    var s = b1(j); var i = 0
    while (i < nEnt) { s += W1(j * nEnt + i) * x(i); i += 1 }
    a(j) = math.tanh(s); j += 1
  }
  var y = b2; j = 0
  while (j < nOcu) { y += W2(j) * a(j); j += 1 }
  (a, y)
}

val epocas = 60
val lr = 0.15
val curva = scala.collection.mutable.ArrayBuffer[(Int, Double, Double)]()

var ep = 1
while (ep <= epocas) {
  val w1 = W1; val w2 = W2; val c1 = b1; val c2 = b2
  val bc = spark.sparkContext.broadcast((w1, w2, c1, c2))
  val parciales = trainRDD.mapPartitions { it =>
    val (w1b, w2b, b1b, b2b) = bc.value
    val g = new Array[Double](nPar)
    var loss = 0.0; var n = 0L
    val a = new Array[Double](nOcu); val dz = new Array[Double](nOcu)
    while (it.hasNext) {
      val (x, y) = it.next()
      var j = 0
      while (j < nOcu) {
        var s = b1b(j); var i = 0
        while (i < nEnt) { s += w1b(j * nEnt + i) * x(i); i += 1 }
        a(j) = math.tanh(s); j += 1
      }
      var yh = b2b; j = 0
      while (j < nOcu) { yh += w2b(j) * a(j); j += 1 }
      val err = yh - y
      loss += 0.5 * err * err; n += 1
      // gradientes de la capa de salida
      g(nOcu * nEnt + nOcu + nOcu) += err
      j = 0
      while (j < nOcu) {
        g(nOcu * nEnt + nOcu + j) += err * a(j)
        dz(j) = err * w2b(j) * (1.0 - a(j) * a(j))
        j += 1
      }
      // gradientes de la capa oculta
      j = 0
      while (j < nOcu) {
        g(nOcu * nEnt + j) += dz(j)
        var i = 0
        while (i < nEnt) { g(j * nEnt + i) += dz(j) * x(i); i += 1 }
        j += 1
      }
    }
    Iterator((g, loss, n))
  }
  val (gTotal, lossTotal, nTotal) = parciales.treeReduce { (p, q) =>
    var k = 0; while (k < nPar) { p._1(k) += q._1(k); k += 1 }
    (p._1, p._2 + q._2, p._3 + q._3)
  }
  bc.unpersist(blocking = false)
  var k = 0
  while (k < nPar) { gTotal(k) /= nTotal.toDouble; k += 1 }
  k = 0; while (k < nOcu * nEnt) { W1(k) -= lr * gTotal(k); k += 1 }
  k = 0; while (k < nOcu) { b1(k) -= lr * gTotal(nOcu * nEnt + k); k += 1 }
  k = 0; while (k < nOcu) { W2(k) -= lr * gTotal(nOcu * nEnt + nOcu + k); k += 1 }
  b2 -= lr * gTotal(nPar - 1)
  val loss = lossTotal / nTotal
  println(f"[Q1][curva] epoca=$ep loss_train=$loss%.6f")
  curva += ((ep, loss, 0.0))
  ep += 1
}
println(s"[Q1] entrenamiento terminado: ${curva.size} épocas, ${nPar} parámetros")

// ---------- métricas sobre el conjunto de prueba ----------
val predicciones = testRDD.map { case (x, y) => val (_, yz) = forward(x); (y * sd + mu, yz * sd + mu) }.collect()
val n = predicciones.length
var sse = 0.0; var sae = 0.0; var sy = 0.0
for ((y, p) <- predicciones) { sse += (p - y) * (p - y); sae += math.abs(p - y); sy += y }
val media = sy / n
var sst = 0.0
for ((y, _) <- predicciones) sst += (y - media) * (y - media)
val rmse = math.sqrt(sse / n); val mse = sse / n; val mae = sae / n; val r2 = 1.0 - sse / sst
println(f"[Q1] MLP_regresion rmse=$rmse%.4f mse=$mse%.4f mae=$mae%.4f r2=$r2%.4f")
val seg = (System.nanoTime() - t0) / 1e9
println(f"[Q1] TIEMPO_SEG=$seg%.2f entorno=$entorno")

// ---------- inputs y outputs de la consulta ----------
println("[Q1] muestra de predicciones (creatinina real vs predicha, mg/dL):")
predicciones.take(10).foreach { case (y, p) => println(f"  real=$y%7.2f  predicha=$p%7.2f") }

import spark.implicits._
val res = Seq(
  ("entorno", entorno), ("modelo", "MLP_regresion"), ("filas_total", total.toString),
  ("filas_train", nTrain.toString), ("filas_test", nTest.toString),
  ("arquitectura", s"$nEnt-$nOcu-1"), ("epocas", epocas.toString),
  ("rmse", f"$rmse%.6f"), ("mse", f"$mse%.6f"), ("mae", f"$mae%.6f"), ("r2", f"$r2%.6f"),
  ("tiempo_seg", f"$seg%.2f"),
  ("curva", curva.map { case (e, l, _) => s"$e:${"%.6f".format(l)}" }.mkString(","))
).toDF("metrica", "valor")
res.write.mode("overwrite").json(s"hdfs://master:9000/resultados/ml/q1_mlp_$entorno")
println(s"[Q1] JSON escrito en hdfs://master:9000/resultados/ml/q1_mlp_$entorno")
spark.stop()
sys.exit(0)

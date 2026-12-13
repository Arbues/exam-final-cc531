// =====================================================================
// Q2 [Regresión] — Máquina de vectores de soporte para regresión (SVR
// lineal, pérdida epsilon-insensible) con descenso de subgradiente
// distribuido sobre RDDs.
// Pregunta: ¿cuántos días demorará el laboratorio en entregar el resultado
// del examen de creatinina, según el perfil del paciente y el servicio?
// Objetivo decimal: dias_muestra_resultado.
//
// Spark 3.5.8 no trae un SVR en su API (solo SVMWithSGD de clasificación),
// así que se implementa el SVR: se minimiza
//     (lambda/2)*||w||^2 + (1/n) * sum max(0, |y - (w.x + b)| - epsilon)
// calculando el subgradiente por partición en los executors y actualizando
// los pesos en el driver (mismo patrón que el MLP de la Q1).
// =====================================================================
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{VectorAssembler, StringIndexer, StandardScaler}
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.linalg.Vector

val t0 = System.nanoTime()
val entorno = sys.env.getOrElse("ENTORNO", "cluster")
spark.sql("USE salud_erc")

val base = spark.table("salud_erc.ml_dataset")
  .join(spark.table("salud_erc.dim_geografia").select(col("ubigeo").as("id_geografia"), col("departamento")), Seq("id_geografia"), "left")
val total = base.count()
println(s"[Q2] filas en ml_dataset = $total")

val idxServ = new StringIndexer().setInputCol("id_servicio").setOutputCol("i_servicio").setHandleInvalid("keep")
val idxDep  = new StringIndexer().setInputCol("departamento").setOutputCol("i_departamento").setHandleInvalid("keep")
val cols = Array("edad", "sexo_masculino", "edad_medico", "glucosa_mgdl", "creatinina_mgdl",
                 "anio", "mes", "i_servicio", "i_departamento")
val asm = new VectorAssembler().setInputCols(cols).setOutputCol("crudo")
val esc = new StandardScaler().setInputCol("crudo").setOutputCol("features").setWithMean(true).setWithStd(true)
val prep = new Pipeline().setStages(Array(idxServ, idxDep, asm, esc)).fit(base)

val et = base.select(mean(col("dias_muestra_resultado")).as("mu"), stddev_pop(col("dias_muestra_resultado")).as("sd")).head()
val mu = et.getAs[Double]("mu"); val sd = if (et.getAs[Double]("sd") == 0.0) 1.0 else et.getAs[Double]("sd")
println(f"[Q2] objetivo dias_muestra_resultado: media=$mu%.4f sd=$sd%.4f")

val datos = prep.transform(base)
  .select(col("features"), ((col("dias_muestra_resultado") - lit(mu)) / lit(sd)).as("label"))
  .rdd.map(r => (r.getAs[Vector](0).toArray, r.getDouble(1))).cache()

val Array(trainRDD, testRDD) = datos.randomSplit(Array(0.7, 0.3), seed = 7)
val nTrain = trainRDD.count(); val nTest = testRDD.count()
val nEnt = cols.length
println(s"[Q2] train=$nTrain test=$nTest features=$nEnt particiones=${trainRDD.getNumPartitions}")

// ---------- SVR lineal: w (nEnt) + b, pérdida epsilon-insensible ----------
var w = Array.fill(nEnt)(0.0); var b = 0.0
val epsilon = 0.1      // en unidades de la etiqueta estandarizada
val lambda = 0.001     // regularización L2
val eta = 0.5          // tasa de aprendizaje
val epocas = 40
val curva = scala.collection.mutable.ArrayBuffer[(Int, Double)]()

var ep = 1
while (ep <= epocas) {
  val wb = spark.sparkContext.broadcast((w, b))
  val parcial = trainRDD.mapPartitions { it =>
    val (wb0, b0) = wb.value
    val g = new Array[Double](nEnt + 1)
    var loss = 0.0; var n = 0L
    while (it.hasNext) {
      val (x, y) = it.next()
      var dot = b0; var i = 0
      while (i < nEnt) { dot += wb0(i) * x(i); i += 1 }
      val r = y - dot
      // pérdida epsilon-insensible + L2
      loss += (if (math.abs(r) > epsilon) math.abs(r) - epsilon else 0.0)
      if (math.abs(r) > epsilon) {
        val s = -math.signum(r)
        i = 0
        while (i < nEnt) { g(i) += s * x(i); i += 1 }
        g(nEnt) += s
      }
      n += 1
    }
    Iterator((g, loss, n))
  }
  val (gT, lossT, nT) = parcial.treeReduce { (p, q) =>
    var k = 0; while (k < nEnt + 1) { p._1(k) += q._1(k); k += 1 }
    (p._1, p._2 + q._2, p._3 + q._3)
  }
  wb.unpersist(blocking = false)
  var i = 0
  while (i < nEnt) {
    val grad = lambda * w(i) + gT(i) / nT.toDouble
    w(i) -= eta * grad
    i += 1
  }
  b -= eta * (gT(nEnt) / nT.toDouble)
  val perdida = lossT / nT + 0.5 * lambda * w.map(v => v * v).sum
  println(f"[Q2][curva] epoca=$ep loss_train=$perdida%.6f")
  curva += ((ep, perdida))
  ep += 1
}
println(s"[Q2] SVR entrenado: ${curva.size} épocas, ${nEnt + 1} parámetros")

// ---------- métricas en unidades originales (días) ----------
val pred = testRDD.map { case (x, y) =>
  var dot = b; var i = 0
  while (i < nEnt) { dot += w(i) * x(i); i += 1 }
  (y * sd + mu, dot * sd + mu)
}.collect()
val n = pred.length
var sse = 0.0; var sae = 0.0; var sy = 0.0
for ((y, p) <- pred) { sse += (p - y) * (p - y); sae += math.abs(p - y); sy += y }
val media = sy / n
var sst = 0.0
for ((y, _) <- pred) sst += (y - media) * (y - media)
val rmse = math.sqrt(sse / n); val mse = sse / n; val mae = sae / n
val r2 = if (sst == 0.0) 0.0 else 1.0 - sse / sst
println(f"[Q2] SVM_regresion rmse=$rmse%.4f mse=$mse%.4f mae=$mae%.4f r2=$r2%.4f")
val seg = (System.nanoTime() - t0) / 1e9
println(f"[Q2] TIEMPO_SEG=$seg%.2f entorno=$entorno")

println("[Q2] muestra de predicciones (días reales vs predichos):")
pred.take(10).foreach { case (y, p) => println(f"  real=$y%6.2f  predicho=$p%6.2f") }

import spark.implicits._
val res = Seq(
  ("entorno", entorno), ("modelo", "SVM_regresion"), ("filas_total", total.toString),
  ("filas_train", nTrain.toString), ("filas_test", nTest.toString),
  ("epsilon", epsilon.toString), ("lambda", lambda.toString), ("epocas", epocas.toString),
  ("rmse", f"$rmse%.6f"), ("mse", f"$mse%.6f"), ("mae", f"$mae%.6f"), ("r2", f"$r2%.6f"),
  ("tiempo_seg", f"$seg%.2f"),
  ("curva", curva.map { case (e, l) => s"$e:${"%.6f".format(l)}" }.mkString(","))
).toDF("metrica", "valor")
res.write.mode("overwrite").json(s"hdfs://master:9000/resultados/ml/q2_svm_$entorno")
println(s"[Q2] JSON escrito en hdfs://master:9000/resultados/ml/q2_svm_$entorno")
spark.stop()
sys.exit(0)

// =====================================================================
// Q4 [Clasificación] — K-Nearest Neighbours (implementado sobre Spark SQL)
// Pregunta: ¿el examen corresponde a un paciente con glucemia normal,
// prediabetes o diabetes (3 clases derivadas de la glucosa en mg/dL), según
// la edad, el sexo, la creatinina y el tiempo de respuesta del laboratorio?
// Spark MLlib no trae KNN: se implementa con producto cartesiano + distancia
// euclidiana estandarizada + ventana por rango y voto mayoritario.
// Entrada : salud_erc.ml_dataset (base lógica creada por el ELT)
// Salida  : Accuracy, Precisión, Recall, F1 + curva accuracy vs k
// =====================================================================
import org.apache.spark.sql.functions._
import org.apache.spark.sql.Column
import org.apache.spark.sql.expressions.Window
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator

val t0 = System.nanoTime()
val entorno = sys.env.getOrElse("ENTORNO", "cluster")
spark.sql("USE salud_erc")

val base = spark.table("salud_erc.ml_dataset")
  .withColumn("clase",
    when(col("glucosa_mgdl") < 100, "Normal")
      .when(col("glucosa_mgdl") < 126, "Prediabetes")
      .otherwise("Diabetes"))
  .withColumn("clase_id",
    when(col("glucosa_mgdl") < 100, 0.0)
      .when(col("glucosa_mgdl") < 126, 1.0)
      .otherwise(2.0))
val total = base.count()
println(s"[Q4] filas en ml_dataset = $total")
base.groupBy("clase").count().orderBy(desc("count")).show(false)

// muestra determinista (misma en clúster y en nodo único): cubetas de hash y orden
// explícito antes de limitar, para que el `limit` no dependa del orden de llegada
// de las particiones (sin ORDER BY el mismo código daba 0,4520 o 0,4530 según la corrida)
val conCubo = base.withColumn("cubo", pmod(abs(hash(col("id_examen"))), lit(1000)))
val train = conCubo.filter(col("cubo") < 75).orderBy("cubo", "id_examen").limit(10000).cache()   // ~7.5 %
val test  = conCubo.filter(col("cubo") >= 75 && col("cubo") < 82).orderBy("cubo", "id_examen").limit(1000).cache() // ~0.7 %

// estandarización con media y desvío del conjunto de entrenamiento
val feats = Seq("edad", "sexo_masculino", "creatinina_mgdl", "edad_medico", "dias_muestra_resultado")
val stats = train.select(feats.map(c => mean(col(c)).as(s"m_$c")) ++ feats.map(c => stddev_pop(col(c)).as(s"s_$c")): _*).head()
def z(c: String): Column = {
  val m = stats.getAs[Double](s"m_$c"); val s = stats.getAs[Double](s"s_$c")
  if (s == null || s == 0.0) lit(0.0) else ((col(c) - lit(m)) / lit(s))
}
val prep = (df: org.apache.spark.sql.DataFrame) =>
  df.withColumn("f1", z("edad")).withColumn("f2", z("sexo_masculino"))
    .withColumn("f3", z("creatinina_mgdl")).withColumn("f4", z("edad_medico"))
    .withColumn("f5", z("dias_muestra_resultado"))

val tr = prep(train).select(col("id_examen").as("id_tr"), col("clase_id").as("y_tr"), col("clase").as("clase_tr"),
                            col("f1"), col("f2"), col("f3"), col("f4"), col("f5")).cache()
val te = prep(test).select(col("id_examen").as("id_te"), col("clase_id").as("y_te"), col("clase").as("clase_te"),
                           col("f1"), col("f2"), col("f3"), col("f4"), col("f5")).cache()
println(s"[Q4] train=${tr.count()} test=${te.count()} dimensiones=${feats.length}")

val dist = te.crossJoin(tr)
  .withColumn("d",
    pow(te("f1") - tr("f1"), 2) + pow(te("f2") - tr("f2"), 2) + pow(te("f3") - tr("f3"), 2) +
    pow(te("f4") - tr("f4"), 2) + pow(te("f5") - tr("f5"), 2))
  .withColumn("rank", row_number().over(Window.partitionBy("id_te").orderBy("d", "y_tr")))
  .filter(col("rank") <= 9)
  .select("id_te", "y_te", "clase_te", "id_tr", "y_tr", "clase_tr", "d", "rank")
  .cache()
println(s"[Q4] pares test-vecino evaluados (k<=9): ${dist.count()}")

val accEval  = new MulticlassClassificationEvaluator().setLabelCol("y_te").setPredictionCol("pred")
  .setMetricName("accuracy")
val precEval = new MulticlassClassificationEvaluator().setLabelCol("y_te").setPredictionCol("pred")
  .setMetricName("weightedPrecision")
val recEval  = new MulticlassClassificationEvaluator().setLabelCol("y_te").setPredictionCol("pred")
  .setMetricName("weightedRecall")
val f1Eval   = new MulticlassClassificationEvaluator().setLabelCol("y_te").setPredictionCol("pred")
  .setMetricName("f1")

def votar(k: Int) = {
  val votos = dist.filter(col("rank") <= k).groupBy("id_te", "y_te", "y_tr").count()
  val ganador = votos
    .withColumn("pos", row_number().over(Window.partitionBy("id_te").orderBy(desc("count"), col("y_tr"))))
    .filter(col("pos") === 1)
    .select(col("id_te"), col("y_te"), col("y_tr").as("pred"))
  ganador.cache()
}

val curva = Seq(1, 3, 5, 7, 9).map { k =>
  val g = votar(k)
  val a = accEval.evaluate(g)
  println(s"[Q4][curva] k=$k accuracy=$a")
  (k, a)
}

val pred5 = votar(5)
val acc  = accEval.evaluate(pred5)
val prec = precEval.evaluate(pred5)
val rec  = recEval.evaluate(pred5)
val f1   = f1Eval.evaluate(pred5)
println(f"[Q4] KNN_clasificacion(k=5) accuracy=$acc%.4f precision=$prec%.4f recall=$rec%.4f f1=$f1%.4f")
val seg = (System.nanoTime() - t0) / 1e9
println(f"[Q4] TIEMPO_SEG=$seg%.2f entorno=$entorno")

println("[Q4] matriz de confusión (clase real, predicción, n):")
pred5.join(te.select("id_te", "clase_te"), Seq("id_te"))
  .withColumn("pred_clase", when(col("pred") === 0.0, "Normal").when(col("pred") === 1.0, "Prediabetes").otherwise("Diabetes"))
  .groupBy("clase_te", "pred_clase").count().orderBy("clase_te").show(false)

println("[Q4] ejemplo de 5 exámenes con sus vecinos:")
dist.filter(col("rank") <= 5).orderBy("id_te", "rank").show(10, false)

import spark.implicits._
val res = Seq(
  ("entorno", entorno), ("modelo", "KNN_clasificacion"), ("filas_total", total.toString),
  ("filas_train", tr.count().toString), ("filas_test", te.count().toString), ("k", "5"),
  ("accuracy", f"$acc%.6f"), ("precision", f"$prec%.6f"), ("recall", f"$rec%.6f"), ("f1", f"$f1%.6f"),
  ("tiempo_seg", f"$seg%.2f"),
  ("curva", curva.map { case (i, a) => s"$i:${"%.4f".format(a)}" }.mkString(","))
).toDF("metrica", "valor")
res.write.mode("overwrite").json(s"hdfs://master:9000/resultados/ml/q4_knn_$entorno")
println(s"[Q4] JSON escrito en hdfs://master:9000/resultados/ml/q4_knn_$entorno")
spark.stop()
sys.exit(0)

// =====================================================================
// Q3 [Clasificación] — Random Forest
// Pregunta: ¿a qué estadio de enfermedad renal crónica (5 clases CIE-10)
// corresponde un examen según la edad, el sexo, la glucosa, la creatinina y
// el servicio donde se atendió el paciente?
// Entrada : salud_erc.ml_dataset (base lógica creada por el ELT)
// Salida  : Accuracy, Precisión, Recall y F1 (ponderados) + matriz de confusión
//           + curva de pérdida de entrenamiento (error vs número de árboles)
// =====================================================================
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{VectorAssembler, StringIndexer}
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.Pipeline

val t0 = System.nanoTime()
val entorno = sys.env.getOrElse("ENTORNO", "cluster")
spark.sql("USE salud_erc")

val base = spark.table("salud_erc.ml_dataset")
  .join(spark.table("salud_erc.dim_geografia").select(col("ubigeo").as("id_geografia"), col("departamento")), Seq("id_geografia"), "left")
val total = base.count()
println(s"[Q3] filas en ml_dataset = $total")

val idxEtq  = new StringIndexer().setInputCol("estadio").setOutputCol("label").setHandleInvalid("skip")
val idxServ = new StringIndexer().setInputCol("id_servicio").setOutputCol("i_servicio").setHandleInvalid("keep")
val idxDep  = new StringIndexer().setInputCol("departamento").setOutputCol("i_departamento").setHandleInvalid("keep")
val cols = Array("edad", "sexo_masculino", "edad_medico", "glucosa_mgdl", "creatinina_mgdl",
                 "dias_muestra_resultado", "anio", "mes", "i_servicio", "i_departamento")
val asm = new VectorAssembler().setInputCols(cols).setOutputCol("features")
val prep = new Pipeline().setStages(Array(idxEtq, idxServ, idxDep, asm)).fit(base)
val datos = prep.transform(base).select("features", "label").cache()

val Array(train, test) = datos.randomSplit(Array(0.7, 0.3), seed = 11)
println(s"[Q3] train=${train.count()} test=${test.count()} features=${cols.length}")

val accEval = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("accuracy")
val precEval = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedPrecision")
val recEval  = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedRecall")
val f1Eval   = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("f1")

// curva de pérdida de entrenamiento: error de entrenamiento vs número de árboles
val curva = Seq(10, 20, 40, 60, 80, 100).map { nt =>
  val m = new RandomForestClassifier().setLabelCol("label").setFeaturesCol("features")
    .setNumTrees(nt).setMaxDepth(8).setMaxBins(64).setSeed(11).fit(train)
  val err = 1.0 - accEval.evaluate(m.transform(train))
  println(s"[Q3][curva] numTrees=$nt error_train=$err")
  (nt, err)
}

val rf = new RandomForestClassifier().setLabelCol("label").setFeaturesCol("features")
  .setNumTrees(100).setMaxDepth(8).setMaxBins(64).setSeed(11).fit(train)

val pred = rf.transform(test)
val acc  = accEval.evaluate(pred)
val prec = precEval.evaluate(pred)
val rec  = recEval.evaluate(pred)
val f1   = f1Eval.evaluate(pred)
println(f"[Q3] RF_clasificacion accuracy=$acc%.4f precision=$prec%.4f recall=$rec%.4f f1=$f1%.4f")
val seg = (System.nanoTime() - t0) / 1e9
println(f"[Q3] TIEMPO_SEG=$seg%.2f entorno=$entorno")

println("[Q3] matriz de confusión (label, prediction, n):")
pred.groupBy("label", "prediction").count().orderBy("label", "prediction").show(25, false)

println("[Q3] importancia de variables:")
rf.featureImportances.toArray.zip(cols).sortBy(-_._1).foreach { case (v, n) => println(f"  $n%-22s $v%.4f") }

import spark.implicits._
val res = Seq(
  ("entorno", entorno), ("modelo", "RF_clasificacion"), ("filas_total", total.toString),
  ("filas_train", train.count().toString), ("filas_test", test.count().toString),
  ("accuracy", f"$acc%.6f"), ("precision", f"$prec%.6f"), ("recall", f"$rec%.6f"), ("f1", f"$f1%.6f"),
  ("tiempo_seg", f"$seg%.2f"),
  ("curva", curva.map { case (i, e) => s"$i:${"%.4f".format(e)}" }.mkString(","))
).toDF("metrica", "valor")
res.write.mode("overwrite").json(s"hdfs://master:9000/resultados/ml/q3_rf_$entorno")
println(s"[Q3] JSON escrito en hdfs://master:9000/resultados/ml/q3_rf_$entorno")
spark.stop()
sys.exit(0)

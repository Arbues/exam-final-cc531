# Métricas por modelo y entorno

| Consulta | Modelo | Tipo | Entorno | Tiempo (s) | Métricas |
|---|---|---|---|---|---|
| Q1 | MLP | regresion | cluster | 57.48 | RMSE 3.250980 · MAE 2.381214 · R² 0.221405 |
| Q1 | MLP | regresion | nodo1 | 54.84 | RMSE 3.250623 · MAE 2.380917 · R² 0.221737 |
| Q2 | SVM | regresion | cluster | 44.79 | RMSE 3.210503 · MAE 1.259755 · R² -0.067080 |
| Q2 | SVM | regresion | nodo1 | 44.76 | RMSE 3.213016 · MAE 1.260228 · R² -0.067108 |
| Q3 | RandomForest | clasificacion | cluster | 332.01 | Acc 0.673702 · Prec 0.672543 · Rec 0.673702 · F1 0.660890 |
| Q3 | RandomForest | clasificacion | nodo1 | 314.50 | Acc 0.673702 · Prec 0.672543 · Rec 0.673702 · F1 0.660890 |
| Q4 | KNN | clasificacion | cluster | 59.62 | Acc 0.453000 · Prec 0.404029 · Rec 0.453000 · F1 0.403541 |
| Q4 | KNN | clasificacion | nodo1 | 57.42 | Acc 0.452000 · Prec 0.403993 · Rec 0.452000 · F1 0.403111 |

Generado por `code/tablas_metricas.py` a partir de `resultados/ml/*.json`.

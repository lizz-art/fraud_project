from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, when, current_timestamp, log1p, floor
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, FloatType, IntegerType
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import VectorAssembler

# 1. Инициализация Spark + Подключение к Cassandra
# 1. Инициализация Spark + Подключение к Cassandra
spark = SparkSession.builder \
    .appName("FraudDetector_FileStreaming") \
    .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1") \
    .config("spark.cassandra.connection.host", "cassandra") \
    .config("spark.cassandra.connection.port", "9042") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Загрузка обученной модели Random Forest
print("Загрузка ML-модели...")
model = RandomForestClassificationModel.load("/home/jovyan/work/data/best_fraud_model")

# 3. Создание схемы входящих данных
fields = [StructField("Time", DoubleType(), True)]
fields += [StructField(f"V{i}", DoubleType(), True) for i in range(1, 29)]
fields += [
    StructField("Amount", DoubleType(), True),
    StructField("Class", IntegerType(), True),
    StructField("transaction_id", StringType(), True)
]
schema = StructType(fields)

# 4. Чтение потока (Слушаем папку)
print("Слушаем новые транзакции...")
stream_df = spark.readStream \
    .format("csv") \
    .option("header", "true") \
    .option("maxFilesPerTrigger", 1) \
    .schema(schema) \
    .load("/home/jovyan/work/data/stream_input")

# 5. Предобработка на лету (повторяем шаги из ETL)
transformed_stream = stream_df \
    .withColumn("Hour", floor((col("Time") / 3600) % 24).cast("int")) \
    .withColumn("Amount_log", log1p(col("Amount")))

feature_cols = [f"V{i}" for i in range(1, 29)] + ["Hour", "Amount_log"]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
assembled_stream = assembler.transform(transformed_stream)

# 6. Предсказание фрода
predictions = model.transform(assembled_stream)

# 7. Применение бизнес-логики (Пороги)
extract_prob = udf(lambda x: float(x[1]), FloatType())

final_stream = predictions \
    .withColumn("fraud_prob", extract_prob(col("probability"))) \
    .withColumn(
        "risk_level",
        when(col("fraud_prob") >= 0.80, "DANGEROUS")     # Красный порог
        .when(col("fraud_prob") >= 0.40, "SUSPICIOUS")   # Желтый порог
        .otherwise("SAFE")                               # Зеленый порог
    ) \
    .withColumn("timestamp", current_timestamp()) \
    .select("transaction_id", "time", "amount", "fraud_prob", "risk_level", "timestamp")

# 8. Запись в Cassandra с выводом красивой отладки в консоль (Terminal 1)
print("🚀 Spark Streaming запущен! Жду появления файлов...")


def process_batch(batch_df, batch_id):
    # Считаем, сколько транзакций пришло в этом файле
    count = batch_df.count()

    print("===========================================")
    print(f"⚡ БАТЧ {batch_id} ПОЛУЧЕН! Транзакций: {count}")

    if count > 0:
        # Показываем первые 3 строки прямо в терминале
        print("👁️ Превью обработанных данных:")
        batch_df.select("transaction_id", "amount", "fraud_prob", "risk_level").show(3, truncate=False)

        # Сохраняем в Кассандру
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .mode("append") \
            .option("keyspace", "bank") \
            .option("table", "fraud_alerts") \
            .save()

        print("✅ Батч успешно записан в базу данных Cassandra!")
    else:
        print("Пустой батч, жду дальше...")
    print("===========================================\n")


# Запускаем конвейер
query = final_stream.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("append") \
    .option("checkpointLocation", "/home/jovyan/work/data/checkpoints") \
    .start()

query.awaitTermination()
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LANDING = "/Volumes/bcb_cambio/landing/arquivos"
CHECKPOINTS = f"{LANDING}/_checkpoints"


def carregar_bronze(spark: SparkSession, entidade: str) -> None:
    """Lê os JSON novos da landing com Auto Loader e grava na tabela Delta da Bronze."""
    (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{entidade}/schema")
        .load(f"{LANDING}/{entidade}")
        .withColumn("_ingerido_em", F.current_timestamp())
        .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/{entidade}/checkpoint")
        .trigger(availableNow=True)
        .toTable(f"bcb_cambio.bronze.{entidade}")
        .awaitTermination()
    )
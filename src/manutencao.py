from pyspark.sql import SparkSession

RETENCAO_HORAS = 168


def contar_arquivos(spark: SparkSession, tabela: str) -> int:
    """Retorna quantos arquivos de dados a versão atual da tabela Delta tem."""
    return spark.sql(f"DESCRIBE DETAIL {tabela}").first()["numFiles"]


def manter_tabela(spark: SparkSession, tabela: str) -> None:
    """Compacta arquivos pequenos (OPTIMIZE) e apaga os antigos fora da retenção (VACUUM)."""
    antes = contar_arquivos(spark, tabela)
    spark.sql(f"OPTIMIZE {tabela}")
    spark.sql(f"VACUUM {tabela} RETAIN {RETENCAO_HORAS} HOURS")
    print(f"{tabela}: {antes} -> {contar_arquivos(spark, tabela)} arquivos")
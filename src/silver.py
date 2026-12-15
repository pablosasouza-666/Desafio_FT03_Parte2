from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def tratar_cotacoes(bronze: DataFrame) -> DataFrame:
    """Tipa as colunas, renomeia para snake_case e extrai a moeda do nome do arquivo."""
    return bronze.select(
        F.regexp_extract("_arquivo_origem", r"/([A-Z]{3})_\d+\.json$", 1).alias("moeda"),
        F.to_timestamp("dataHoraCotacao").alias("data_hora_cotacao"),
        F.col("tipoBoletim").alias("tipo_boletim"),
        F.col("cotacaoCompra").cast("decimal(18,8)").alias("cotacao_compra"),
        F.col("cotacaoVenda").cast("decimal(18,8)").alias("cotacao_venda"),
        F.col("paridadeCompra").cast("decimal(18,8)").alias("paridade_compra"),
        F.col("paridadeVenda").cast("decimal(18,8)").alias("paridade_venda"),
        F.col("_ingerido_em"),
        F.col("_arquivo_origem"),
    )
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

CHAVE_COTACOES = ["moeda", "data_hora_cotacao", "tipo_boletim"]
CHAVE_MOEDAS = ["moeda"]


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


def tratar_moedas(bronze: DataFrame) -> DataFrame:
    """Renomeia o cadastro de moedas para snake_case."""
    return bronze.select(
        F.col("simbolo").alias("moeda"),
        F.col("nomeFormatado").alias("nome_moeda"),
        F.col("tipoMoeda").alias("tipo_moeda"),
        F.col("_ingerido_em"),
        F.col("_arquivo_origem"),
    )


def filtrar_invalidos(df: DataFrame) -> DataFrame:
    """Descarta linhas sem chave de negócio ou com cotação ausente ou não positiva."""
    return df.filter(
        (F.col("moeda") != "")
        & F.col("data_hora_cotacao").isNotNull()
        & F.col("tipo_boletim").isNotNull()
        & (F.col("cotacao_compra") > 0)
        & (F.col("cotacao_venda") > 0)
    )


def remover_duplicados(df: DataFrame, chave: list[str]) -> DataFrame:
    """Mantém uma linha por chave de negócio: a ingerida mais recentemente."""
    janela = Window.partitionBy(*chave).orderBy(
        F.col("_ingerido_em").desc(), F.col("_arquivo_origem").desc()
    )
    return (
        df.withColumn("_ordem", F.row_number().over(janela))
        .filter(F.col("_ordem") == 1)
        .drop("_ordem")
    )


def gravar_com_merge(spark: SparkSession, df: DataFrame, tabela: str, chave: list[str]) -> None:
    """Upsert: atualiza as linhas existentes pela chave de negócio e insere as novas."""
    if not spark.catalog.tableExists(tabela):
        df.write.saveAsTable(tabela)
        return

    condicao = " AND ".join(f"destino.{coluna} = origem.{coluna}" for coluna in chave)
    (
        DeltaTable.forName(spark, tabela).alias("destino")
        .merge(df.alias("origem"), condicao)
        .whenMatchedUpdateAll(condition="origem._ingerido_em > destino._ingerido_em")
        .whenNotMatchedInsertAll()
        .execute()
    )
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def gravar_gold(df: DataFrame, tabela: str) -> None:
    """Recria a tabela da Gold com o resultado mais recente."""
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela)


def construir_dim_moeda(silver_moedas: DataFrame) -> DataFrame:
    """Dimensão de moedas: uma linha por moeda, sem colunas técnicas."""
    return silver_moedas.select("moeda", "nome_moeda", "tipo_moeda")


def construir_dim_data(silver_cotacoes: DataFrame) -> DataFrame:
    """Calendário com um dia por linha, do primeiro ao último dia com cotação."""
    limites = silver_cotacoes.select(
        F.min(F.to_date("data_hora_cotacao")).alias("inicio"),
        F.max(F.to_date("data_hora_cotacao")).alias("fim"),
    )
    return (
        limites.select(F.explode(F.sequence("inicio", "fim")).alias("data"))
        .select(
            "data",
            F.year("data").alias("ano"),
            F.month("data").alias("mes"),
            F.quarter("data").alias("trimestre"),
            F.date_format("data", "yyyy-MM").alias("ano_mes"),
            F.dayofweek("data").alias("dia_semana"),
            F.dayofweek("data").isin(1, 7).alias("fim_de_semana"),
        )
    )


def construir_fato_cotacao_diaria(silver_cotacoes: DataFrame) -> DataFrame:
    """Uma linha por moeda e dia: último fechamento, spread, boletins e variação diária."""
    cotacoes = silver_cotacoes.withColumn("data", F.to_date("data_hora_cotacao"))

    boletins_por_dia = cotacoes.groupBy("moeda", "data").agg(F.count("*").alias("qtd_boletins"))

    ultimo_fechamento = Window.partitionBy("moeda", "data").orderBy(F.col("data_hora_cotacao").desc())
    fechamentos = (
        cotacoes.filter(F.col("tipo_boletim") == "Fechamento")
        .withColumn("_ordem", F.row_number().over(ultimo_fechamento))
        .filter(F.col("_ordem") == 1)
        .select(
            "moeda",
            "data",
            F.col("cotacao_compra").alias("fechamento_compra"),
            F.col("cotacao_venda").alias("fechamento_venda"),
        )
    )

    dia_anterior = Window.partitionBy("moeda").orderBy("data")
    return (
        fechamentos.join(boletins_por_dia, ["moeda", "data"])
        .withColumn("spread", F.col("fechamento_venda") - F.col("fechamento_compra"))
        .withColumn("spread_pct", F.round(F.col("spread") / F.col("fechamento_venda") * 100, 6))
        .withColumn("fechamento_anterior", F.lag("fechamento_venda").over(dia_anterior))
        .withColumn(
            "variacao_diaria_pct",
            F.round((F.col("fechamento_venda") / F.col("fechamento_anterior") - 1) * 100, 4),
        )
        .drop("fechamento_anterior")
    )


def construir_agg_moeda_mensal(fato: DataFrame) -> DataFrame:
    """Uma linha por moeda e mês: fechamento, variação mensal, volatilidade e spread médio."""
    mensal = (
        fato.withColumn("ano_mes", F.date_format("data", "yyyy-MM"))
        .groupBy("moeda", "ano_mes")
        .agg(
            F.max_by("fechamento_venda", "data").alias("fechamento_mes"),
            F.round(F.stddev("variacao_diaria_pct"), 4).alias("volatilidade_pct"),
            F.round(F.avg("spread"), 6).alias("spread_medio"),
            F.round(F.avg("spread_pct"), 6).alias("spread_medio_pct"),
            F.count("*").alias("dias_com_cotacao"),
        )
    )
    mes_anterior = Window.partitionBy("moeda").orderBy("ano_mes")
    return mensal.withColumn(
        "variacao_mensal_pct",
        F.round((F.col("fechamento_mes") / F.lag("fechamento_mes").over(mes_anterior) - 1) * 100, 4),
    )


def construir_ranking_moeda_anual(fato: DataFrame) -> DataFrame:
    """Uma linha por moeda e ano: variação no ano e posição no ranking de valorização."""
    anual = (
        fato.withColumn("ano", F.year("data"))
        .groupBy("moeda", "ano")
        .agg(
            F.min_by("fechamento_venda", "data").alias("primeiro_fechamento"),
            F.max_by("fechamento_venda", "data").alias("ultimo_fechamento"),
        )
        .withColumn(
            "variacao_ano_pct",
            F.round((F.col("ultimo_fechamento") / F.col("primeiro_fechamento") - 1) * 100, 4),
        )
    )
    por_ano = Window.partitionBy("ano").orderBy(F.col("variacao_ano_pct").desc())
    return anual.withColumn("posicao", F.rank().over(por_ano))
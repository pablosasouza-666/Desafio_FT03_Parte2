from pyspark.sql import SparkSession

DOCUMENTACAO = {
    "dim_moeda": (
        "Dimensão de moedas da API PTAX do Banco Central. Uma linha por moeda.",
        {
            "moeda": "Código ISO da moeda, por exemplo USD ou EUR.",
            "nome_moeda": "Nome da moeda em português.",
            "tipo_moeda": "Tipo de paridade com o dólar: A = unidades da moeda por 1 USD; B = USD por 1 unidade da moeda.",
        },
    ),
    "dim_data": (
        "Calendário com um dia por linha, do primeiro ao último dia com cotação, incluindo fins de semana e feriados.",
        {
            "data": "Data do calendário.",
            "ano_mes": "Ano e mês no formato AAAA-MM.",
            "dia_semana": "Dia da semana: 1 = domingo, 7 = sábado.",
            "fim_de_semana": "Verdadeiro se a data cai no sábado ou no domingo.",
        },
    ),
    "fato_cotacao_diaria": (
        "Cotação diária de cada moeda em reais, pelo último boletim de fechamento PTAX do dia. Uma linha por moeda e dia útil.",
        {
            "fechamento_compra": "Cotação de compra em reais no último fechamento do dia.",
            "fechamento_venda": "Cotação de venda em reais no último fechamento do dia.",
            "spread": "Diferença entre venda e compra no fechamento, em reais.",
            "spread_pct": "Spread em percentual da cotação de venda.",
            "variacao_diaria_pct": "Variação percentual do fechamento de venda em relação ao dia útil anterior.",
            "qtd_boletins": "Quantidade de boletins publicados no dia. O normal é 5; dias de meio expediente têm menos.",
            "moeda": "Código ISO da moeda. Liga com a dim_moeda.",
            "data": "Dia da cotação. Liga com a dim_data.",
        },
    ),
    "agg_moeda_mensal": (
        "Resumo mensal por moeda: fechamento do mês, variação mensal, volatilidade e spread médio.",
        {
            "fechamento_mes": "Cotação de venda no último dia útil do mês.",
            "variacao_mensal_pct": "Variação percentual do fechamento do mês em relação ao mês anterior.",
            "volatilidade_pct": "Desvio padrão das variações diárias do mês. Quanto maior, mais a moeda oscilou.",
            "spread_medio_pct": "Média do spread percentual no mês.",
        },
    ),
    "ranking_moeda_anual": (
        "Ranking anual de valorização das moedas frente ao real. O ano corrente vai até o último dia com cotação.",
        {
            "variacao_ano_pct": "Variação percentual entre o primeiro e o último fechamento do ano.",
            "posicao": "Posição no ranking do ano: 1 = moeda que mais se valorizou frente ao real.",
        },
    ),
}


def documentar_tabelas(spark: SparkSession, schema: str) -> None:
    """Grava no Unity Catalog a descrição de cada tabela e coluna da Gold."""
    for tabela, (descricao, colunas) in DOCUMENTACAO.items():
        nome = f"{schema}.{tabela}"
        spark.sql(f"COMMENT ON TABLE {nome} IS '{descricao}'")
        for coluna, comentario in colunas.items():
            spark.sql(f"ALTER TABLE {nome} ALTER COLUMN {coluna} COMMENT '{comentario}'")
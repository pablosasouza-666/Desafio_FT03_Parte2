import time
from datetime import date

import requests

URL_BASE = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata"
STATUS_RETENTAVEIS = {429, 500, 502, 503, 504}


def _get(url: str, params: dict, tentativas: int = 5) -> dict:
    """Faz um GET com retry e espera exponencial; devolve o JSON da resposta."""
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = requests.get(url, params=params, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            resposta = None

        if resposta is not None:
            if resposta.status_code == 200:
                return resposta.json()
            if resposta.status_code not in STATUS_RETENTAVEIS:
                raise RuntimeError(f"Erro definitivo {resposta.status_code}: {url}")

        espera = 2 ** tentativa
        print(f"Tentativa {tentativa} falhou, aguardando {espera}s")
        time.sleep(espera)

    raise RuntimeError(f"Falha após {tentativas} tentativas: {url}")


def buscar_moedas() -> list[dict]:
    """Retorna a lista de moedas disponíveis na API PTAX."""
    return _get(f"{URL_BASE}/Moedas", {"$format": "json"})["value"]


def buscar_cotacoes(moeda: str, data_inicio: date, data_fim: date, tamanho_pagina: int = 1000) -> list[dict]:
    """Retorna os boletins de cotação de uma moeda no período, página a página."""
    url = f"{URL_BASE}/CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
    registros = []
    pular = 0
    while True:
        params = {
            "@moeda": f"'{moeda}'",
            "@dataInicial": f"'{data_inicio:%m-%d-%Y}'",
            "@dataFinalCotacao": f"'{data_fim:%m-%d-%Y}'",
            "$format": "json",
            "$orderby": "dataHoraCotacao",
            "$top": tamanho_pagina,
            "$skip": pular,
        }
        pagina = _get(url, params)["value"]
        registros.extend(pagina)
        if len(pagina) < tamanho_pagina:
            break
        pular += tamanho_pagina
    return registros
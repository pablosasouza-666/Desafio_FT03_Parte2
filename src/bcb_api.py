import requests

URL_BASE = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata"


def buscar_moedas() -> list[dict]:
    """Retorna a lista de moedas disponíveis na API PTAX."""
    resposta = requests.get(f"{URL_BASE}/Moedas", params={"$format": "json"}, timeout=30)
    resposta.raise_for_status()
    return resposta.json()["value"]


def buscar_cotacoes(moeda: str, data_inicio: str, data_fim: str) -> list[dict]:
    """Retorna os boletins de cotação de uma moeda no período (datas em MM-DD-AAAA)."""
    url = f"{URL_BASE}/CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
    params = {
        "@moeda": f"'{moeda}'",
        "@dataInicial": f"'{data_inicio}'",
        "@dataFinalCotacao": f"'{data_fim}'",
        "$format": "json",
    }
    resposta = requests.get(url, params=params, timeout=30)
    resposta.raise_for_status()
    return resposta.json()["value"]
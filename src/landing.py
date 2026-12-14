import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

VOLUME = Path("/Volumes/bcb_cambio/landing/arquivos")
FUSO = ZoneInfo("America/Sao_Paulo")


def salvar_json(dados: list[dict], entidade: str, nome: str) -> Path:
    """Salva os dados brutos em JSON na landing, em pastas pela data da extração."""
    agora = datetime.now(FUSO)
    pasta = VOLUME / entidade / f"ano={agora:%Y}" / f"mes={agora:%m}" / f"dia={agora:%d}"
    pasta.mkdir(parents=True, exist_ok=True)
    caminho = pasta / f"{nome}_{agora:%H%M%S}.json"
    caminho.write_text(json.dumps(dados, ensure_ascii=False))
    return caminho
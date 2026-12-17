import gzip
import shutil
import urllib.request
from pathlib import Path

# ---------------- Configuração ----------------
MES = "2019-01"
BASE_URL = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download"
PASTA = Path("dados/bruto")
ARQUIVOS = {
    f"corridas_{MES}.csv": f"{BASE_URL}/yellow/yellow_tripdata_{MES}.csv.gz",
    "zonas.csv": f"{BASE_URL}/misc/taxi_zone_lookup.csv",
}


def baixar(url: str, destino: Path) -> None:
    if destino.exists():
        print(f"Já existe: {destino}")
        return

    print(f"Baixando {url}")
    provisorio = destino.with_suffix(".parcial")
    with urllib.request.urlopen(url) as resposta:
        origem = gzip.open(resposta) if url.endswith(".gz") else resposta
        with open(provisorio, "wb") as saida:
            shutil.copyfileobj(origem, saida)
    provisorio.rename(destino)
    print(f"Salvo em {destino} ({destino.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    PASTA.mkdir(parents=True, exist_ok=True)
    for nome, url in ARQUIVOS.items():
        baixar(url, PASTA / nome)

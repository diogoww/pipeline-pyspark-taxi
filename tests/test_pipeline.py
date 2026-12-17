import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))
import pipeline as p

CABECALHO = (
    "VendorID,tpep_pickup_datetime,tpep_dropoff_datetime,passenger_count,trip_distance,"
    "RatecodeID,store_and_fwd_flag,PULocationID,DOLocationID,payment_type,fare_amount,extra,"
    "mta_tax,tip_amount,tolls_amount,improvement_surcharge,total_amount,congestion_surcharge"
)


@pytest.fixture(scope="session")
def spark():
    sessao = p.criar_spark()
    yield sessao
    sessao.stop()


def linha(inicio="2019-01-10 10:00:00", fim="2019-01-10 10:30:00", passageiros=1,
          distancia=2.5, origem=1, pagamento=1, total="12.30"):
    return (f"1,{inicio},{fim},{passageiros},{distancia},1,N,{origem},2,{pagamento},"
            f"10,0.5,0.5,1,0,0.3,{total},")


def processar(spark, pasta, *linhas):
    """Passa um CSV pequeno pelas etapas reais do pipeline."""
    arquivo = pasta / "corridas.csv"
    arquivo.write_text("\n".join([CABECALHO, *linhas]))
    zonas = spark.createDataFrame(
        [(1, "Queens", " Astoria ", "x"), (2, "Bronx", "Belmont", "x")], p.SCHEMA_ZONAS
    )
    corridas = p.padronizar(p.ler_corridas(spark, str(arquivo)))
    return p.validar(p.adicionar_zonas(corridas, zonas)).cache().collect()


def test_padroniza_linha_valida(spark, tmp_path):
    [r] = processar(spark, tmp_path, linha(passageiros=0))
    assert r["motivos"] == []
    assert r["duracao_min"] == 30
    assert r["forma_pagamento"] == "cartao"
    assert r["zona_origem"] == "Astoria"
    assert r["qtd_passageiros"] is None
    assert str(r["valor_total"]) == "12.30"


@pytest.mark.parametrize(
    "campos, motivo",
    [
        ({"inicio": "2019-02-01 10:00:00", "fim": "2019-02-01 10:30:00"}, "fora_do_mes"),
        ({"fim": "2019-01-10 09:00:00"}, "duracao_invalida"),
        ({"distancia": 0}, "distancia_invalida"),
        ({"total": "-5.00"}, "valor_invalido"),
        ({"total": ""}, "valor_invalido"),
        ({"pagamento": 99}, "pagamento_desconhecido"),
        ({"origem": 999}, "zona_inexistente"),
        ({"distancia": "abc"}, "linha_corrompida"),
    ],
)
def test_rejeita_com_motivo(spark, tmp_path, campos, motivo):
    [r] = processar(spark, tmp_path, linha(**campos))
    assert motivo in r["motivos"]


def test_estorno_rejeita_as_duas_linhas(spark, tmp_path):
    resultado = processar(spark, tmp_path, linha(total="8.80"), linha(total="-8.80", pagamento=4))
    assert sorted(r["motivos"] for r in resultado) == [["estornada"], ["valor_invalido"]]


def test_duplicada_mantem_uma(spark, tmp_path):
    resultado = processar(spark, tmp_path, linha(), linha())
    assert sorted(r["motivos"] for r in resultado) == [[], ["duplicada"]]


def test_cabecalho_diferente_interrompe(spark, tmp_path):
    arquivo = tmp_path / "errado.csv"
    arquivo.write_text(CABECALHO.replace("VendorID", "Outra") + "\n" + linha())
    with pytest.raises(Exception, match="(?i)header"):
        p.ler_corridas(spark, str(arquivo)).collect()


def test_conferir_barra_rejeicao_alta():
    with pytest.raises(RuntimeError, match="rejeição"):
        p.conferir({"lidas": 100, "validas": 90, "rejeitadas": 10, "taxa_rejeicao": 0.10})

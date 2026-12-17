# Pipeline PySpark: corridas de táxi de Nova York

Mini pipeline de engenharia de dados que lê um CSV público de **687 MB e 7,6 milhões de linhas**, padroniza, valida com regras de negócio e grava o resultado em Parquet particionado.

```mermaid
flowchart LR
    A[CSV bruto] --> B[1. Ler com schema explícito]
    B --> C[2. Padronizar]
    Z[CSV de zonas] --> C
    C --> D[3. Validar]
    D -->|sem falhas| E[(Parquet por dia)]
    D -->|com falhas| F[(Rejeitadas + motivos)]
    E --> G[Relatório de qualidade]
    F --> G
```

## Resultado

| Métrica | Valor |
|---|---:|
| Linhas lidas | 7.667.792 |
| Válidas | 7.581.164 |
| Rejeitadas | 86.628 (1,13%) |
| Tamanho | 687 MB em CSV, cerca de 153 MB em Parquet |

| Motivo da rejeição | Linhas |
|---|---:|
| `distancia_invalida` | 54.775 |
| `duracao_invalida` | 26.239 |
| `valor_invalido` | 8.568 |
| `estornada` | 6.804 |
| `fora_do_mes` | 537 |
| `duplicada` | 2 |

A soma dos motivos passa do total de rejeitadas porque uma linha pode falhar em mais de uma regra.

## Estrutura

```
├── baixar_dados.py         # baixa os CSVs públicos
├── pipeline.py             # ler → padronizar → validar → gravar
├── consultar.py            # consultas SQL sobre o resultado
├── tests/test_pipeline.py  # testes das regras
└── requirements.txt
```

## Como executar

Requisitos: **Java 17 ou 21**, **Python 3.11 ou superior**, 8 GB de RAM e 2 GB livres em disco.

### 1. Preparar o ambiente

O Spark roda sobre a máquina virtual Java, por isso o Java é necessário mesmo programando em Python.

No Windows, use o **WSL** (Linux dentro do Windows). O Spark direto no Windows exige arquivos extras do Hadoop (`winutils.exe`) para gravar dados. No PowerShell, como administrador:

```powershell
wsl --install -d Ubuntu-24.04
```

Reinicie se for solicitado, abra o Ubuntu e instale as dependências:

```bash
sudo apt update
sudo apt install -y openjdk-21-jdk python3-venv git
java -version
```

### 2. Clonar e instalar

```bash
cd ~
git clone https://github.com/SEU_USUARIO/pipeline-pyspark-taxi.git
cd pipeline-pyspark-taxi
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

> No WSL, mantenha o projeto em `~`, e não em `/mnt/c`, onde o acesso a disco é bem mais lento.

### 3. Rodar

```bash
python baixar_dados.py    # baixa os dados
python -m pytest -q       # testa as regras com dados pequenos
python pipeline.py        # processa o mês inteiro
python consultar.py       # consulta o resultado
```

O pipeline levou cerca de 2 minutos em uma máquina de 2 núcleos e 8 GB de RAM. Enquanto ele roda, abra <http://localhost:4040> para ver a **Spark UI**, com cada etapa do processamento.

---

## Conceitos antes do código

**Por que Spark e não pandas?** O pandas normalmente carrega tudo na memória e usa um núcleo. O Spark divide os dados em **partições** e as processa em paralelo, em vários núcleos ou em várias máquinas. Aqui ele roda em uma máquina só (`local[*]` = todos os núcleos), mas a lógica é a mesma de um cluster.

**Driver e executors.** O *driver* executa seu script e planeja o trabalho. Os *executors* processam as partições. No modo local, tudo fica no mesmo processo, então a memória é definida em `spark.driver.memory`.

**Lazy evaluation.** O Spark não executa cada linha na hora:

- **Transformações** (`select`, `where`, `join`, `withColumn`) só montam um plano.
- **Ações** (`count`, `show`, `collect`, `write`) disparam a execução.

Com o plano completo em mãos, ele consegue otimizar, por exemplo lendo só as colunas necessárias.

**Shuffle.** É a movimentação de dados entre partições, necessária quando linhas com a mesma chave precisam se encontrar (`groupBy`, `join`, janelas). Costuma ser a parte mais cara de um job.

---

## Passo a passo do código

Todo o código abaixo está em [`pipeline.py`](pipeline.py).

### Passo 0: criar a sessão

```python
SparkSession.builder.appName("pipeline-taxi")
    .master("local[*]")
    .config("spark.driver.memory", MEMORIA)
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
```

A `SparkSession` é a porta de entrada do Spark. O fuso fixo evita que o resultado mude conforme a máquina: sem ele, horários são interpretados no fuso local e podem até cair em horário de verão.

### Passo 1: ler

```python
spark.read.schema(SCHEMA_CORRIDAS)
    .option("header", True)
    .option("enforceSchema", False)
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "linha_corrompida")
    .csv(caminho)
```

- **Schema explícito em vez de `inferSchema`.** Inferir obriga o Spark a ler o arquivo uma vez a mais, e o tipo pode mudar de um mês para outro.
- **`enforceSchema=False`.** Por padrão, o Spark associa as colunas pela posição e ignora os nomes. Com essa opção, ele para se o cabeçalho for diferente do esperado.
- **`PERMISSIVE` + `linha_corrompida`.** Uma linha ilegível não derruba o job. Seu texto original é guardado para análise.
- **`DECIMAL` para dinheiro.** `DOUBLE` é aproximado e acumula erro de centavos em somas.

O download descompacta o `.gz` de propósito. Um gzip não pode ser dividido, então o Spark leria tudo em **1 partição**. O CSV aberto vira **6 partições**, processadas em paralelo.

### Passo 2: padronizar

| Antes | Depois | Motivo |
|---|---|---|
| `tpep_pickup_datetime` | `inicio_corrida` | nomes claros e consistentes |
| `payment_type = 1` | `forma_pagamento = "cartao"` | código traduzido |
| `passenger_count = 0` | `qtd_passageiros = NULL` | zero aqui significa "não informado" |
| `PULocationID = 132` | `zona_origem = "JFK Airport"` | enriquecido com a tabela de zonas |
| não existia | `duracao_min`, `data_corrida` | colunas derivadas |

A tabela de zonas entra com um **broadcast join**:

```python
corridas.join(F.broadcast(zona), "id_zona_origem", "left")
```

São milhões de corridas contra 265 zonas. Em vez de movimentar as corridas, o Spark copia a tabela pequena para todos os executors e evita um shuffle. O `left` mantém corridas com zona inexistente, para que sejam rejeitadas com motivo em vez de sumirem.

### Passo 3: validar

Cada regra é uma condição SQL que a linha boa precisa cumprir:

```python
REGRAS = {
    "duracao_invalida": "duracao_min > 0 AND duracao_min <= 720",
    "valor_invalido": "valor_total > 0 AND valor_total <= 1000",
    ...
}
```

O resultado é a coluna `motivos`, com a lista das regras descumpridas. Para criar uma regra, basta acrescentar uma linha ao dicionário.

**Cuidado com nulos.** Em SQL, `NULL > 0` não é falso, é `NULL`. Sem tratamento, um valor nulo passaria pela validação. O `coalesce(condicao, False)` trata esse caso como falha.

**Estornos não são duplicatas.** Na análise inicial, 6.843 pares tinham o mesmo fornecedor, horários e zonas. Parecia duplicidade, mas 6.804 eram assim:

| inicio_corrida | forma_pagamento | valor_total |
|---|---|---:|
| 2019-01-01 00:10:25 | dinheiro | 5,30 |
| 2019-01-01 00:10:25 | contestada | -5,30 |

É uma cobrança e seu cancelamento. Um `dropDuplicates` pela chave poderia manter a corrida cancelada e inflar o faturamento. A solução foi uma **window function**, que olha as outras linhas da mesma corrida sem agrupar:

```python
F.min("valor_total").over(Window.partitionBy(*CHAVE))
```

Se o menor valor é exatamente o negativo do valor da linha, a corrida foi estornada.

### Passo 4: gravar

```python
validas.repartition("data_corrida")
    .write.mode("overwrite")
    .partitionBy("data_corrida")
    .parquet(SAIDA_VALIDAS)
```

- **Parquet** é colunar, comprimido e guarda o schema. A consulta lê só as colunas de que precisa.
- **`partitionBy`** cria uma pasta por dia. Um filtro por data ignora as demais pastas (**partition pruning**). O `consultar.py` mostra isso no plano, em `PartitionFilters`.
- **`repartition`** antes de gravar gera um arquivo por dia. Sem ele, cada tarefa poderia gravar um pedaço de cada dia, criando muitos arquivos pequenos.
- **`overwrite`** torna o pipeline **idempotente**: rodar duas vezes dá o mesmo resultado, sem duplicar dados. Ele substitui a saída inteira, então esta versão guarda um mês por vez.

`repartition` e `partitionBy` são diferentes: o primeiro organiza os dados na memória, o segundo organiza as pastas no disco.

### Passo 5: conferir

O relatório conta o que foi gravado de fato, e o pipeline termina com erro se:

- nenhuma linha foi lida;
- `lidas ≠ válidas + rejeitadas`;
- mais de 5% das linhas foram rejeitadas.

É melhor falhar do que entregar dados errados sem avisar.

**Por que `cache()`?** O resultado da validação é usado três vezes: contagem, válidas e rejeitadas. Sem cache, o Spark releria e reprocessaria o CSV em cada uma.

---

## Decisões e limitações

- Os limites (12 horas, 200 milhas, US$ 1.000) foram escolhidos após explorar os dados. Em um projeto real, seriam validados com a área de negócio.
- Tratar pares de valores opostos como estorno é uma interpretação dos dados, não uma regra documentada pela fonte.
- Duplicada é a linha com mesma chave, distância e valor total.
- As zonas 264 e 265 são "Unknown" na tabela oficial e foram mantidas como válidas.
- Processa um mês por execução, em uma única máquina.

## Problemas comuns

| Erro | Solução |
|---|---|
| `JAVA_GATEWAY_EXITED` | Java ausente ou incompatível. Confira com `java -version` |
| `Java heap space` | Feche outros programas ou ajuste `MEMORIA` em `pipeline.py` |
| `PATH_NOT_FOUND` | Execute `python baixar_dados.py` antes |
| `HADOOP_HOME and hadoop.home.dir are unset` | Está rodando direto no Windows. Use o WSL |

## Fonte dos dados

[NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), em CSV pelo espelho [DataTalksClub/nyc-tlc-data](https://github.com/DataTalksClub/nyc-tlc-data).

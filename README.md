# start_to_end_pyspark

Pipeline em PySpark com Airflow que busca cotações diárias na API da [Alpha Vantage](https://www.alphavantage.co/) e grava em camadas raw → staging → intermediate → marts.

Carga incremental: só processa o que é novo ou o que deu erro em execução anterior. Dado já validado não é reprocessado nem regravado. Registro inválido vai para quarentena com o motivo.

---

## Como rodar

Pré-requisito: Docker Desktop.

```powershell
# 1. Configurar a chave da API
copy .env.example .env      # e coloque sua chave em ALPHAVANTAGE_API_KEY

# 2. Subir o Airflow (a primeira vez demora, pois constrói a imagem)
docker compose up -d --build

# 3. Abrir http://localhost:8080 e ligar a DAG "cotacoes_alpha_vantage"
```

Rodar sem Airflow, direto no container:

```powershell
docker compose run --rm airflow python -m pipeline.main --etapa tudo
docker compose run --rm airflow python -m pipeline.main --etapa marts --run-id 20260101T220000
```

Rodar os testes (não chamam a API):

```powershell
docker compose run --rm airflow bash -c "cd /opt/projeto && python -m pytest tests -v"
```

Os dados ficam na pasta `data/` do projeto (montada no container).

---

## Estrutura

```
dags/dag_cotacoes_alpha_vantage.py   DAG: raw >> staging >> intermediate >> marts
src/pipeline/
  config.py        variáveis de ambiente e caminhos das tabelas
  spark.py         SparkSession, leitura e escrita
  schemas.py       schema fixo de todas as tabelas
  raw.py           chamada da API e gravação do JSON
  staging.py       JSON -> tabela tipada
  validacao.py     regras de qualidade
  intermediate.py  lógica incremental + validação + quarentena + controle
  marts.py         tabelas finais (diária e mensal)
  main.py          linha de comando (usada pelo Airflow)
  mostrar_tabelas.py  amostra de cada tabela
tests/             testes de validação e do incremental
  demo_quarentena.py  cenário com erro para ver quarentena e controle
Dockerfile         Airflow + Java 17 + PySpark
docker-compose.yml
```

---

## Camadas e tabelas

| Camada | Tabela | Partição | O que tem |
|---|---|---|---|
| raw | `data/raw/alpha_vantage/run_id=X/SYMBOL.json` | run_id | Resposta da API como veio. Nunca é alterada. |
| staging | `stg_cotacoes_diarias` | run_id | Uma linha por symbol/dia, já tipada. Valor que não converte vira null. |
| intermediate | `int_cotacoes_validadas` | symbol, data_pregao | Só registros aprovados na validação. |
| intermediate | `int_quarentena` | run_id | Registros reprovados e a lista de erros. |
| controle | `controle_processamento` | run_id | Status OK/ERRO de cada symbol/dia em cada execução. |
| marts | `mart_cotacoes_diarias` | symbol, data_pregao | Retorno diário %, amplitude %, médias móveis 5 e 20. |
| marts | `mart_resumo_mensal` | symbol, ano_mes | Abertura, fechamento, máxima, mínima, volume e variação do mês. |

Todas as tabelas (menos o raw) são parquet.

---

## Lógica incremental

Base: `spark.sql.sources.partitionOverwriteMode = dynamic`. O `overwrite` só substitui as partições presentes no DataFrame gravado.

No intermediate:

1. Lê a staging desta execução.
2. Lê o controle e pega o **último status** de cada symbol/dia.
3. Remove da staging tudo que já está **OK** (`left_anti join`). Sobra:
   - dias novos;
   - dias que deram ERRO em alguma execução anterior.
4. Aplica as regras de validação nos que sobraram.
5. Grava:
   - válidos em `int_cotacoes_validadas`, sobrescrevendo **só** as partições `symbol/data_pregao` deles;
   - inválidos em `int_quarentena`;
   - status de todos no `controle_processamento`.

O cenário de erro seguido de correção está coberto em `tests/test_incremental.py`.

Nos marts, só os symbols com dia OK na execução são recalculados, a partir do menor dia afetado (retorno e média móvel dependem dos dias anteriores). No mensal, só os meses afetados são regravados.

Reexecutar o mesmo `run_id` dá o mesmo resultado. No Airflow, task com falha pode ser refeita com *Clear* sem refazer as anteriores.

---

## Regras de validação

Ficam em `src/pipeline/validacao.py`. Para criar uma nova, é só adicionar no dicionário.

| Regra | Quando falha |
|---|---|
| symbol_vazio | symbol nulo ou vazio |
| data_invalida | data não converte |
| data_futura | data maior que hoje |
| preco_nulo | algum preço nulo ou não numérico |
| preco_nao_positivo | algum preço ≤ 0 |
| maxima_menor_que_minima | máxima < mínima |
| abertura_fora_da_faixa | abertura fora de [mínima, máxima] |
| fechamento_fora_da_faixa | fechamento fora de [mínima, máxima] |
| volume_invalido | volume nulo ou negativo |
| registro_duplicado | mesmo symbol/dia mais de uma vez |

---

## Consultar os dados

Amostra de todas as tabelas:

```powershell
docker compose run --rm airflow python -m pipeline.mostrar_tabelas --linhas 5
```

Ou direto no Spark:

```python
from pipeline.spark import criar_spark
spark = criar_spark()

spark.read.parquet("/opt/projeto/data/marts/mart_cotacoes_diarias").orderBy("symbol", "data_pregao").show()
spark.read.parquet("/opt/projeto/data/intermediate/int_quarentena").show(truncate=False)
spark.read.parquet("/opt/projeto/data/controle/controle_processamento").filter("status = 'ERRO'").show()
```

---

## Amostra dos dados

Saída de `pipeline.mostrar_tabelas` após a carga de 16/11/2026 (IBM, AAPL, MSFT; 100 pregões cada).

### raw — `raw/alpha_vantage/run_id=.../MSFT.json` (série cortada em 2 dias)

```json
{
  "symbol": "MSFT",
  "run_id": "teste_manual_2",
  "extraido_em": "2026-11-16T11:56:08.206988+00:00",
  "payload": {
    "Meta Data": {
      "1. Information": "Daily Prices (open, high, low, close) and Volumes",
      "2. Symbol": "MSFT",
      "3. Last Refreshed": "2026-11-13",
      "4. Output Size": "Compact",
      "5. Time Zone": "US/Eastern"
    },
    "Time Series (Daily)": {
      "2026-11-13": {"1. open": "519.7450", "2. high": "526.4200", "3. low": "513.8200", "4. close": "523.8800", "5. volume": "26189242"},
      "2026-11-12": {"1. open": "521.1000", "2. high": "529.6600", "3. low": "520.0000", "4. close": "523.0000", "5. volume": "18644017"}
    }
  }
}
```

### staging — `stg_cotacoes_diarias` (900 linhas = 3 execuções × 300)

O mesmo dia aparece uma vez por execução. É na staging que fica o histórico do que a API mandou.

```text
+------+-----------+----------+--------+------+------+----------+--------+--------------------------+----------------------------------------+
|symbol|data_pregao|data_texto|abertura|maxima|minima|fechamento|volume  |extraido_em               |run_id                                  |
+------+-----------+----------+--------+------+------+----------+--------+--------------------------+----------------------------------------+
|AAPL  |2026-11-13 |2026-11-13|357.96  |360.83|355.75|356.27    |40027467|2026-11-16 11:56:05.742627|teste_manual_2                          |
|AAPL  |2026-11-13 |2026-11-13|357.96  |360.83|355.75|356.27    |40027467|2026-11-16 12:28:51.020855|manual__2026-11-16T12_28_39_920586_00_00|
|AAPL  |2026-11-13 |2026-11-13|357.96  |360.83|355.75|356.27    |40027467|2026-11-16 11:42:38.227479|teste_manual_1                          |
|IBM   |2026-11-13 |2026-11-13|246.63  |247.85|244.83|247.13    |2669242 |2026-11-16 11:56:03.325226|teste_manual_2                          |
|IBM   |2026-11-13 |2026-11-13|246.63  |247.85|244.83|247.13    |2669242 |2026-11-16 12:28:48.312481|manual__2026-11-16T12_28_39_920586_00_00|
+------+-----------+----------+--------+------+------+----------+--------+--------------------------+----------------------------------------+
```

### intermediate — `int_cotacoes_validadas` (300 linhas)

Uma linha por symbol/dia. Todas com `run_id = teste_manual_1`: as execuções seguintes encontraram tudo OK e não regravaram nada.

```text
+--------+--------+------+----------+--------+--------------------------+--------------------------+--------------+------+-----------+
|abertura|maxima  |minima|fechamento|volume  |extraido_em               |processado_em             |run_id        |symbol|data_pregao|
+--------+--------+------+----------+--------+--------------------------+--------------------------+--------------+------+-----------+
|357.96  |360.83  |355.75|356.27    |40027467|2026-11-16 11:42:38.227479|2026-11-16 11:42:58.378325|teste_manual_1|AAPL  |2026-11-13 |
|246.63  |247.85  |244.83|247.13    |2669242 |2026-11-16 11:42:35.531385|2026-11-16 11:42:58.378325|teste_manual_1|IBM   |2026-11-13 |
|519.745 |526.42  |513.82|523.88    |26189242|2026-11-16 11:42:40.641401|2026-11-16 11:42:58.378325|teste_manual_1|MSFT  |2026-11-13 |
|357.81  |359.3684|354.41|354.88    |31874978|2026-11-16 11:42:38.227479|2026-11-16 11:42:58.378325|teste_manual_1|AAPL  |2026-11-12 |
|248.3   |248.77  |244.37|244.67    |2816978 |2026-11-16 11:42:35.531385|2026-11-16 11:42:58.378325|teste_manual_1|IBM   |2026-11-12 |
+--------+--------+------+----------+--------+--------------------------+--------------------------+--------------+------+-----------+
```

### controle — `controle_processamento` (300 linhas)

```text
+------+-----------+----------+------+-----+--------------------------+--------------+
|symbol|data_pregao|data_texto|status|erros|processado_em             |run_id        |
+------+-----------+----------+------+-----+--------------------------+--------------+
|AAPL  |2026-11-13 |2026-11-13|OK    |     |2026-11-16 11:42:58.378325|teste_manual_1|
|IBM   |2026-11-13 |2026-11-13|OK    |     |2026-11-16 11:42:58.378325|teste_manual_1|
|MSFT  |2026-11-13 |2026-11-13|OK    |     |2026-11-16 11:42:58.378325|teste_manual_1|
|AAPL  |2026-11-12 |2026-11-12|OK    |     |2026-11-16 11:42:58.378325|teste_manual_1|
|IBM   |2026-11-12 |2026-11-12|OK    |     |2026-11-16 11:42:58.378325|teste_manual_1|
+------+-----------+----------+------+-----+--------------------------+--------------+
```

### marts — `mart_cotacoes_diarias` (300 linhas)

```text
+--------+--------+------+----------+--------+-------------------+------------------+-------------+-------------+--------------+--------------+--------------------------+------+-----------+
|abertura|maxima  |minima|fechamento|volume  |fechamento_anterior|retorno_diario_pct|amplitude_pct|media_movel_5|media_movel_20|run_id_calculo|calculado_em              |symbol|data_pregao|
+--------+--------+------+----------+--------+-------------------+------------------+-------------+-------------+--------------+--------------+--------------------------+------+-----------+
|357.96  |360.83  |355.75|356.27    |40027467|354.88             |0.3917            |1.428        |353.196      |346.1502      |teste_manual_1|2026-11-16 11:45:46.744479|AAPL  |2026-11-13 |
|246.63  |247.85  |244.83|247.13    |2669242 |244.67             |1.0054            |1.2335       |246.132      |249.404       |teste_manual_1|2026-11-16 11:45:46.744479|IBM   |2026-11-13 |
|519.745 |526.42  |513.82|523.88    |26189242|523.0              |0.1683            |2.4522       |529.269      |529.3857      |teste_manual_1|2026-11-16 11:45:46.744479|MSFT  |2026-11-13 |
|357.81  |359.3684|354.41|354.88    |31874978|355.63             |-0.2109           |1.3991       |350.416      |345.5098      |teste_manual_1|2026-11-16 11:45:46.744479|AAPL  |2026-11-12 |
|248.3   |248.77  |244.37|244.67    |2816978 |248.22             |-1.4302           |1.8005       |245.706      |248.6545      |teste_manual_1|2026-11-16 11:45:46.744479|IBM   |2026-11-12 |
+--------+--------+------+----------+--------+-------------------+------------------+-------------+-------------+--------------+--------------+--------------------------+------+-----------+
```

### marts — `mart_resumo_mensal` (18 linhas)

```text
+------------+--------------+----------+----------+------------+-----------+----------------+--------------+--------------------------+------+-------+
|abertura_mes|fechamento_mes|maxima_mes|minima_mes|volume_total|dias_pregao|variacao_mes_pct|run_id_calculo|calculado_em              |symbol|ano_mes|
+------------+--------------+----------+----------+------------+-----------+----------------+--------------+--------------------------+------+-------+
|342.67      |356.27        |360.83    |325.33    |522803251   |10         |3.9688          |teste_manual_1|2026-11-16 11:48:32.918249|AAPL  |2026-11|
|258.12      |247.13        |259.87    |240.35    |38193520    |10         |-4.2577         |teste_manual_1|2026-11-16 11:48:32.918249|IBM   |2026-11|
|524.015     |523.88        |559.15    |504.96    |301214020   |10         |-0.0258         |teste_manual_1|2026-11-16 11:48:32.918249|MSFT  |2026-11|
|330.0       |344.63        |351.73    |325.81    |877798612   |22         |4.4333          |teste_manual_1|2026-11-16 11:48:32.918249|AAPL  |2026-10|
|230.76      |257.81        |259.59    |217.795   |126558715   |22         |11.7221         |teste_manual_1|2026-11-16 11:48:32.918249|IBM   |2026-10|
+------------+--------------+----------+----------+------------+-----------+----------------+--------------+--------------------------+------+-------+
```

### Quarentena e reprocessamento

A carga real não teve erro, então a quarentena está vazia. A saída abaixo é do cenário em `tests/demo_quarentena.py`, rodado numa pasta temporária: na `run1` dois dias vêm errados, na `run2` a fonte manda os dois corrigidos.

```powershell
docker compose run --rm airflow bash -c "cd /opt/projeto/tests && PYTHONPATH=/opt/projeto/src:. python demo_quarentena.py"
```

`int_quarentena`:

```text
+------+-----------+----------+--------+------+------+----------+------+---------------------------------------------------------------------------+--------------------------+------+
|symbol|data_pregao|data_texto|abertura|maxima|minima|fechamento|volume|erros                                                                      |processado_em             |run_id|
+------+-----------+----------+--------+------+------+----------+------+---------------------------------------------------------------------------+--------------------------+------+
|IBM   |2025-01-03 |2025-01-03|11.0    |10.0  |12.0  |11.0      |100   |[maxima_menor_que_minima, abertura_fora_da_faixa, fechamento_fora_da_faixa]|2026-11-16 12:57:33.782025|run1  |
|IBM   |2025-01-06 |2025-01-06|NULL    |14.0  |11.0  |13.0      |-5    |[preco_nulo, volume_invalido]                                              |2026-11-16 12:57:33.782025|run1  |
+------+-----------+----------+--------+------+------+----------+------+---------------------------------------------------------------------------+--------------------------+------+
```

`controle_processamento`: os dias 03 e 06 têm ERRO na run1 e OK na run2. O dia 02 só aparece na run1, porque já estava OK e não foi reprocessado.

```text
+------+-----------+----------+------+-----------------------------------------------------------------------+--------------------------+------+
|symbol|data_pregao|data_texto|status|erros                                                                  |processado_em             |run_id|
+------+-----------+----------+------+-----------------------------------------------------------------------+--------------------------+------+
|IBM   |2025-01-02 |2025-01-02|OK    |                                                                       |2026-11-16 12:57:33.782025|run1  |
|IBM   |2025-01-03 |2025-01-03|ERRO  |maxima_menor_que_minima,abertura_fora_da_faixa,fechamento_fora_da_faixa|2026-11-16 12:57:33.782025|run1  |
|IBM   |2025-01-03 |2025-01-03|OK    |                                                                       |2026-11-16 12:57:45.711303|run2  |
|IBM   |2025-01-06 |2025-01-06|ERRO  |preco_nulo,volume_invalido                                             |2026-11-16 12:57:33.782025|run1  |
|IBM   |2025-01-06 |2025-01-06|OK    |                                                                       |2026-11-16 12:57:45.711303|run2  |
+------+-----------+----------+------+-----------------------------------------------------------------------+--------------------------+------+
```

`int_cotacoes_validadas`: o dia 02 continua com o `run_id` da run1. Os dias 03 e 06 entraram na run2.

```text
+--------+------+------+----------+------+--------------------------+--------------------------+------+------+-----------+
|abertura|maxima|minima|fechamento|volume|extraido_em               |processado_em             |run_id|symbol|data_pregao|
+--------+------+------+----------+------+--------------------------+--------------------------+------+------+-----------+
|10.0    |12.0  |9.0   |11.0      |100   |2026-11-16 12:57:21.162207|2026-11-16 12:57:33.782025|run1  |IBM   |2025-01-02 |
|11.0    |13.0  |10.0  |12.0      |100   |2026-11-16 12:57:43.100217|2026-11-16 12:57:45.711303|run2  |IBM   |2025-01-03 |
|12.0    |14.0  |11.0  |13.0      |100   |2026-11-16 12:57:43.100217|2026-11-16 12:57:45.711303|run2  |IBM   |2025-01-06 |
+--------+------+------+----------+------+--------------------------+--------------------------+------+------+-----------+
```

---

## Limitações

- Plano gratuito da Alpha Vantage: **25 requisições/dia** e só os **últimos 100 pregões** (`outputsize=compact`). Por isso os símbolos padrão são poucos (`SYMBOLS` no `.env`).
- Um dia que deu erro e saiu da janela de 100 pregões da API fica como ERRO (não tem como buscar de novo no plano gratuito).
- Dia corrigido pela fonte depois de já estar OK **não** é atualizado. É a regra pedida: dado correto não é mexido.
- Spark roda em modo local dentro do container do Airflow. Para volume grande, trocar `SPARK_MASTER` por um cluster.
- Airflow em modo `standalone` e sem login: só para uso local.

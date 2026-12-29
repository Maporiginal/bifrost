# Como o Bifrost trata os tipos no BigQuery

A staging recebe os dados durante a carga. A RAW guarda os tipos que as consultas consumidoras vão usar. A diferença entre os dois esquemas é proposital. Por exemplo, transportar uma taxa como texto permite que o BigQuery faça a conversão decimal na publicação, sem exigir que um leitor intermediário escolha a escala ou transforme o valor em ponto flutuante.

## Do banco de origem à RAW

Em `bigquery_engine.py`, `tipo_raw()` interpreta os metadados da coluna. A função `tipo_staging()` parte desse resultado e troca apenas `NUMERIC`, `BIGNUMERIC` e `JSON` por `STRING`. A coluna de origem continua com seu tipo original.

| Origem e exemplo | Staging | Conversão na publicação | RAW |
|---|---|---|---|
| Inteiro com valor 42 | INT64 | CAST para INT64 | INT64 |
| DECIMAL(12,2) com valor 19.90 | STRING | CAST para NUMERIC | NUMERIC |
| NUMERIC com escala 12 e valor 0.123456789123 | STRING | CAST para BIGNUMERIC | BIGNUMERIC |
| JSON com valor `{"ativo":true}` | STRING | PARSE_JSON | JSON |
| PostgreSQL text[] com dois textos | ARRAY<STRING> | Preserva os elementos | ARRAY<STRING> |

### Decimais

Precisão é o total de dígitos significativos. Escala é a quantidade de casas decimais. O BigQuery suporta 38 dígitos de precisão e até 9 casas em NUMERIC. BIGNUMERIC suporta cerca de 76,76 dígitos de precisão (o 77º é parcial) e até 38 casas.

Para DECIMAL e NUMERIC da origem, o motor escolhe BIGNUMERIC quando a escala é desconhecida ou passa de 9. Nos demais casos escolhe NUMERIC. A escala sozinha não garante que a parte inteira caiba no destino.

O SQL usa, por exemplo, `CAST(s.valor AS NUMERIC)`. Um valor com casas excedentes pode ser arredondado. Texto inválido ou valor fora do intervalo pode interromper a carga. O transporte textual só preserva os dígitos recebidos. Uma conversão anterior para ponto flutuante pode já ter perdido precisão.

### JSON

O texto preserva a estrutura variável até a conversão no BigQuery. A expressão gerada segue esta lógica.

```sql
COALESCE(
    SAFE.PARSE_JSON(CAST(s.dados AS STRING), wide_number_mode => 'exact'),
    PARSE_JSON(CAST(s.dados AS STRING), wide_number_mode => 'round')
)
```

A primeira tentativa exige representação exata dos números. Se retornar NULL, a segunda permite arredondamento de números grandes para uma representação suportada. Isso pode alterar os últimos dígitos. O modo round não fixa duas casas decimais. JSON malformado continua causando erro na segunda tentativa. Para identificadores que precisam conservar todos os dígitos, a origem deve representá-los como texto dentro do JSON.

## Fluxos de carga

### Full com dados

```text
Origem → Spark → Parquet → staging → validações
    → backup da RAW existente → SQL de substituição com conversões
    → conferência da RAW → confirmação do watermark quando aplicável
```

### Incremental

```text
Janela do watermark → extração → Parquet → staging
    → validação do contrato → MERGE com conversões por coluna
    → carga validada → avanço do watermark da tabela
```

O contrato considera as conversões previstas. Exigir tipos idênticos entre staging e RAW impediria a publicação dos três tipos transportados como texto.

### Full com origem confirmada vazia

```text
Zero linhas → confirmar que a origem está vazia
    ├─ Vazio aprovado → backup se houver RAW → staging vazia
    │                  → SQL do full → conferir zero linhas na RAW
    └─ Sem aprovação → consultar a RAW
                       ├─ Existe → preservar dados e watermark
                       └─ Ausente → criar RAW vazia pela API com tipos finais
```

Sem aprovação, o motor só inicializa o watermark se criou a RAW, a tabela é elegível para incremental e ainda não há watermark preenchido. Falta de permissão de leitura não comprova uma origem vazia.

## Por que a API precisa de uma tradução

Em SQL, uma lista de textos é `ARRAY<STRING>`. Na API de criação de tabelas, o tipo indica o elemento e o modo indica a repetição.

```python
bigquery.SchemaField("tags", "STRING", mode="REPEATED")
```

Passar `ARRAY<STRING>` como tipo do campo leva à rejeição da criação, mesmo sem linhas. O BigQuery valida a definição da tabela antes de armazenar dados.

A função `criar_campo_bigquery()` centraliza a tradução. Campos escalares usam o modo padrão NULLABLE. Arrays simples mapeados pelo motor usam REPEATED. A função não amplia o suporte a arrays aninhados ou de objetos.

- Na staging, `schema_bigquery()` em `common.py` passa o resultado de `tipo_staging()` ao tradutor.
- Na criação direta da RAW vazia, `tratar_origem_vazia()` em `full.py` passa o resultado de `tipo_raw()` ao mesmo tradutor.

Ao acrescentar um tipo, confira os dois caminhos. Teste o SQL de publicação e os campos serializados pela API. Uma carga com dados pode funcionar mesmo quando a criação direta da tabela vazia falha.

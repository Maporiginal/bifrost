# Como o Bifrost funciona

O Bifrost configura e executa cargas de bancos PostgreSQL ou MySQL para o BigQuery. A interface roda localmente; o processamento publicado ocorre na AWS. O MySQL de controle é um banco externo, acessível aos serviços AWS, e não é o banco de origem nem o destino analítico.

## Fluxo

```mermaid
flowchart TD
    U[Pessoa usuária] --> I[Interface local: configura e descobre tabelas]
    ENV[.env: referências do ambiente] --> I
    I --> P[Publicador e Terraform: publicam recursos AWS]
    P --> C[(MySQL de controle: cadastro, auditoria e watermarks)]
    S[EventBridge Scheduler] --> R[Step Functions regional]
    R --> D[Lambda despachante: consulta o controle e seleciona pipelines]
    D --> C
    D --> M[Step Functions do pipeline]
    M --> CT[Lambda de controle: planeja e coordena a execução]
    CT --> C
    M -->|Full| G[AWS Glue / Spark: extração completa]
    M -->|Incremental por tabela| E[Lambda extract: extrai a janela]
    O[(PostgreSQL ou MySQL de origem)] --> G
    O --> E
    G --> S3[(S3: arquivos Parquet)]
    E --> S3
    S3 -->|Full| B[BigQuery: staging e RAW]
    S3 -->|Incremental| L[Lambda load: staging e carga]
    L --> B
    L --> C
    M --> F[Lambda de controle: finaliza e registra resultado]
    F --> C
    F -->|Falhas; quando configurado| SNS[SNS: resumo de alertas]
```

## Preparação e publicação

1. A pessoa preenche o `.env` com referências da instalação. `SOURCE_CATALOG` lista explicitamente os secrets de origem permitidos, suas regiões e seus tipos. As credenciais ficam no AWS Secrets Manager; os serviços precisam de permissões e conectividade adequadas. O Bifrost não enumera secrets da conta.
2. Durante a compilação, o script pede confirmação para criar tabelas ausentes no MySQL de controle. O SQL está em `infra/mysql/schema.sql`; o usuário precisa ter permissão para criar as tabelas.
3. Na interface, a pessoa seleciona o perfil AWS e a origem configurada, informa banco ou schema e fuso e descobre as tabelas. Escolhe as tabelas do full e, entre elas, as do incremental, com seus watermarks. Define também a frequência incremental e a capacidade do Glue.
4. Os datasets RAW e staging são informados na interface e salvos no cadastro do pipeline. Eles precisam ser diferentes. A região AWS selecionada também fica no cadastro; o perfil AWS escolhido vale para a sessão, não fica salvo no pipeline.
5. O publicador usa Terraform e recursos configurados para implantar os executores e a orquestração. Na publicação, rede, buckets e conexões Glue são lidos da configuração regional atual do `.env`. A interface não processa os dados por conta própria.

O projeto e a localização do BigQuery, as referências ao banco de controle e ao secret do BigQuery continuam configurados no `.env`. Um cadastro precisa estar compatível com essas referências e com uma origem presente no catálogo. Alterar valores globais pode impedir a publicação de um cadastro antigo ou mudar a infraestrutura regional usada; revise a configuração antes de publicar.

## Execução

1. O EventBridge Scheduler inicia a Step Functions regional. A Lambda despachante consulta o MySQL de controle e indica quais pipelines estão elegíveis. A orquestração regional inicia a Step Functions de cada pipeline selecionado.
2. A Lambda de controle planeja o ciclo e coordena os registros e locks. No full, também administra a reserva e a liberação do processamento completo.
3. No **full**, o Glue lê a configuração geral do S3 e, no motor modular atual, seleciona as tabelas habilitadas no MySQL antes de usar Spark para gravar Parquet no S3 e realizar a carga para o BigQuery, passando pela staging antes da RAW.
4. No **incremental**, a Lambda extract consulta a janela de cada tabela e grava partes em Parquet no S3. A Lambda load carrega essas partes na staging e aplica as alterações na RAW. As tabelas podem ser processadas em paralelo conforme a configuração.
5. A Lambda de controle finaliza o ciclo e registra os resultados. O watermark indica até onde a tabela foi processada; ele não deve avançar quando sua carga falha. No incremental, uma falha de tabela não interrompe as demais, e o ciclo fica com falha quando houver erros.

## Auditoria e alertas

O controle MySQL armazena informações operacionais, incluindo auditoria e watermarks. O CloudWatch reúne logs dos serviços. Quando configurado, o SNS recebe um resumo das falhas incrementais ao final do ciclo; sem SNS, as falhas continuam registradas. A execução pode ter sucesso em algumas tabelas e falhar em outras: confira o resultado por tabela antes de concluir que toda a carga terminou corretamente.

Para configurar, abrir a interface e gerar o executável, consulte [compilar_framework.md](compilar_framework.md).

## Regras de full e incremental

O controle é identificado por pipeline, ambiente, schema de origem e nome da tabela. Em `tb_bifrost_controle_incremental`, `full_enabled` governa a participação no full do motor modular. A decisão incremental e a coluna de watermark governam a participação no incremental. `initialized_at` e `full_execution_id` registram a preparação da regra incremental vigente.

| Escolha na interface | Full | Incremental |
| --- | --- | --- |
| Incremental | Habilitado | Aguarda preparação se a regra foi criada ou alterada. |
| Somente full | Habilitado | Desligado. |
| Desativada | Excluído da seleção | Desligado. |

A interface atualiza o MySQL em uma transação, grava o JSON publicado no S3 com verificação de ETag e só então confirma o MySQL. Se a gravação do S3 falhar, a transação MySQL é revertida. Se o S3 aceitar a gravação e o commit MySQL falhar ou ficar incerto, o aplicativo indica possível divergência. Confira os dois estados antes de repetir. Desativar uma tabela preserva os dados já gravados na RAW.

Em um pipeline com seleção automática no JSON, desativar uma tabela converte a seleção em uma lista explícita das restantes. Inclua tabelas novas nessa lista quando necessário. O Glue modular aplica `full_enabled = 1` no catálogo descoberto e bloqueia um full sem nenhuma tabela habilitada. Tabelas sem regra, com `NULL` ou com `0` ficam fora.

### Publicação e recuperação

Publicar sem full roda um incremental de validação. Uma nova escolha incremental pode ser bloqueada antes de abrir o diário de implantação, pois exige preparação por full. Um full executado enquanto a tabela estava em **Somente full** não prepara uma regra incremental criada depois.

Na migração, compare por nome a seleção publicada no S3 com as tabelas habilitadas no MySQL, incluindo as que não têm coluna temporal. O publicador ainda usa `full.table_selection` do JSON em verificações de publicação, e o retrato usado pelo rollback ainda não restaura `full_enabled`. Preserve a correspondência entre as seleções e trate o alinhamento dessas duas rotinas antes de depender da recuperação automática para a nova regra.

Uma tentativa em `RECUPERACAO / FAILED` pode bloquear a próxima publicação mesmo com o pipeline `ENABLED` e sem execução ativa. Se a release anterior não tiver retrato válido do controle, confira primeiro o estado dos recursos e a configuração vigente. Arquive e retire o diário ativo apenas depois de reconciliar a tentativa. A recuperação de infraestrutura não reverte os dados já gravados na RAW.

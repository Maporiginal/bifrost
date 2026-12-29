# Bifrost

Framework configurável de ingestão de PostgreSQL e MySQL para BigQuery. Na AWS, Step Functions orquestra as cargas full no Glue e as incrementais em Lambda. O MySQL de controle registra execuções e watermarks.
[Como o Bifrost trata os tipos na staging e na RAW](docs/datatypes_bigquery.md)


## Começar

1. Use `.env.example` como modelo para configurar a instalação e mantenha os segredos no AWS Secrets Manager.
2. Siga o [guia de compilação](compilar_framework.md) e abra `./dist/bifrost` no Linux ou WSL.
3. Em **Cadastro**, selecione a origem, as tabelas e os datasets RAW e staging, depois revise e publique.

## Operação

- **Gerenciar implantação** mostra os recursos publicados e oferece ações de recuperação e remoção.
- **Ocorrências** mostra o histórico de execução e permite salvar regras de tabelas em lote. Cada tabela pode ser **Incremental**, **Somente full** ou **Desativada**.

Consulte [Como funciona](COMO_FUNCIONA.md) para detalhes sobre arquitetura, seleção de tabelas, sincronização entre MySQL e S3 e recuperação de releases.

## Publicação remota opcional

Na revisão, escolha **Local** ou **AWS — Remoto**. Consulte a [configuração do CodeBuild](infra/codebuild/README.md) antes do primeiro disparo.

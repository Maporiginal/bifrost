# Bifrost

Framework configurável de ingestão de PostgreSQL ou MySQL para BigQuery, com processamento full e incremental na AWS.

```text
Origem → Glue / Lambda → S3 (Parquet) → BigQuery staging → RAW
                  ↑
      EventBridge → Step Functions → MySQL de controle
```

O controle registra configurações, execução e watermarks. A interface local permite configurar e publicar os pipelines; a execução ocorre nos serviços AWS.

## Configuração

- No `.env`, configure referências da instalação, incluindo as origens autorizadas em `SOURCE_CATALOG`, recursos AWS regionais, controle MySQL e acesso ao BigQuery. Use `.env.example` como modelo fictício.
- Na interface, escolha uma origem, informe banco ou schema e fuso, descubra as tabelas e selecione o full e o incremental. Configure também a região, os parâmetros Glue e os datasets RAW e staging de cada pipeline.
- RAW e staging são salvos no cadastro do pipeline e devem ter nomes diferentes. Para testes isolados, confira também conta, recursos AWS, controle e staging; um dataset RAW separado sozinho não isola a execução.

Para abrir a versão compilada no Linux ou WSL:

```bash
./dist/bifrost
```

- [Como funciona](COMO_FUNCIONA.md): arquitetura, orquestração e fluxo de dados.
- [Compilar o framework](compilar_framework.md): requisitos, configuração e geração do executável.
- `tests/`: testes automatizados locais; o workflow de CI executa a suíte e valida o Terraform.

As credenciais e configurações reais não pertencem ao repositório. Use `.env.example` como referência e mantenha os segredos no AWS Secrets Manager. A preparação do banco de controle solicita confirmação durante a compilação e pode criar tabelas ausentes no MySQL configurado.

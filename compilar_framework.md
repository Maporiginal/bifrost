# Como compilar e executar o Bifrost

O Bifrost é um framework de ingestão PostgreSQL/MySQL para BigQuery. Para conhecer o fluxo e os serviços, consulte [COMO_FUNCIONA.md](COMO_FUNCIONA.md).

## Compilar no Linux ou WSL

Na pasta do projeto, execute:

```bash
cp -n .env.example .env
chmod 600 .env
```

Preencha o `.env` com as referências do ambiente, configure o segredo e garanta acesso ao MySQL. Depois compile:

```bash
./scripts/empacotar_linux.sh
```

O script gera o executável Linux em `dist/bifrost`. Para funcionar, a máquina precisa de Python 3.10 ou superior com `venv` e `tkinter`; o script informa se algo estiver faltando. Na primeira compilação, pode ser necessário acesso à internet para instalar dependências e obter o Terraform e seu provider AWS.

O que acontece ao executar o comando:

1. O script cria a `.venv` se ela não existir ou reutiliza a existente.
2. Instala as bibliotecas listadas em `dependencias/`.
3. Mostra o banco de controle configurado e solicita confirmação para criar tabelas ausentes no MySQL.
4. Prepara o Terraform e o provider AWS em `.tools/`, reutilizando o provider quando o checksum corresponde ao lock.
5. O PyInstaller reúne o código, os arquivos necessários dos executores e o Terraform no executável. Os arquivos intermediários ficam em `build/`; o programa final fica em `dist/bifrost`.

**A compilação acessa a AWS e o MySQL para preparar o controle após confirmação**, mas não publica infraestrutura nem inicia uma carga. Configure o `.env`, as credenciais AWS, o segredo e a conectividade com o MySQL antes de compilar. Sem terminal interativo ou confirmação, a compilação é interrompida.

## Configurar e abrir o executável

Após configurar o `.env` e compilar, execute a partir da raiz do projeto:

```bash
./dist/bifrost
```

O `.env` não deve ser versionado. As senhas e credenciais de origem, controle e BigQuery ficam no AWS Secrets Manager; o `.env` informa as referências. As origens disponíveis são declaradas explicitamente em `SOURCE_CATALOG`, como um objeto JSON cujos itens definem alias, nome do secret, região AWS e tipo (`mysql`, `postgres` ou `supabase`). O framework não enumera secrets da conta nem tenta deduzir o tipo pelo nome: a seleção e o driver seguem o catálogo. `database` é somente um schema/banco inicial opcional; a pessoa pode escolher o banco/schema depois de selecionar o secret. O botão da interface valida apenas os secrets listados. A execução e a publicação dependem também das permissões e da conectividade dos serviços com a origem, o MySQL de controle e o BigQuery.


O aplicativo sempre carrega o `.env` localizado na raiz detectada do projeto. Cadastros, logs, artefatos e workspaces Terraform também ficam sob essa raiz. Para usar instalações independentes, mantenha uma cópia do projeto e seu próprio `.env` em cada diretório. Variáveis já exportadas no processo têm precedência sobre o `.env`.

No incremental, falhas de extract ou load são capturadas por tabela na Step Functions; as demais continuam. O controle finaliza o ciclo como falho e envia um resumo único ao SNS quando configurado. Para encaminhar ao Slack, configure `TF_VAR_sns_topic_arn` no `.env` com o ARN de um tópico SNS que tenha uma assinatura Slack. Não informe um ID de canal nem uma URL de webhook nessa variável. Se ela estiver vazia ou comentada, alertas externos ficam desativados sem interromper a publicação nem registrar uma falha de configuração; falhas continuam na auditoria e no CloudWatch. Watermarks só avançam após a carga válida de cada tabela.

A interface local configura o pipeline; não é ela que processa os dados. A agenda do EventBridge inicia a Step Functions regional. O despachante lê o controle MySQL e seleciona as cargas elegíveis. Cada fluxo individual usa Glue/Spark no full ou Lambda Extract/Load no incremental, com passagem por S3 e staging antes da RAW.

Os datasets RAW e de staging são informados na interface para cada pipeline e ficam no cadastro, não no `.env`. Os nomes devem ser válidos e diferentes entre si. Cadastros existentes mantêm seus valores; confira a staging antes de publicar, especialmente quando precisar de isolamento.

Na interface, valide uma das origens do catálogo, informe banco ou schema e fuso, clique em **Descobrir tabelas da origem** e escolha as tabelas do full. Se habilitar incremental, selecione entre as tabelas do full e indique os watermarks. Em seguida configure os parâmetros Glue e os datasets. A região AWS escolhida é salva no cadastro e restaurada ao abri-lo; a escolha do perfil AWS vale apenas para a sessão atual.

## Abrir o framework

Em um ambiente Python com Tk, instale as dependências, copie o exemplo **apenas na primeira configuração**, preencha as referências do seu ambiente e abra a interface:

```bash
python -m pip install -r dependencias/requirements.txt
cp -n .env.example .env
chmod 600 .env
python main.py
```

O `.env` mantém uma entrada de infraestrutura para cada região suportada (`us-east-1` e `sa-east-1`). A interface mostra VPC, subnet, security group e buckets da região selecionada. Os buckets de dados/releases são separados por região; `STATE_BUCKET` identifica o backend S3 do estado IAM compartilhado; os buckets de artefatos Glue também são regionais. Na seção **Credenciais AWS**, a interface lista os perfis disponíveis em `~/.aws/config` e permite selecionar um; **Padrão do computador** restaura o perfil ativo quando o Bifrost abriu (o default se nenhum `AWS_PROFILE` estava definido). A seleção é aplicada ao processo do Bifrost e aos comandos filhos. O framework não faz login; confirma a conta e o ARN ativos consultando STS. `AWS_ACCOUNT_ID` é uma trava opcional: vazia, a identidade é descoberta automaticamente; preenchida, uma conta diferente é bloqueada. O `.env` local mantém valores da instalação, enquanto `.env.example` contém exemplos fictícios. Variáveis exportadas no shell têm precedência. Use Secrets Manager para credenciais de origem, controle e BigQuery.

Na publicação, o Bifrost carrega a infraestrutura regional atual do `.env`, mesmo para um cadastro salvo anteriormente. Projeto e localização BigQuery, controle MySQL e secret BigQuery também devem corresponder ao ambiente atual. Se alterar essas referências, revise o cadastro e a prévia antes de publicar.

Para publicar são necessários Terraform, Docker, recursos de rede e conexões Glue previamente configurados, bucket de estado e artefatos, papel Glue e permissões AWS/GCP correspondentes. O tópico SNS é opcional. O banco MySQL de controle deve existir antes da preparação.

Durante `./scripts/empacotar_linux.sh`, confirme a preparação do banco mostrado no terminal. O Bifrost consulta o segredo indicado por `CONTROL_SECRET` e cria as tabelas ausentes usando `infra/mysql/schema.sql`. O usuário do banco precisa ter permissões para consultar o esquema e criar tabelas. Estruturas existentes incompatíveis interrompem a preparação; nenhuma migração automática é aplicada. Como o MySQL confirma cada DDL separadamente, uma falha pode deixar parte das tabelas criadas; corrija a causa e execute novamente.

Use conta, papéis, buckets, controle e datasets dedicados ao testar: trocar apenas a RAW não isola recursos compartilhados. Não distribua cadastros gerados, logs, estado Terraform, imagens construídas ou o ambiente Python.

Em publicações `dev`, Lambda, Step Functions e Scheduler usam papéis com sufixo `-dev` e estado IAM em `bifrost/dev/infraestrutura/compartilhado/iam/terraform.tfstate`. A política de desenvolvimento considera apenas pipelines `dev`. O Glue reutiliza o papel previamente configurado.

## Configuração do full

A interface permite escolher tabelas, paralelismo de 1 a 8, worker Glue, timeout de 1 a 240 minutos e margem de contagem. No motor modular, o Glue consulta a regra `full_enabled` no controle e lê do S3 os demais parâmetros do pipeline. Um pipeline publicado com um motor anterior pode ainda usar a seleção do JSON.

O `schema.sql` do MySQL cria `full_enabled` como booleano que aceita `NULL`, com padrão `0`. O schema PostgreSQL de referência usa o padrão equivalente `FALSE`. Para um MySQL existente, siga a [migração de seleção full](infra/mysql/migracoes/001_full_enabled.sql) antes de publicar. Use a seleção vigente do JSON publicado ou, para seleção automática, a lista da descoberta atual. Execute por pipeline desabilitado e sem execução ativa. Confira os nomes antes de trocar o `ROLLBACK` final por `COMMIT`. A migração mantém as decisões incrementais e os watermarks existentes.

Após alterar o executável, feche a janela antiga e abra `./dist/bifrost` novamente. Recompilar atualiza o aplicativo local. A republicação é necessária para atualizar o código do Glue na AWS. Para avaliar a UI, use os testes Tkinter com serviços simulados. A aba de regras deve abrir sem erro, permitir rolagem e enviar um lote com decisões diferentes por linha. Playwright se aplica às páginas que a aplicação abrir no navegador.

A margem padrão de 0,1% compara a primeira contagem JDBC com a do Parquet e aceita diferenças nos dois sentidos. Ela pode aceitar linhas faltantes e não comprova igualdade por chave. As comparações posteriores entre Parquet, staging e RAW continuam exatas; divergências aceitas ficam registradas e geram aviso quando o SNS está configurado.

Na recuperação de publicação, a interface oferece restaurar e publicar, publicar sem restaurar ou cancelar. Publicar sem restaurar preserva o diário anterior e verifica a conta, atividade, execuções e locks antes de continuar; não apaga dados nem restaura a release anterior.

## Alertas SNS

Com `TF_VAR_sns_topic_arn=` vazio, a publicação não configura envios SNS.
O CloudWatch e a auditoria continuam disponíveis. Para receber alertas, informe
o ARN de um tópico da sua instalação. Uma publicação existente só recebe essa
mudança após ser atualizada.

# Plano de refatoracao do Bifrost

Este arquivo e a instrucao de execucao para outro agente. O alvo e o Bifrost modular em `/home/matheus/projetos/bifrost`. O objetivo e facilitar a leitura e os testes das tres funcoes mais extensas sem alterar comportamento.

## 1. Registrar a linha de base

1. Leia `/home/matheus/projetos/comandos_classicos_python/README.md` antes de editar Python. Use nomes de negocio em portugues, condicionais explicitas, sem ternarios e com o ponto de entrada antes dos helpers. Nao aplique o estilo ao restante do repositorio.
2. Confira a branch, o commit e o estado do Git. Preserve qualquer edicao preexistente. A referencia deste plano e `cc6c4d9`, no qual 41 testes passaram com `.env.example`. Se o HEAD mudou, use o estado atual e registre a diferenca.
3. Rode a suite antes de qualquer mudanca em uma copia descartavel do repositorio, com `.env` criado a partir do `.env.example`. Use ambiente limpo, sem herdar variaveis AWS, Google ou Bifrost da sessao de trabalho. Nao carregue o `.env` real.

   ```bash
   git status -sb
   git rev-parse --short HEAD
   AWS_EC2_METADATA_DISABLED=true PYTHONDONTWRITEBYTECODE=1 \
     .venv/bin/python -m unittest discover -s tests -v
   ```

4. Registre total, falhas e testes pulados. Se a linha de base falhar, identifique se a causa e o ambiente ou o codigo. Nao comece a refatoracao com uma falha sem explicacao.
5. Registre as assinaturas dos entrypoints, o prefixo dos handlers referenciado no Terraform e os arquivos esperados no ZIP de runtime e nos contextos Docker. Registre tambem as metricas da tabela de aceite no fim deste documento.

**Limites:** preserve assinaturas e retornos publicos, caminhos dos modulos, prefixos dos handlers, argumentos de `main.py`, SQL gerado, mensagens relevantes, ordem dos efeitos externos, transacoes, locks, leases e watermarks. Nao renomeie ou mova modulos. Nao altere arquivos de `infra/`, schemas, Dockerfiles ou `scripts/empacotar_linux.sh`. Nao use bancos reais, publique recursos ou faca push.

## 2. Criar testes de caracterizacao antes da refatoracao

1. Use `unittest` e `unittest.mock`, seguindo a suite existente. Adicione os testes antes de mover o codigo e confirme que passam na implementacao original. Fixe relogio e UUID apenas onde afetarem o resultado, e use dados ficticios.
2. Nos fluxos com efeitos, registre a ordem com mocks compartilhados ou uma trilha de chamadas. Compare retornos, tipo e mensagem de excecao, argumentos, chamadas esperadas e chamadas que nao devem ocorrer. Nao fixe detalhes internos que a extracao de helpers pode mudar legitimamente.
3. Em `bigquery_engine.py`, capture do codigo original e compare a string inteira de `sql_full` e `sql_incremental`. Cubra `CREATE OR REPLACE`, `INSERT_UPDATE` e `INSERT_ONLY`. Inclua chave composta e ordenacao de desempate no caso incremental. Versione os valores esperados como fixtures estaticas; nao os regenere durante o teste.

| Funcao | Cenarios que a caracterizacao deve cobrir |
| --- | --- |
| `publicar_pipeline` | Configuracao valida e invalida por grupo de regras; entrada com mais de um erro e qual aparece primeiro; defaults e mutacoes do cadastro; conta divergente antes das escritas; publicacao com e sem full; full seletivo; adocao; falta de auditoria ou de RAW selecionada; falha que inicia recuperacao e comportamento da release anterior. |
| `control.processar_evento` | Acoes `reserve_full`, `acquire_full`, `finish_full`, `finish` e planejamento; acao ausente ou desconhecida; reserva vigente ou vencida; lock de outro dono; ciclo ignorado ou elegivel; falha parcial e estrutural; resumo SNS unico, desabilitado ou indisponivel. |
| `executar_full` | Reserva invalida ou expirada; sucesso e full seletivo; tabela sem leitura; origem vazia aprovada e nao aprovada; contagem divergente; falha antes e depois da publicacao; restauracao bem-sucedida ou malsucedida; falha de limpeza; status final, auditoria e resumo no S3. |

4. Para validacao pura, acrescente depois da extracao um teste por regra existente, com a menor entrada possivel. Os testes de caracterizacao devem continuar passando sem ajustes nas expectativas. Feche esta fase em um commit local separado.

## 3. Refatorar uma funcao por vez

### 3.1 Publicacao

Arquivo: `bifrost/motor/gerenciamento_implantacao_aws/publicar.py`.

1. Separe as validacoes puras por tema: origem e fuso, agenda e modo, selecao e limites do full, ambiente e destino. Os validadores recebem o cadastro e os valores de referencia por parametro; nao leem variaveis de ambiente, filesystem, AWS nem Terraform, e nao alteram a entrada.
2. Separe a aplicacao de defaults de fuso e do full. No codigo atual, defaults e verificacoes aparecem intercalados. Preserve a ordem no orquestrador: nao aplique antecipadamente um default que mudaria o primeiro erro, a mutacao do cadastro ou o ponto em que ocorre uma verificacao de arquivo ou de configuracao do ambiente.
3. Use uma `dataclass` tipada apenas para estado realmente compartilhado pelas fases, como configuracao, opcoes e referencias operacionais. Nao exponha segredos em sua representacao. Nao introduza copia do cadastro se isso alterar o que o chamador observa.
4. Separe as etapas com efeitos em ordem: verificacoes locais e remotas, preparacao da tentativa e implantacao, validacao das cargas e conclusao ou recuperacao. Mantenha as fronteiras dos `try` e `finally`, a liberacao de recursos e a ordem entre controle, S3, ECR, Terraform e Step Functions.
5. Preserve o full seletivo: so as tabelas selecionadas entram na verificacao da auditoria e da RAW; sem selecao, continua valendo o catalogo completo. Preserve a espera baseada no timeout configurado, a validacao incremental e a exigencia de full para todas as incrementais quando houver mudanca de fuso.

### 3.2 Controle da Step Functions

Arquivo: `bifrost/motor/executores/lambda/control.py`.

1. Extraia um fluxo por acao: reservar full, adquirir full, finalizar full, finalizar incremental e planejar ciclo. A funcao publica continua sendo `processar_evento(evento, contexto)`. Use despacho explicito com planejamento como fallback tanto para acao ausente quanto para acao desconhecida, como no codigo atual.
2. Preserve quando a configuracao e carregada e quando a conexao abre e fecha. Em reserva vencida, mantenha o fechamento antes de consultar a execucao anterior e a reabertura no mesmo ponto. Nao abra conexoes adicionais para dividir helpers.
3. Preserve a ordem de `begin`, consultas com `FOR UPDATE`, verificacoes do dono e do prazo, `commit` e `rollback`. Um concorrente nao pode adquirir ou finalizar um lock alheio, nem liberar uma reserva valida.
4. No planejamento e na finalizacao, preserve elegibilidade, horario, filtros de tabelas, estados de auditoria, retornos e resumo SNS. A falha no envio do alerta nao deve tomar o lugar do erro original do ciclo.

### 3.3 Full do Glue

Arquivo: `bifrost/motor/executores/glue/full.py`.

1. Separe validacao da reserva, preparacao do catalogo, agendamento das tarefas, publicacao por tabela e finalizacao. Preserve a ordem de submissao e de consumo dos resultados das tarefas e o encerramento do executor. O motor de leitura, Parquet e staging continua no caminho Spark existente.
2. Separe os casos de tabela normal, origem vazia aprovada, origem vazia nao aprovada e tabela sem leitura. Preserve os status, as contagens, os avisos e a regra de watermark de cada caso.
3. Preserve a ordem: detectar RAW existente, criar backup quando necessario, publicar a RAW, conferir a contagem, atualizar watermark quando elegivel e registrar a auditoria. Nao avance watermark em caso de falha de carga ou de conferencia.
4. Preserve a compensacao: se a RAW anterior existia, restaure-a pelo backup; se nao existia, remova somente a RAW criada pela tentativa, conforme a logica atual. Se a restauracao falhar, preserve o backup e a mensagem de revisao manual. Nao transforme falha de limpeza em nova regra de falha geral.
5. Preserve a distincao entre `SUCCESS`, `PARTIAL_SUCCESS` e `FAILED`, a condicao de atualizacao de `last_full_at` e a ordem de auditoria, alerta e resumo no S3.

**Entre fases:** rode os testes da funcao em foco e a suite completa antes e depois de cada refatoracao. Revise o diff e faca um commit local por funcao publica refatorada. Nao misture mudancas de regra, formatacao ou comportamento com extracoes de helpers.

## 4. Higiene, CI e convencao

1. Use `contextlib.contextmanager` somente para conexoes cujo ciclo de vida seja equivalente a abrir, usar e fechar em `finally`. Nao inclua `commit`, `rollback` ou supressao de excecao implicitos. Nao aplique nas rotas de reabertura ou compensacao quando isso mudar a ordem ou a excecao observada.
2. Traga imports locais para o topo somente quando nao houver ciclo, dependencia exclusiva do Glue ou efeito no carregamento dos executores. Quando a importacao local precisar ficar, explique o motivo em comentario curto.
3. Restrinja `except Exception` apenas quando os tipos tratados estiverem caracterizados. Preserve capturas de melhor esforco e de compensacao que precisam proteger o erro original; documente por que o tratamento amplo permanece.
4. Adicione `ruff check --select E9,F .` ao workflow de CI atual, com uma versao de Ruff fixada e validada. Mantenha os testes `unittest`, a configuracao ficticia e a validacao Terraform sem backend. Corrija apenas diagnosticos reais; nao reformate o repositorio nem remova imports com efeitos sem testar.
5. Em uma edicao separada no guia `/home/matheus/projetos/comandos_classicos_python/README.md`, adicione, apos a secao de extracao de funcoes, o seguinte texto:

> **Separação por responsabilidade:** mantenha a função pública como ponto de entrada e deixe nela a sequência das etapas. Separe validação pura, aplicação de padrões e operações com efeitos externos quando forem responsabilidades distintas. Validação pura recebe dados e parâmetros explícitos, não consulta o ambiente nem serviços e não altera a entrada. Quando um fluxo recebe várias ações, cada ação pode ter sua própria função, desde que sejam preservados o comportamento padrão, as transações e a ordem dos efeitos. Use uma `dataclass` tipada quando várias etapas realmente compartilham estado. Prefira cláusulas de guarda para reduzir aninhamento, mas não extraia funções apenas para atender a uma contagem de linhas.

## 5. Executar a bateria final e recompilar

1. Rode a suite completa no perfil ficticio. Em seguida, execute os testes de interface sob Xvfb para comprovar que nao foram pulados por falta de display. Rode Ruff com a mesma versao do CI, valide a sintaxe Bash e o Terraform sem backend:

   ```bash
   AWS_EC2_METADATA_DISABLED=true PYTHONDONTWRITEBYTECODE=1 \
     .venv/bin/python -m unittest discover -s tests -v
   AWS_EC2_METADATA_DISABLED=true PYTHONDONTWRITEBYTECODE=1 xvfb-run -a .venv/bin/python \
     -m unittest discover -s tests -p test_interface_full.py -v
   ruff check --select E9,F .
   bash -n scripts/empacotar_linux.sh
   terraform -chdir=infra/aws init -backend=false -lockfile=readonly
   terraform -chdir=infra/aws validate
   git diff --check
   ```

   Use um diretorio `TF_DATA_DIR` temporario para o Terraform; o binario equivalente em `.tools/terraform` tambem pode ser usado. Nao rode `plan` com estado remoto nem `apply`.

2. Aplique o schema versionado a um MySQL descartavel acessivel apenas no ambiente de teste. Simule dois clientes disputando o mesmo lock, uma finalizacao com proprietario incorreto e uma falha de carga. Confira estado, auditoria e watermark diretamente no banco de teste. Remova apenas os recursos descartaveis criados para a verificacao.
3. Confira o contrato dos handlers, os nomes dos modulos e a lista de arquivos no ZIP de runtime e nos contextos Docker. Teste o preparo dos contextos sem publicar imagens. Verifique que nao houve mudancas em infraestrutura, scripts de empacotamento ou schemas.
4. **Recompile apenas depois dos testes.** O empacotador exige confirmacao do MySQL de controle. Use uma copia descartavel do repositorio com `.env` criado a partir do exemplo, referencias ficticias e MySQL descartavel. Simule STS e Secrets Manager em endpoints de loopback com respostas limitadas a identidade ficticia e credenciais do MySQL descartavel. Use ambiente limpo, sem perfis reais, sem IMDS e com acesso externo a AWS e a bancos bloqueado durante a preparacao. Deixe as dependencias e o provider Terraform preparados antes desse isolamento.
5. Confirme que os endpoints e o banco descartavel respondem e que nao existe caminho alternativo para recursos reais. Em um terminal interativo, execute `./scripts/empacotar_linux.sh`. Digite `SIM` somente se o nome do banco e a conta exibidos forem os ficticios. Nao altere nem desative a etapa para forcar um build verde. Se nao for possivel garantir o isolamento, nao compile contra o ambiente real: registre a recompilacao como pendente e a causa exata.
6. Confirme que `dist/bifrost` foi gerado pelo build atual. Use `pyi-archive_viewer -r -l dist/bifrost` para conferir o SQL MySQL e os modulos esperados. Abra o binario com configuracao ficticia e, se necessario, Xvfb; verifique que a janela inicial abre e encerre o processo sem publicar. Nao confunda esse teste com execucao ponta a ponta na AWS.

## 6. Aceite e entrega

| Funcao publica | Linhas antes | Ramos antes | Aninhamento antes | Linhas depois | Ramos depois | Aninhamento depois |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `publicar_pipeline` | 751 | 113 | 5 | A medir | A medir | A medir |
| `processar_evento` | 422 | 67 | 6 | A medir | A medir | A medir |
| `executar_full` | 316 | 43 | 7 | A medir | A medir | A medir |

- Meca por AST, do `def` ate `end_lineno`. Conte `If`, `For`, `While`, `ExceptHandler`, `match_case` e `IfExp` como ramos. Para profundidade, conte `If`, `For`, `While`, `Try`, `ExceptHandler`, `With` e `Match`, sem contar `elif` como nivel adicional. Use o mesmo criterio antes e depois e reporte tambem os maiores helpers novos para mostrar onde a complexidade ficou.
- A meta e que as funcoes refatoradas e os helpers novos tenham ate cerca de 80 linhas e profundidade maxima de quatro. Se cumprir a meta exigir alterar uma transacao, uma compensacao ou a ordem dos efeitos, preserve o comportamento e documente a excecao.
- Interrompa a etapa em curso se mudar SQL, retorno, erro relevante, ordem de chamada, lock, lease, watermark, auditoria ou recuperacao. Identifique a primeira divergencia e corrija a extracao. Se o comportamento original for ambiguo, nao escolha uma regra nova sem esclarecer a duvida.
- Na entrega, inclua a tabela preenchida, os testes adicionados e seus resultados, os checks do CI validados localmente, os commits locais, o caminho do executavel e as limitacoes. Informe separadamente o que foi simulado, testado em MySQL descartavel e nao executado. Nao faca deploy ou push.

-- MySQL 8. Selecione o banco de controle e pause o pipeline durante a migração.
-- Preencha os quatro parâmetros com a identidade e a seleção vigente.
-- Para seleção automática, informe a lista obtida da descoberta atual da origem.
SET @pipeline_id = NULL;
SET @ambiente = NULL;
SET @schema_origem = NULL;
SET @tabelas_full = JSON_ARRAY();

-- O DDL é separado da transação de preenchimento.
SET @ddl = 'DO 0';
SELECT IF(COUNT(*) = 0,
    'ALTER TABLE tb_bifrost_controle_incremental ADD COLUMN full_enabled BOOLEAN NULL DEFAULT 0 COMMENT ''Indica se a tabela participa do full''',
    'DO 0')
INTO @ddl
FROM information_schema.columns
WHERE table_schema = DATABASE()
  AND table_name = 'tb_bifrost_controle_incremental'
  AND column_name = 'full_enabled';
PREPARE adicionar_coluna FROM @ddl;
EXECUTE adicionar_coluna;
DEALLOCATE PREPARE adicionar_coluna;

START TRANSACTION;

-- Bloqueia o registro do pipeline enquanto a seleção é atualizada.
SELECT pipeline_id, status, block_incremental, lease_until
FROM tb_bifrost_controle_pipeline
WHERE pipeline_id = @pipeline_id AND environment = @ambiente
FOR UPDATE;

SELECT COUNT(*) INTO @pipeline_pausado
FROM tb_bifrost_controle_pipeline
WHERE pipeline_id = @pipeline_id AND environment = @ambiente
  AND status = 'DISABLED'
  AND block_incremental = FALSE
  AND lease_until <= UTC_TIMESTAMP(6)
  AND JSON_UNQUOTE(JSON_EXTRACT(configuration_json, '$.source.schema')) = @schema_origem;

SET @aplicar = @pipeline_pausado = 1
    AND JSON_TYPE(@tabelas_full) = 'ARRAY'
    AND JSON_LENGTH(@tabelas_full) > 0;

-- Tabelas somente full também podem precisar de uma linha no controle.
INSERT INTO tb_bifrost_controle_incremental
    (pipeline_id, environment, source_schema, table_name, decision,
     watermark_column, changed_by, changed_at, full_enabled)
SELECT @pipeline_id, @ambiente, @schema_origem, selecao.nome, 'SOMENTE_FULL',
       NULL, 'migracao_full_enabled', UTC_TIMESTAMP(6), TRUE
FROM JSON_TABLE(@tabelas_full, '$[*]' COLUMNS (
    nome VARCHAR(128) PATH '$' ERROR ON EMPTY ERROR ON ERROR
)) AS selecao
WHERE @aplicar
ON DUPLICATE KEY UPDATE full_enabled = TRUE;

UPDATE tb_bifrost_controle_incremental
SET full_enabled = FALSE
WHERE @aplicar
  AND pipeline_id = @pipeline_id
  AND environment = @ambiente
  AND source_schema = @schema_origem
  AND JSON_CONTAINS(@tabelas_full, JSON_QUOTE(table_name)) = 0;

SELECT @aplicar AS selecao_aplicada_na_transacao, JSON_LENGTH(@tabelas_full) AS tabelas_esperadas;
SELECT table_name
FROM tb_bifrost_controle_incremental
WHERE pipeline_id = @pipeline_id AND environment = @ambiente
  AND source_schema = @schema_origem AND full_enabled = TRUE
ORDER BY table_name;

-- Execute interativamente. Após conferir os nomes, substitua ROLLBACK por COMMIT.
ROLLBACK;

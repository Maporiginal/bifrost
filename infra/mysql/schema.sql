-- Executar com o banco de controle selecionado no cliente MySQL.
CREATE TABLE IF NOT EXISTS `tb_bifrost_controle_pipeline` (
    pipeline_id VARCHAR(63) NOT NULL,
    environment VARCHAR(16) NOT NULL,
    configuration_json JSON NOT NULL,
    status VARCHAR(20) NOT NULL,
    interval_minutes INT UNSIGNED NULL,
    last_incremental_at DATETIME(6) NULL,
    last_scheduled_incremental_at DATETIME(6) NULL,
    last_scheduled_incremental_attempt_at DATETIME(6) NULL,
    last_full_at DATETIME(6) NULL,
    lock_mode VARCHAR(20) NOT NULL DEFAULT 'NONE',
    owner_execution_id CHAR(36) NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    lease_until DATETIME(6) NOT NULL DEFAULT '1970-01-01 00:00:00',
    block_incremental BOOLEAN NOT NULL DEFAULT FALSE,
    full_request_id CHAR(36) NULL,
    full_request_lease_until DATETIME(6) NULL,
    lock_updated_at DATETIME(6) NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (pipeline_id, environment),
    KEY ix_ingestao_pipeline_full_reserva (full_request_id, full_request_lease_until)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;

CREATE TABLE IF NOT EXISTS `tb_bifrost_controle_tabela_estado` (
    pipeline_id VARCHAR(63) NOT NULL,
    environment VARCHAR(16) NOT NULL,
    source_schema VARCHAR(128) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    published_until DATETIME(6) NULL,
    execution_id CHAR(36) NULL,
    allow_empty_full BOOLEAN NOT NULL DEFAULT FALSE,
    changed_by VARCHAR(255) NULL,
    change_reason VARCHAR(1000) NULL,
    changed_at DATETIME(6) NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (pipeline_id, environment, source_schema, table_name)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;

CREATE TABLE IF NOT EXISTS `tb_bifrost_controle_incremental` (
    pipeline_id VARCHAR(63) NOT NULL,
    environment VARCHAR(16) NOT NULL,
    source_schema VARCHAR(128) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    decision VARCHAR(20) NOT NULL,
    watermark_column VARCHAR(128) NULL,
    changed_by VARCHAR(255) NOT NULL,
    changed_at DATETIME(6) NOT NULL,
    initialized_at DATETIME(6) NULL,
    full_execution_id CHAR(36) NULL,
    full_enabled BOOLEAN NULL DEFAULT 0 COMMENT 'Indica se a tabela participa do full',
    PRIMARY KEY (pipeline_id, environment, source_schema, table_name),
    CONSTRAINT chk_bifrost_incremental_decision CHECK (
      (decision = 'INCREMENTAL' AND watermark_column IS NOT NULL AND watermark_column <> '')
      OR (decision IN ('SOMENTE_FULL', 'PENDENTE') AND watermark_column IS NULL)
    )
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;

CREATE TABLE IF NOT EXISTS `tb_bifrost_auditoria_resultado` (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    record_type VARCHAR(12) NOT NULL DEFAULT 'EXECUTION',
    execution_id CHAR(36) NULL,
    parent_execution_id BIGINT UNSIGNED NULL,
    pipeline_id VARCHAR(63) NULL,
    environment VARCHAR(16) NULL,
    execution_mode VARCHAR(20) NULL,
    source_schema VARCHAR(128) NULL,
    table_name VARCHAR(128) NULL,
    status VARCHAR(20) NOT NULL,
    incremental_eligible BOOLEAN NULL,
    decision_reason TEXT NULL,
    rows_extracted BIGINT UNSIGNED NULL,
    rows_published BIGINT UNSIGNED NULL,
    started_at DATETIME(6) NULL,
    finished_at DATETIME(6) NULL,
    error_message TEXT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_ingestao_execution_id (execution_id),
    UNIQUE KEY uk_ingestao_execucao_tabela (parent_execution_id, source_schema, table_name),
    KEY ix_ingestao_pipeline_inicio (pipeline_id, started_at),
    KEY ix_ingestao_parent (parent_execution_id),
    CONSTRAINT fk_ingestao_resultado_execucao FOREIGN KEY (parent_execution_id)
      REFERENCES `tb_bifrost_auditoria_resultado` (id),
    CONSTRAINT chk_ingestao_resultado_tipo CHECK (
      (record_type = 'EXECUTION' AND execution_id IS NOT NULL AND parent_execution_id IS NULL
        AND pipeline_id IS NOT NULL AND environment IS NOT NULL AND execution_mode IS NOT NULL)
      OR
      (record_type = 'TABLE' AND execution_id IS NULL AND parent_execution_id IS NOT NULL
        AND source_schema IS NOT NULL AND table_name IS NOT NULL)
    )
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;

CREATE TABLE IF NOT EXISTS `tb_bifrost_auditoria_evento` (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    execution_id BIGINT UNSIGNED NOT NULL,
    table_execution_id BIGINT UNSIGNED NULL,
    event_type VARCHAR(50) NOT NULL,
    message TEXT NOT NULL,
    details JSON NULL,
    occurred_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    KEY ix_ingestao_evento_execucao (execution_id, occurred_at),
    KEY ix_ingestao_evento_tabela (table_execution_id),
    CONSTRAINT fk_ingestao_evento_execucao FOREIGN KEY (execution_id)
      REFERENCES `tb_bifrost_auditoria_resultado` (id),
    CONSTRAINT fk_ingestao_evento_tabela FOREIGN KEY (table_execution_id)
      REFERENCES `tb_bifrost_auditoria_resultado` (id)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs;

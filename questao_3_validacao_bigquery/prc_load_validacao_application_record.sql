
#CÓDIGO GCP:
# CRIAÇÃO DA PROCEDURE: 
    
CREATE OR REPLACE PROCEDURE `credito_pf.prc_load_validacao_application_record`(
    IN p_dataset_origem STRING,
    IN p_tabela_local STRING,
    IN p_tabela_gcp STRING,
    IN p_tabela_destino STRING
)
BEGIN
  /*
    Procedure: prc_load_validacao_application_record
    Objetivo: Comparar a base de aplicações de crédito do ambiente on-premise (Local)
              com a nova ingestão no GCP, consolidando divergências volumétricas,
              de chave primária, de domínio/formatação e de regra de negócio
              em uma única tabela de auditoria.
  */

  DECLARE v_sql STRING;

  SET v_sql = FORMAT("""
    CREATE OR REPLACE TABLE `%s.%s` AS
--retira duplicados da base local
    WITH base_local_dedup AS (
      SELECT *
      FROM `%s.%s`  --p_tabela_local 
      QUALIFY ROW_NUMBER() OVER (PARTITION BY ID ORDER BY ID) = 1
    ),
--retira duplicados da base do gcp
    base_gcp_dedup AS (
      SELECT *
      FROM `%s.%s` --p_tabela_destino
      QUALIFY ROW_NUMBER() OVER (PARTITION BY ID ORDER BY ID) = 1
    ),

    -- 1. Registros presentes na base Local mas ausentes no GCP (Perda de dados)
    inconsistencias_ausentes AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'INTEGRIDADE_VOLUMETRICA' AS categoria_inconsistencia,
        'CRITICO' AS nivel_criticidade_credito,
        'ID_AUSENTE_NO_GCP' AS tipo_divergencia,
        'ALL_COLUMNS' AS coluna_afetada,
        CAST(l.ID AS STRING) AS valor_base_local,
        'REGISTRO_NAO_ENCONTRADO' AS valor_base_gcp,
        'Registro existente no on-premise não foi ingerido no GCP (perda de histórico)' AS descricao_negocio
      FROM `%s.%s` l  -- --p_tabela_local
      LEFT JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE g.ID IS NULL
    ),

    -- 2. Registros duplicados no GCP (Quebra de unicidade da chave ID)
    inconsistencias_duplicados AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        g.ID AS id_cliente,
        'UNICIDADE_CHAVE' AS categoria_inconsistencia,
        'CRITICO' AS nivel_criticidade_credito,
        'ID_DUPLICADO_NO_GCP' AS tipo_divergencia,
        'ID' AS coluna_afetada,
        '1 ocorrencia' AS valor_base_local,
        CONCAT(CAST(COUNT(*) AS STRING), ' ocorrencias') AS valor_base_gcp,   --mostrar quantas ocorrencias são 
        'ID duplicado na carga do GCP' AS descricao_negocio
      FROM `%s.%s` g   --p_tabela_destino
      GROUP BY g.ID
      HAVING COUNT(*) > 1  --se maior que 1, tem duplicados 
    ),

    -- 3. Divergência de Renda Total (Multiplicada por 100 no GCP)
    inconsistencias_renda AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'REGRA_DE_NEGOCIO' AS categoria_inconsistencia,
        'CRITICO' AS nivel_criticidade_credito,
        'DIVERGENCIA_ESCALA_RENDA' AS tipo_divergencia,
        'AMT_INCOME_TOTAL' AS coluna_afetada,
        CAST(l.AMT_INCOME_TOTAL AS STRING) AS valor_base_local,
        CAST(g.AMT_INCOME_TOTAL AS STRING) AS valor_base_gcp,
        'Renda gravada com fator 100x maior no GCP (erro de escala decimal)' AS descricao_negocio
      FROM base_local_dedup l
      INNER JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE COALESCE(l.AMT_INCOME_TOTAL, -1) <> COALESCE(g.AMT_INCOME_TOTAL, -1)  --compara se a renda da base local esta diferente da renda do gcp MAS COM UM AJUSTE CONTRA CAMPOS VAZIOS, como nao da pra comparar um campo de numero com nulo, substituimos temporariamente por -1 
    ),

    -- 4. Divergência de Sinal em DAYS_BIRTH (Negativo no Local vs Positivo no GCP)
    inconsistencias_idade AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'TRANSFORMACAO_CAMPO' AS categoria_inconsistencia,
        'ALTO' AS nivel_criticidade_credito,
        'SINAL_INVERTIDO_DAYS_BIRTH' AS tipo_divergencia,
        'DAYS_BIRTH' AS coluna_afetada,
        CAST(l.DAYS_BIRTH AS STRING) AS valor_base_local,
        CAST(g.DAYS_BIRTH AS STRING) AS valor_base_gcp,
        'Idade em dias gravada com sinal positivo no GCP, base local usa negativos' AS descricao_negocio
      FROM base_local_dedup l
      INNER JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE COALESCE(l.DAYS_BIRTH, 0) != COALESCE(g.DAYS_BIRTH, 0) --Se na base local era -12000 e no GCP veio NULL, o COALESCE transforma o NULL em 0
    ),

    -- 5. Nulos indevidos na flag de telefone comercial (FLAG_WORK_PHONE)
    inconsistencias_work_phone AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'QUALIDADE_DADOS' AS categoria_inconsistencia,
        'ALTO' AS nivel_criticidade_credito,
        'NULO_INDEVIDO_FLAG_BINARIA' AS tipo_divergencia,
        'FLAG_WORK_PHONE' AS coluna_afetada,
        CAST(l.FLAG_WORK_PHONE AS STRING) AS valor_base_local,
        COALESCE(CAST(g.FLAG_WORK_PHONE AS STRING), 'NULL') AS valor_base_gcp,
        'Flag binária (0/1) carregada como NULL no GCP' AS descricao_negocio
      FROM base_local_dedup l
      INNER JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE COALESCE(CAST(l.FLAG_WORK_PHONE AS STRING), 'NULL') != COALESCE(CAST(g.FLAG_WORK_PHONE AS STRING), 'NULL')  --aqui nao posso usar o 0 igual no inconsistencias_idade, pq o campo de erro é uma flag .. entao substituimos por NULL
    ),

    -- 6. Padronização de Domínio em Gênero (M/F vs Male/Female)
    inconsistencias_genero AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'PADRONIZACAO_DOMINIO' AS categoria_inconsistencia,
        'MEDIO' AS nivel_criticidade_credito,
        'DE_PARA_DOMINIO_ALTERADO' AS tipo_divergencia,
        'CODE_GENDER' AS coluna_afetada,
        COALESCE(l.CODE_GENDER, 'NULL') AS valor_base_local,
        COALESCE(g.CODE_GENDER, 'NULL') AS valor_base_gcp,
        'Alteração da sigla (M/F) para texto (Male/Female).' AS descricao_negocio
      FROM base_local_dedup l
      INNER JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE COALESCE(l.CODE_GENDER, 'NULL') != COALESCE(g.CODE_GENDER, 'NULL')
    ),

    -- 7. Tratamento de Nulos em Ocupação (NULL no local vs 'Without Occupation' no GCP)
    inconsistencias_ocupacao AS (
      SELECT
        CURRENT_TIMESTAMP() AS dt_execucao_validacao,
        l.ID AS id_cliente,
        'TRATAMENTO_NULOS' AS categoria_inconsistencia,
        'BAIXO' AS nivel_criticidade_credito,
        'IMPUTACAO_TEXTO_EM_NULO' AS tipo_divergencia,
        'OCCUPATION_TYPE' AS coluna_afetada,
        COALESCE(l.OCCUPATION_TYPE, 'NULL') AS valor_base_local,
        COALESCE(g.OCCUPATION_TYPE, 'NULL') AS valor_base_gcp,
        'Valores nulos na base local foram preenchidos com "Without Occupation no GCP"' AS descricao_negocio
      FROM base_local_dedup l
      INNER JOIN base_gcp_dedup g ON l.ID = g.ID
      WHERE COALESCE(l.OCCUPATION_TYPE, 'NULL') != COALESCE(g.OCCUPATION_TYPE, 'NULL')
    )

    SELECT * FROM inconsistencias_ausentes
    UNION ALL
    SELECT * FROM inconsistencias_duplicados
    UNION ALL
    SELECT * FROM inconsistencias_renda
    UNION ALL
    SELECT * FROM inconsistencias_idade
    UNION ALL
    SELECT * FROM inconsistencias_work_phone
    UNION ALL
    SELECT * FROM inconsistencias_genero
    UNION ALL
    SELECT * FROM inconsistencias_ocupacao
  """,
  p_dataset_origem, p_tabela_destino,
  p_dataset_origem, p_tabela_local,
  p_dataset_origem, p_tabela_gcp,
  p_dataset_origem, p_tabela_local,
  p_dataset_origem, p_tabela_gcp
  );

  EXECUTE IMMEDIATE v_sql;
END;



#EXECUÇÃO DA PROCEDURE:
    
CALL `credito_pf.prc_load_validacao_application_record`(
  'credito_pf',                      --diretorio origem 
  'application_record_local',        --base local - que fiz upload 
  'application_record_gcp',          --base gcp - que fiz upload
  'tb_inconsistencias_migracao_gcp'  --tabela criada com incosistencias 
);

SELECT
  nivel_criticidade_credito,
  tipo_divergencia,
  coluna_afetada,
  COUNT(*) AS qtd_registros_afetados
FROM `credito_pf.tb_inconsistencias_migracao_gcp`
GROUP BY 1, 2, 3
ORDER BY qtd_registros_afetados DESC;









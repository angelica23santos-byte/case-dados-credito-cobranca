-- Criação da tabela de indicadores conforme especificação (2 colunas)
DROP TABLE IF EXISTS tb_indicadores_marketing;

CREATE TABLE tb_indicadores_marketing (
    nm_indicador TEXT PRIMARY KEY,
    vlr_indicador REAL
);
 
-- Popula os 4 indicadores relevantes para Marketing e Produto
INSERT INTO tb_indicadores_marketing (nm_indicador, vlr_indicador)

-- 1. % da base que atua em TI / Engenharia e possui menos de 40 anos
SELECT
    'pct_profissionais_ti_menor_40' AS nm_indicador,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN (
                    LOWER(p.department) IN ('information technology', 'engineering')
                    OR LOWER(p.job_title) LIKE '%developer%'
                    OR LOWER(p.job_title) LIKE '%engineer%'
                    OR LOWER(p.job_title) LIKE '%software%'
                )
                AND u.age < 40
                THEN 1 ELSE 0
            END
        ) / COUNT(*),
        2
    ) AS vlr_indicador
FROM users u
INNER JOIN user_professional p ON u.user_id = p.user_id

UNION ALL

-- 2. Total de usuários cadastrados na base
SELECT
    'qtd_total_usuarios' AS nm_indicador,
    COUNT(*) AS vlr_indicador
FROM users

UNION ALL

-- 3. Idade média geral dos usuários da plataforma
SELECT
    'media_idade_usuarios' AS nm_indicador,
    ROUND(AVG(age), 1) AS vlr_indicador
FROM users

UNION ALL

-- 4. % de usuários em cargos de liderança (Manager, Director, VP, Chief)
SELECT
    'pct_cargos_lideranca' AS nm_indicador,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN LOWER(p.job_title) LIKE '%manager%'
                  OR LOWER(p.job_title) LIKE '%director%'
                  OR LOWER(p.job_title) LIKE '%vp%'
                  OR LOWER(p.job_title) LIKE '%chief%'
                THEN 1 ELSE 0
            END
        ) / COUNT(*),
        2
    ) AS vlr_indicador
FROM users u
INNER JOIN user_professional p ON u.user_id = p.user_id;

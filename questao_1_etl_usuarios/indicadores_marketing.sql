INFORMAÇÕES: 
# Demográfico: age (idade), gender (gênero), birthDate (data de nascimento), role (perfil: admin, moderator, user).
# Geográfico (address): city (cidade), state (estado), stateCode, country.
# Profissional (company): name (empresa), department (departamento: Engineering, Sales, Support, Marketing, Product Management, Human Resources, Legal, Accounting, Services, Business Development, Research and Development), title (cargo).
# Financeiro / Bancário (bank): cardType (bandeira do cartão: Visa, Mastercard, American Express, JCB, Diners Club, etc.), currency (moeda: USD, EUR, BRL, etc.), cardExpire (validade do cartão).

    
#CRIA A TABELA CONFORME O QUE PEDE NA QUESTÃO 1p2, uma base com apenas dois indicadores:
DROP TABLE IF EXISTS tb_indicadores_marketing;

CREATE TABLE tb_indicadores_marketing (
    nm_indicador TEXT PRIMARY KEY,
    vlr_indicador REAL
);

#INSERE/POPULA OS INDICADORES
INSERT INTO tb_indicadores_marketing (nm_indicador, vlr_indicador)

    
#INDICADOR 1: % da base que atua em TI e tem menos de 40 anos / total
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

    
#INDICADOR 2: TOTAL DE USUARIOS CADASTRADOS
SELECT
    'qtd_total_usuarios' AS nm_indicador,
    COUNT(*) AS vlr_indicador
FROM users

UNION ALL

    
 #INDICADOR 3: IDADE MÉDIA DOS USUÁRIOS DA PLATAFORMA 
SELECT
    'media_idade_usuarios' AS nm_indicador,
    ROUND(AVG(age), 1) AS vlr_indicador
FROM users

UNION ALL

    
#INDICADOR 4: % DE USUARIOS EM CARGOS DE LIDERANÇA (Manager, Director, VP, Chief)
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




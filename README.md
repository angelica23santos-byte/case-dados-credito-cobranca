# Desafio Técnico: Especialista de Dados I - Crédito e Cobrança PF

Este repositório contém a resolução completa do desafio técnico para a posição de **Especialista de Dados I (Crédito e Cobrança PF)**, abrangendo ingestão e modelagem relacional com Python/SQLite, orquestração de pipelines com Apache Airflow e auditoria/qualidade de dados na migração on-premise para BigQuery (GCP).

---

## Estrutura do Repositório

```text
├── questao_1_etl_usuarios/
│   ├── etl_users.py                              # Extração da API DummyJSON e carga relacional em SQLite
│   └── indicadores_marketing.sql                 # Criação e carga da tabela de indicadores de negócio
├── questao_2_airflow/
│   └── dag_regua_cobranca.py                     # DAG Airflow para orquestração diária da Régua de Cobrança
├── questao_3_validacao_bigquery/
│   └── prc_load_validacao_application_record.sql # Procedure BigQuery para auditoria da migração Local vs. GCP
└── README.md                                     # Documentação técnica e análise de negócio

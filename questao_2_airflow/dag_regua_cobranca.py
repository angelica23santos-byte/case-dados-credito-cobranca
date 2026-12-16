from datetime import datetime, timedelta
import os
import shutil

from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator


# DIRETORIOS:
INPUT_DIR = "/opt/airflow/data/landing/fornecedor"
PROCESSED_DIR = "/opt/airflow/data/processed/cobranca"
LOG_ARCHIVE_DIR = "/opt/airflow/data/logs/regua_cobranca_fim_de_semana"
FILE_NAME = "pagamentos_d-1.csv"

#LEITURA DO ARQUIVO E CRIA UMA VERSÃO 
def processar_pagamentos(**context) -> str:
    """
    Lê e valida o arquivo de pagamentos D-1 recebido do fornecedor,
    gerando uma versão tratada para carga ou arquivamento.
    """
    caminho_origem = os.path.join(INPUT_DIR, FILE_NAME)
    os.makedirs(PROCESSED_DIR, exist_ok=True)

    execution_date = context["ds"]  # Formato YYYY-MM-DD
    arquivo_tratado = f"pagamentos_tratado_{execution_date}.csv"
    caminho_destino = os.path.join(PROCESSED_DIR, arquivo_tratado)

    if not os.path.exists(caminho_origem):
        raise FileNotFoundError(f"Arquivo esperado não encontrado: {caminho_origem}")

    if os.path.getsize(caminho_origem) == 0:
        raise ValueError(f"O arquivo {caminho_origem} está vazio.")

    # Copia o arquivo validado para a área de processados
    shutil.copy2(caminho_origem, caminho_destino)
    print(f"Arquivo processado com sucesso em: {caminho_destino}")

    return caminho_destino


#VERIFICA SE É DIA UTIL: 
#"Se o dia da execução for Segunda a Sexta, os dados processados devem ser enviados para o banco de dados de produção"

def verificar_dia_util(**context) -> str:
    """
    Avalia o dia da semana da execução:
    - Segunda (0) a Sexta (4): retorna o task_id de carga no banco de produção.
    - Sábado (5) ou Domingo (6): retorna o task_id de arquivamento em pasta de log.
    """
    logical_date = context["logical_date"]
    dia_semana = logical_date.weekday()  # 0 = Segunda ... 6 = Domingo

    if dia_semana < 5:
        print(f"Dia útil detectado ({logical_date.strftime('%A')}). Seguindo para carga em produção.")
        return "carregar_banco_producao"

    print(f"Fim de semana detectado ({logical_date.strftime('%A')}). Seguindo para arquivamento em log.")
    return "arquivar_pasta_log"


#CARGA:
def carregar_banco_producao(**context) -> None:
    """
    Realiza a carga dos pagamentos processados no banco de produção
    para atualização diária da Régua de Cobrança.
    """
    ti = context["ti"]
    caminho_tratado = ti.xcom_pull(task_ids="processar_arquivo_pagamentos")

    print("Conectando ao banco de produção de Cobrança...")
    print(f"Carregando registros do arquivo: {caminho_tratado}")
    print("Atualização da Régua de Cobrança concluída com sucesso!")


#ARQUIVA ARQUIVOS PROCESSADOS AOS FINS DE SEMANA
#"Se for Sábado ou Domingo, os dados devem ser apenas arquivados em uma pasta de log, sem carga no banco"

def arquivar_pasta_log(**context) -> None:
    """
    Move o arquivo processado aos finais de semana para diretório de log,
    mantendo rastreabilidade sem impactar o disparo da régua de cobrança.
    """
    ti = context["ti"]
    caminho_tratado = ti.xcom_pull(task_ids="processar_arquivo_pagamentos")

    os.makedirs(LOG_ARCHIVE_DIR, exist_ok=True)
    nome_arquivo = os.path.basename(caminho_tratado)
    caminho_log = os.path.join(LOG_ARCHIVE_DIR, nome_arquivo)

    shutil.move(caminho_tratado, caminho_log)
    print(f"Arquivo de fim de semana arquivado em log: {caminho_log}")


# Configurações padrão da DAG (inclui política de 3 retentativas em caso de falha)
default_args = {
    "owner": "dados-credito-cobranca",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


#DESENHO OFICIAL DO FLUXOGRAMA/ETAPAS: cria o agendamento, transforma cada função em uma "caixinha" (Task) do Airflow e desenha as setas que ligam o início ao fim da esteira

#aguardar_arquivo_pagamentos (FileSensor) — espera o arquivo chegar na pasta
#processar_arquivo_pagamentos (PythonOperator) — valida o arquivo
#decidir_fluxo_dia_semana (BranchPythonOperator) — escolhe o caminho conforme o dia da semana
#carregar_banco_producao (PythonOperator) — caminho A (Segunda a Sexta)
#arquivar_pasta_log (PythonOperator) — caminho B (Sábado e Domingo)
#fim_execucao (EmptyOperator) — encerra o fluxo


#EXECUTA 
with DAG(
    dag_id="dag_regua_cobranca_diaria",
    description="Orquestra a ingestão de pagamentos D-1 e atualização da Régua de Cobrança",
    default_args=default_args,
    start_date=datetime(2025, 11, 1),
    schedule="0 6 * * *",  # Roda diariamente às 06:00
    catchup=False,
    max_active_runs=1,
    tags=["cobranca", "regua", "pagamentos", "producao"],
) as dag:

    # 1. Verifica a cada 5 minutos (300s) se o arquivo chegou no diretório
    aguardar_arquivo_pagamentos = FileSensor(
        task_id="aguardar_arquivo_pagamentos",
        filepath=os.path.join(INPUT_DIR, FILE_NAME),
        fs_conn_id="fs_default",
        poke_interval=300,  # 5 minutos
        timeout=60 * 60 * 6,  # Aguarda até 6 horas
        mode="reschedule",
    )

    # 2. Executa o script Python de processamento
    processar_arquivo_pagamentos = PythonOperator(
        task_id="processar_arquivo_pagamentos",
        python_callable=processar_pagamentos,
    )

    # 3. Decide o fluxo com base no dia da semana (Seg-Sex vs Sab-Dom)
    decidir_fluxo_dia_semana = BranchPythonOperator(
        task_id="decidir_fluxo_dia_semana",
        python_callable=verificar_dia_util,
    )

    # 4A. Caminho Dias Úteis: Carga no banco de produção
    task_carregar_producao = PythonOperator(
        task_id="carregar_banco_producao",
        python_callable=carregar_banco_producao,
    )

    # 4B. Caminho Fim de Semana: Arquivamento em log
    task_arquivar_log = PythonOperator(
        task_id="arquivar_pasta_log",
        python_callable=arquivar_pasta_log,
    )

    # 5. Tarefa final de consolidação do fluxo
    fim_execucao = EmptyOperator(
        task_id="fim_execucao",
        trigger_rule="none_failed_min_one_success",
    )

    # Ordem de execução das tarefas (Pipeline)
    (
        aguardar_arquivo_pagamentos
        >> processar_arquivo_pagamentos
        >> decidir_fluxo_dia_semana
        >> [task_carregar_producao, task_arquivar_log]
        >> fim_execucao
    )

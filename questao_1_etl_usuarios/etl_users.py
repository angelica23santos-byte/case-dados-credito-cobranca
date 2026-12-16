
#IMPORTAÇÃO:
import sqlite3 #cria e manipula base de dados 
import requests  #acessa links da internet (APIs)

API_URL = "https://dummyjson.com/users?limit=0"  #onde puxamos os dados 
DB_NAME = "usuarios_marketing.db" #nome da base de dados 


#EXTRAÇÃO: vai ao sistema origem e busca os dados 
def extract_users(url: str) -> list[dict]:
    """Consome a API de usuários e retorna a lista de registros."""
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    payload = response.json()
    return payload.get("users", [])


#CRIA AS TABELAS: definindo colunas de cada uma, separou em CADASTRAIS, PROFISSIONAIS, e BANCARIOS 
def create_tables(conn: sqlite3.Connection) -> None:
    """Cria a estrutura relacional normalizada no SQLite."""
    cursor = conn.cursor()

    # Tabela principal de dados cadastrais/demográficos
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            age INTEGER,
            gender TEXT,
            email TEXT,
            city TEXT,
            state TEXT,
            role TEXT
        );
    """)

    # Tabela relacional com os dados profissionais (empresa, cargo e departamento)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS user_professional (
            prof_id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            company_name TEXT,
            department TEXT,
            job_title TEXT,
            FOREIGN KEY (user_id) REFERENCES users (user_id)
        );
    """)

    # Tabela relacional complementar com dados bancários (visão Crédito/Produto)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS user_bank (
            bank_id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            card_type TEXT,
            currency TEXT,
            FOREIGN KEY (user_id) REFERENCES users (user_id)
        );
    """)

    conn.commit()


#GRAVA AS INFO EM CADA UMA DAS BASE DE DADOS:
def load_data(conn: sqlite3.Connection, users: list[dict]) -> None:
    """Processa o JSON aninhado e popula as tabelas relacionais."""
    cursor = conn.cursor()

    # Limpa dados anteriores para garantir idempotência em reexecuções
    cursor.execute("DELETE FROM user_bank;")
    cursor.execute("DELETE FROM user_professional;")
    cursor.execute("DELETE FROM users;")

    for user in users:
        user_id = user.get("id")
        address = user.get("address", {})
        company = user.get("company", {})
        bank = user.get("bank", {})

        cursor.execute(
            """
            INSERT INTO users (user_id, first_name, last_name, age, gender, email, city, state, role)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                user_id,
                user.get("firstName"),
                user.get("lastName"),
                user.get("age"),
                user.get("gender"),
                user.get("email"),
                address.get("city"),
                address.get("state"),
                user.get("role"),
            ),
        )

        cursor.execute(
            """
            INSERT INTO user_professional (user_id, company_name, department, job_title)
            VALUES (?, ?, ?, ?)
            """,
            (
                user_id,
                company.get("name"),
                company.get("department"),
                company.get("title"),
            ),
        )

        cursor.execute(
            """
            INSERT INTO user_bank (user_id, card_type, currency)
            VALUES (?, ?, ?)
            """,
            (
                user_id,
                bank.get("cardType"),
                bank.get("currency"),
            ),
        )

    conn.commit()


#RODAR EFETIVAMENTE - ORQUESTRAÇÃO: 
def run_etl() -> None:
    print("Extraindo dados da API...")
    users = extract_users(API_URL)
    print(f"{len(users)} usuários extraídos com sucesso.")

    with sqlite3.connect(DB_NAME) as conn:
        create_tables(conn)
        load_data(conn, users)
        print(f"Banco '{DB_NAME}' populado com sucesso!")


if __name__ == "__main__":
    run_etl()

from fastapi import FastAPI
import psycopg2
import os

app = FastAPI()
password = os.environ.get("POSTGRES_PASSWORD")
user = os.environ.get("POSTGRES_USER")
db = os.environ.get("POSTGRES_DB")
if not password or not user or not db:
    raise ValueError("Environment variables POSTGRES_PASSWORD, POSTGRES_USER, and POSTGRES_DB must be set.")

@app.get("/")
def read_root():
    return {"Hello": "World"}

@app.post("/create-table/")
def create_table():
    conn = psycopg2.connect(
        dbname=db,
        user=user,
        password=password,
        host="pg",
        port="5432"
    )
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE IF NOT EXISTS test_table (id SERIAL PRIMARY KEY, name VARCHAR(255));")
    conn.commit()
    cursor.close()
    conn.close()
    return {"message": "Table created successfully"}


@app.post("/insert-data/")
def insert(name: str):
    conn = psycopg2.connect(
        dbname=db,
        user=user,
        password=password,
        host="pg",
        port="5432"
    )
    cursor = conn.cursor()
    cursor.execute("INSERT INTO test_table (name) VALUES (%s);", (name,))
    conn.commit()
    cursor.close()
    conn.close()
    return {"message": "Data inserted successfully"}

@app.get("/fetch-data/")
def fetch():
    conn = psycopg2.connect(
        dbname=db,
        user=user,
        password=password,
        host="pg",
        port="5432"
    )
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM test_table;")
    rows = cursor.fetchall()
    print(rows)
    cursor.close()
    conn.close()
    return {"data": rows}

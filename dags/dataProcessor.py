import requests
import json
import datetime
import psycopg2
import os
from dotenv import load_dotenv
from airflow.sdk import Asset, dag, task
from pendulum import datetime as dt
import requests

from model.Cotation import Cotation




class DataProcessor:

    def __init__(self, url: str):
        self.url = url
        self.cotation = Cotation()

    
    def extract_data(self):
        #implementar método para extração de dados

        res = requests.get(self.url)
        data = json.loads(res.text)
        # O endpoint da Coinbase retorna {"data": {...}}
        data = data["data"]
        cotation = {
            "amount": data["amount"],
            "base": data["base"],
            "currency": data["currency"]
        }
        return cotation
 

    def transform_data(self, cotation):
        #implementar método para tratar os dados
        cotation["timestamp"] = datetime.datetime.now()
        return cotation
        

    def save_data(self, cotation):
        load_dotenv()

        try:
            conn = psycopg2.connect(
                    host= os.getenv("DB_HOST"),
                    database=os.getenv("DB_NAME"),
                    user=os.getenv("DB_USER"),
                    password=os.getenv("DB_PASS"),
                    port=os.getenv("DB_PORT") 
                )
        except Exception as e:
            print("Erro na conexão", e)
        cur = conn.cursor()
        cur.execute('INSERT INTO COTACOES (base, currency, amount, time_stamp) VALUES (%s, %s, %s, %s)', (cotation["base"], cotation["currency"], float(cotation["amount"]), cotation["timestamp"]))
        conn.commit()
        conn.close()
        

dp = DataProcessor("https://api.coinbase.com/v2/prices/spot")



@dag(
    start_date=dt(2025, 4, 22),
    schedule="@daily",
)
def dag_btc():
    # Define tasks
    @task
    def extract_data_task():
        cotation = dp.extract_data()
        return cotation
    
    @task
    def transform_data_task(cotation):
        cotation  = dp.transform_data(cotation)
        return cotation

    @task
    def save_data_task(cotation):
        dp.save_data(cotation)

    t1 = extract_data_task()
    t2 = transform_data_task(t1)
    t3 = save_data_task(t2)

    t1 >> t2 >> t3


# Instantiate the DAG
dag_btc()


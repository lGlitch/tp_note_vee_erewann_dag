from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG


def transformer(ti):
    csv = ti.xcom_pull(task_ids='t1')
    totaux = {'FR': 0, 'DE': 0, 'GB': 0, 'ES': 0, 'IT': 0, 'BE': 0}
    for ligne in csv.strip().splitlines()[1:]:
        id, country, request, packet_size = ligne.split(',')
        if country in totaux:
            totaux[country] += int(packet_size)
    return totaux


with DAG(dag_id='httpjsondag'):
    t1 = HttpOperator(
        task_id='t1',
        endpoint='/packets.csv',
        method='GET',
        http_conn_id='httpok'
        )
    t2 = PythonOperator(
        task_id='t2',
        python_callable=transformer
        )
    t3 = SQLExecuteQueryOperator(
        task_id='t3',
        sql="""
            CREATE TABLE IF NOT EXISTS dim_mesure (id SERIAL PRIMARY KEY, nom TEXT UNIQUE);
            CREATE TABLE IF NOT EXISTS dim_pays (id SERIAL PRIMARY KEY, code TEXT UNIQUE);
            CREATE TABLE IF NOT EXISTS fait_packets (
                id_mesure INT REFERENCES dim_mesure(id),
                id_pays INT REFERENCES dim_pays(id),
                valeur INT
            );
            TRUNCATE fait_packets;
            INSERT INTO dim_mesure (nom) VALUES ('packet_size') ON CONFLICT DO NOTHING;

            {% for pays, total in ti.xcom_pull(task_ids='t2').items() %}
            INSERT INTO dim_pays (code) VALUES ('{{ pays }}') ON CONFLICT DO NOTHING;
            INSERT INTO fait_packets
                SELECT m.id, p.id, {{ total }} FROM dim_mesure m, dim_pays p
                WHERE m.nom = 'packet_size' AND p.code = '{{ pays }}';
            {% endfor %}
        """,
        conn_id='dbdwh'
        )
    t1 >> t2 >> t3

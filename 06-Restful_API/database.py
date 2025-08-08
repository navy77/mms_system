import os
import dotenv
from clickhouse_connect import get_client
import psycopg2 

dotenv_file = dotenv.find_dotenv()
dotenv.load_dotenv(dotenv_file, override=True)

client = get_client(
    host=os.environ["CLICKHOUSE_HOST"],
    port=int(os.environ["CLICKHOUSE_PORT"]),
    username=os.environ["CLICKHOUSE_USER"],
    password=os.environ["CLICKHOUSE_PASSWORD"],
    database=os.environ["CLICKHOUSE_DB"]
)


conn_postgres = psycopg2.connect(
                    host=os.environ['POSTGRES_HOST'],
                    database=os.environ['POSTGRES_DB'],
                    user=os.environ['POSTGRES_USER'],
                    password=os.environ['POSTGRES_PASSWORD'],
                    port=int(os.environ['POSTGRES_PORT']))


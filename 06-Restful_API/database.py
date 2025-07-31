import os
import dotenv
from clickhouse_connect import get_client
import psycopg2 
# from pydantic import create_model
# from typing import Optional
# from datetime import datetime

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

# def clickhouse_type_to_py(ch_type: str):
#     ch_type = ch_type.lower()

#     if "int" in ch_type:
#         return Optional[int]
#     if "float" in ch_type:
#         return Optional[float]
#     if "string" in ch_type:
#         return Optional[str]
#     if ch_type.startswith("datetime"):
#         return Optional[datetime]
#     if ch_type.startswith("date"):
#         return Optional[str]
#     return Optional[str]


# def create_model_from_table(table_name: str):
#     result = client.query(f"DESCRIBE TABLE {table_name}")
#     fields = {}
#     for name, ch_type, *_ in result.result_rows:
#         fields[name] = (clickhouse_type_to_py(ch_type), None)
#     return create_model(f"{table_name}_Model", **fields)

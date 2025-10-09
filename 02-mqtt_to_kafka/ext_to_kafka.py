import pymssql
import psycopg2
import pandas as pd
import os
import dotenv
import json
from confluent_kafka import Producer
import time
import logging
import warnings

# Database class for connnecting and executing queries
class Database:
    def __init__(self, db_type='postgresql'):
        self.logger = logging.getLogger(__name__)
        dotenv.load_dotenv()
        warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")

    # Connect Postgres 
    def conn_postgres(self):
        try:
            return  psycopg2.connect(
                    host=os.environ['POSTGRES_HOST'],
                    database=os.environ['POSTGRES_DB'],
                    user=os.environ['POSTGRES_USER'],
                    password=os.environ['POSTGRES_PASSWORD'],
                    port=int(os.environ['POSTGRES_PORT'])
                )
        except Exception as e:
            self.logger.error(f"Error connnect to postgres: {e}")
            raise

    # Connect Msssql 
    def conn_mssql(self):
        try:
            return  pymssql.connect(
                    server=os.environ['MSSQL_HOST'],
                    user=os.environ['MSSQL_USER'],
                    password=os.environ['MSSQL_PASSWORD'],
                    database=os.environ['MSSQL_DATABASE']
                )
        except Exception as e:
            self.logger.error(f"Error connnect to mssql: {e}")
            raise

    # Execute a query postgres Data and return the result as a pandas DataFrame
    def execute_progquery(self, query):
        conn_pg = None
        try:
            conn_pg = self.conn_postgres()
            df = pd.read_sql_query(query, conn_pg)
            conn_pg.close()
            return df
        except Exception as e:
            self.logger.error(f"Error executing query: {e}")
            raise
        finally:
            if conn_pg is not None:
                conn_pg.close()
    # Execute a query SQL Server Data and return the result as a pandas DataFrame
    def execute_sqlquery(self, query):
        conn_sql = None
        try:
            conn_sql = self.conn_mssql()
            df = pd.read_sql_query(query, conn_sql)
            conn_sql.close()
            return df
        except Exception as e:
            self.logger.error(f"Error executing query: {e}")
            raise
        finally:
            if conn_sql is not None:
                conn_sql.close()
    
class ExtToKafka:
    def __init__(self):
        dotenv.load_dotenv()

        self.partition_0 = os.environ["PARTITION_0"]
        self.partition_1 = os.environ["PARTITION_1"]
        self.partition_2 = os.environ["PARTITION_2"]
        self.partition_3 = os.environ["PARTITION_3"]
        self.partition_4 = os.environ["PARTITION_4"]

        self.kafka_partition_map()

        self.kafka_server = os.environ["KAFKA_SERVER"]
        self.producer = Producer({
            'bootstrap.servers': self.kafka_server
        })
  
        logging.basicConfig(
            filename='log/ext_to_kafka.log',
            filemode="a",
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )

    def kafka_producer(self):
            time.sleep(20)    
            try:
                query_pg = f"SELECT div_name, process, project_id FROM project_tb"
                ext_query = f"SELECT * FROM external_tb"
                ext_query_pg = f"SELECT * FROM external_col_tb"
            
                df_pg= Database().execute_progquery(query_pg)
                df_ext_query = Database().execute_progquery(ext_query)
                df_ext_pg = Database().execute_progquery(ext_query_pg)
                
                if df_ext_query.empty:
                    print("No project found in external_tb, exit")
                    logging.info("No project found in external_tb, exit")
                    return
                    
                # Find all project_id from external_tb
                project_ids = df_ext_query["project_id"].unique()
                for project_id in project_ids:
                    # project_tb
                    df_pg_cp = df_pg.copy()
                    df_pg_gen = df_pg_cp[df_pg_cp["project_id"] == project_id]
                    if df_pg_gen.empty:
                        print(f"Project ID {project_id} not found in project_tb, skip")
                        logging.info(f"Project ID {project_id} not found in project_tb, skip")
                        continue # skip to the next project if not found
    
                    # prepare data to producer to Kafka server
                    div_name, process = df_pg_gen[["div_name", "process"]].iloc[0]
                    prefix = f"ext/{div_name}/{process}/"

                    # external_tb
                    external_tb = df_ext_query.query("project_id == @project_id").iloc[0]["external_tb"]

                    # Check external_tb exists in MSSQL database
                    try:
                        query_mssql = f"SELECT * FROM {external_tb}"
                        df_mssql = Database().execute_sqlquery(query_mssql)
                    except Exception as e:
                        print(f"Query error for project {project_id} (table {external_tb}): {e}")
                        logging.error(f"Query error for project {project_id} (table {external_tb}): {e}")
                        continue  # Skip to the next project if the table does not exist

                    # external_col_tb
                    df_ext_pgcp = df_ext_pg.copy()
                    df_ext_pggen = df_ext_pgcp[df_ext_pgcp["project_id"] == project_id]
                    if df_ext_pggen.empty:
                        print(f"Project ID {project_id} not found in external_col_tb, skip")
                        logging.warning(f"Project ID {project_id} not found in external_col_tb, skip")
                        continue
                    external_col = df_ext_pggen.set_index("external_col_id")["external_col"].to_dict()   

                    if df_mssql.empty:
                        print(f"No data in {external_tb} for project {project_id}")
                        logging.warning(f"No data in {external_tb} for project {project_id}")
                        continue  
                    df_mssql = df_mssql.drop_duplicates(subset=['mc_no'], keep='last')
                    # summarize columns to insert to Kafka server
                    df_mssql["topic"] = prefix + df_mssql["mc_no"] # e.g. ext/div/process/mc_no
                    select_col_ext = ["topic"] + list(external_col.values()) # e.g. ["topic", "tol_c1", "tol_c2",..]
                    result_df = df_mssql[select_col_ext]
                    
                    # convert to JSON 
                    json_lines = result_df.to_json(orient="records")
                    json_list = json.loads(json_lines)
                    # time.sleep(5)
                    try:
                        for row in json_list:
                            # print(json.dumps(row, ensure_ascii=False))
                            # topic = row["topic"]
                            msg_topic_type_sp = row["topic"].split("/")
                            if len(msg_topic_type_sp) == 4:
                                msg_topic_type = msg_topic_type_sp[0] + msg_topic_type_sp[1] + msg_topic_type_sp[2]
                                k_topic = f'k_{msg_topic_type}'
                                k_process = msg_topic_type_sp[2]

                                message = json.dumps(row, ensure_ascii=False).encode('utf-8')
                                k_partition = self.assign_kafka_partition(k_process)
                                print(f"Topic: {k_topic}, Partition: {k_partition}, Message: {message}")
                                # produce to kafka
                                self.producer.produce(topic=k_topic, key=k_topic, value=message , partition=k_partition)
                                self.producer.poll(0) 
                        self.producer.flush()
                    except Exception as e:
                        print(f"Error Kafka producer: {e}")
                        logging.error(f"Error Kafka producer: {e}")
                        continue
            except Exception as e:
                print(f"Error process producer: {e}")
                logging.error(f"Error process producer: {e}")      


    def kafka_partition_map(self):
        self.partition_map = {}
        for p in self.partition_0.split("'"):
            self.partition_map[p.strip()] = 0
        for p in self.partition_1.split("'"):
            self.partition_map[p.strip()] = 1     
        for p in self.partition_2.split("'"):
            self.partition_map[p.strip()] = 2
        for p in self.partition_3.split("'"):
            self.partition_map[p.strip()] = 3
        for p in self.partition_4.split("'"):
            self.partition_map[p.strip()] = 4

    def assign_kafka_partition(self,process):
        try:
            return self.partition_map.get(process,None)
            
        except Exception as e:
            print(f"Error assign partition: {e}")
            logging.error(f"Error assign partition: {e}")  

if __name__ == "__main__":
        print("Run script external to Kafka")
        running = ExtToKafka().kafka_producer()



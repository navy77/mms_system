from confluent_kafka import Consumer, KafkaError ,TopicPartition
import dotenv
import json
import pandas as pd
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import os
from airflow.utils.email import send_email
from discordwebhook import Discord
import pytz
import pymssql
import psycopg2
import logging
import time
import warnings
import inspect
import numpy as np

# Logging
class LoggingMsg:
    loggers = {}
    @staticmethod
    def get_logger(project_id,data_type):
        project = f"{project_id}_{data_type}"

        if project in LoggingMsg.loggers:
            return LoggingMsg.loggers[project]
        
        log_file =f"/opt/airflow/logs/custom/{project_id}_{data_type}.log"

        logger = logging.getLogger(project)
        logger.setLevel(logging.INFO)

        if not logger.handlers:
            handler = logging.FileHandler(log_file, mode="a")
            formatter = logging.Formatter(
                "%(asctime)s - %(levelname)s - %(project_id)s - %(data_type)s - %(message)s",
                "%Y-%m-%d %H:%M:%S"
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
            logger.propagate = False

        adapter = logging.LoggerAdapter(logger, {
            "project_id": project_id,
            "data_type": data_type
            })
        
        LoggingMsg.loggers[project] = adapter
        return adapter
    
#  AlertMsg class to send alert by email and discord
class AlertMsg:
    def __init__(self,project_id,data_type):
        dotenv.load_dotenv()
        self.webhook_url = os.environ['DISCORD_WEBHOOK_URL']
        self.logger = LoggingMsg.get_logger(self.project_id,self.data_type)
        self.data_type = data_type
        self.project_id = project_id

    # prefix log
    def prefix_log(self):
        return f"{self.__class__.__name__}:{inspect.currentframe().f_back.f_code.co_name}"
    
    # alert by email
    def alert_email(self,context):
        prefix = self.prefix_log()
        try:
            task_instance = context['task_instance']
            subject = f'Airflow failed task {self.project_id} {self.data_type} {task_instance.task_id}'
            body = f'Project {self.project_id} {self.data_type} {task_instance.task_id} failed. \n\n'\
                f'The task execution date is: {context["execution_date"]}\n'\
                f'Log url: {task_instance.log_url}\n\n'
            to_email = 'arthit.sekmoh@gmail.com' 
            send_email(to = to_email, subject = subject, html_content = body)

            msg_log = f"{prefix} -> Send warning email successful"
            self.logger.warning(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # alert by discord
    def alert_discord(self,context):
        prefix = self.prefix_log()
        try:
            task_instance = context['task_instance']
            dag_id = context['dag'].dag_id
            task_id = task_instance.task_id
            execution_date = context['execution_date']
            log_url = task_instance.log_url

            message = (
                f"🚨 Task Failed!\n"
                f"Project ID: {self.project_id} {self.data_type}\n"

                f"DAG: {dag_id}\n"
                f"❌ Task: {task_id}\n"
                f"🕒 Execution Time: {execution_date}\n"
                f"🔗 Log: {log_url}"
            )
            # discord = Discord(url=self.webhook_url)
            # discord.post(content=message)
            msg_log = f"{prefix} -> Send warning discord successful"
            self.logger.warning(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

# Database class for connnecting and executing queries
class Database:
    def __init__(self, project_id,data_type):
        self.project_id = project_id
        self.data_type = data_type
        dotenv.load_dotenv()
        self.logger = LoggingMsg.get_logger(self.project_id,self.data_type)
    
    # prefix log
    def prefix_log(self):
        return f"{self.__class__.__name__}:{inspect.currentframe().f_back.f_code.co_name}"
    
    # Connect Postgres 
    def conn_postgres(self):
        prefix = self.prefix_log()
        try:
            return  psycopg2.connect(
                    host=os.environ['POSTGRES_HOST'],
                    database=os.environ['POSTGRES_DB'],
                    user=os.environ['POSTGRES_USER'],
                    password=os.environ['POSTGRES_PASSWORD'],
                    port=int(os.environ['POSTGRES_PORT'])
                )
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # Connect Msssql 
    def conn_mssql(self):
        prefix = self.prefix_log()
        try:
            return  pymssql.connect(
                    server=os.environ['MSSQL_HOST'],
                    user=os.environ['MSSQL_USER'],
                    password=os.environ['MSSQL_PASSWORD'],
                    database=os.environ['MSSQL_DATABASE']
                )
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # Execute a query and return the result as a pandas DataFrame
    def execute_query(self, query):
        prefix = self.prefix_log()
        try:
            conn = self.conn_postgres()
            df = pd.read_sql_query(query, conn)
            conn.close()
            return df
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        finally:
            conn.close()
    
    def record_to_mssql(self,project_id,data_type,df):
        prefix = self.prefix_log()
        try:
            query_tb_name = f"SELECT tb_name FROM record_tb WHERE project_id = '{project_id}' and data_type = '{data_type}'"
            tb_name = self.execute_query(query_tb_name)['tb_name'].values[0]
            
            query_col_name = f"SELECT col_type,col_name FROM col_name_tb WHERE project_id = '{project_id}'"
            df_col_name = self.execute_query(query=query_col_name)
            col_init = ['registered','timestamp']
            col_string_dfl = df_col_name[df_col_name['col_type'] == 'col_string_dfl']['col_name'].tolist()
            col_float_dfl = df_col_name[df_col_name['col_type'] == 'col_float_dfl']['col_name'].tolist()
            col_string = df_col_name[df_col_name['col_type'] == 'col_string']['col_name'].tolist()
            col_float = df_col_name[df_col_name['col_type'] == 'col_float']['col_name'].tolist()
            
            if data_type =='data':
                 # combine all columns
                col_all = col_init+ col_string_dfl + col_float_dfl + col_string + col_float
            else:
                col_all = col_init + col_string_dfl + col_float_dfl
                col_all.append('status')

            # sql query
            columns_str = ', '.join(col_all)
            placeholders = ', '.join(['%s'] * len(col_all))

            sql_insert = f"INSERT INTO {tb_name} ({columns_str}) VALUES ({placeholders})"

            # prepare df 
            df_insert = df.copy()
            df_insert = df_insert.where(pd.notnull(df), None)
            df_insert.fillna(0,inplace=True)

            bangkok_tz = pytz.timezone("Asia/Bangkok")
            current_time = datetime.now(bangkok_tz)
            register_time = current_time.replace(tzinfo=None)
            df_insert['registered'] = register_time
            df_insert['timestamp'] = pd.to_datetime(df_insert['timestamp'])
            df_insert['timestamp'] = df_insert['timestamp'].dt.tz_localize(None)

            # connect and insert
            conn = self.conn_mssql()
            # excute sql
            cursor = conn.cursor()
            for row in df_insert[col_all].itertuples(index=False, name=None):
                cursor.execute(sql_insert, row)
            conn.commit()
            cursor.close()
            conn.close()
            self.logger.info(f"{prefix} -> successful")
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        
    # update kafka offset
    def update_kafka_offset_postgres(self,topic, offset):
        prefix = self.prefix_log()
        try:
            query = f"""
                UPDATE kafka_tb
                SET previous_offset = {offset}
                WHERE project_id = '{self.project_id}' AND  data_type = '{self.data_type}' AND kafka_topic = '{topic}'
            """
            conn = self.conn_postgres()
            cursor = conn.cursor()
            
            cursor.execute(query)
            conn.commit()
            cursor.close()
            self.logger.info(f"{prefix} -> successful")
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        finally:
            conn.close()

# Transform column type
class Transform:
    def __init__(self,project_id,data_type):
        self.project_id = project_id
        self.data_type = data_type
        dotenv.load_dotenv()
        self.logger = LoggingMsg.get_logger(self.project_id,self.data_type)
    
    # prefix log
    def prefix_log(self):
        return f"{self.__class__.__name__}:{inspect.currentframe().f_back.f_code.co_name}"
    
    def convert_str_col(self,df):
        prefix = self.prefix_log()
        try:
            df = df.copy()
            query_string_dfl = f"select col_name from col_name_tb where project_id = '{self.project_id}' and col_type = 'col_string_dfl'"
            query_string = f"select col_name from col_name_tb where project_id = '{self.project_id}' and col_type = 'col_string'"
            
            col_string_dfl = Database(self.project_id,self.data_type).execute_query(query_string_dfl)['col_name'].tolist()
            col_string = Database(self.project_id,self.data_type).execute_query(query=query_string)['col_name'].tolist()

            if self.data_type == 'data':
                col_string_all = col_string_dfl + col_string
            else:
                col_string_all = col_string_dfl + ['status']

            df[col_string_all] = df[col_string_all].replace('', np.nan).fillna('-')
            df.fillna(0,inplace=True)
            df[col_string_all] = df[col_string_all].astype(str)
            df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
            return df
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

# KafkaOperations class for managing Kafka 
class KafkaOperations:
    def __init__(self, project_id, data_type):
        dotenv.load_dotenv()
        self.kafka_server = os.environ["KAFKA_SERVER"]
        self.project_id = project_id
        self.data_type = data_type
        self.connect_kafka = Consumer({
            'bootstrap.servers': self.kafka_server,
            'group.id': self.data_type,
            'enable.auto.commit': False,
            'auto.offset.reset': 'earliest'
        })
        self.logger = LoggingMsg.get_logger(self.project_id,self.data_type)
        self.location = "/opt/airflow/dags/parquet/"

    # prefix log
    def prefix_log(self):
        return f"{self.__class__.__name__}:{inspect.currentframe().f_back.f_code.co_name}"
    
    # check kafka connection
    def check_kafka_connection(self):
        prefix = self.prefix_log()
        try:
            metadata = self.connect_kafka.list_topics(timeout=10.0)
            if len(metadata.brokers) < 2:
                msg_log = f"{prefix} -> Connected to Kafka cluster with {len(metadata.brokers)} brokers"
                self.logger.error(msg_log)
                self.connect_kafka.close()
                return False
            else:
                self.connect_kafka.close()
                return True
        except Exception as e:
            self.connect_kafka.close()
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        finally:
            self.connect_kafka.close()

    # Consume messages from Kafka topic and partition within a specified offset range
    def kafka_consumer(self,topic,partition,start_offset,end_offset):
        prefix = self.prefix_log()
        result = []
        tp = TopicPartition(topic=topic, partition = partition, offset = start_offset)
        self.connect_kafka.assign([tp])
        while True:
            msg = self.connect_kafka.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                # Handle errors
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    msg_log = f"{prefix} -> End of partition reached for topic {topic}, partition {partition}"
                    self.logger.warning(msg_log)
                    continue
                else:
                    self.logger.warning(f"Error: {msg.error()}")
                    continue
            try:
                # Decode the message value and append to result
                value = msg.value().decode('utf-8')
                data = json.loads(value)
                # add timestamp to data
                ts_type,ts_value = msg.timestamp()

                data['timestamp'] = pd.to_datetime(ts_value, unit='ms', utc=True)\
                    .tz_convert('Asia/Bangkok')\
                    .strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
                
                data['kafka_topic'] = topic
                data['offset'] = msg.offset()
                result.append(data)

                if msg.offset() >= end_offset:
                    break
            except Exception as e:
                msg_log = f"{prefix} -> {e}"
                self.logger.warning(msg_log)
                continue

        self.connect_kafka.commit()
        if result:
            df = pd.DataFrame(result)
            return df
        else:
            msg_log = f"{prefix} -> Not found data in topic {topic}, partition {partition} in the specified offset range."
            self.logger.warning(msg_log)
            raise Exception (msg_log)
        
    # get current kafka offset and min_offset for the project_id and data_type
    def current_kafka_offset(self):
        prefix = self.prefix_log()
        query = f"SELECT kafka_topic, kafka_partition FROM kafka_tb WHERE project_id = '{self.project_id}' AND data_type = '{self.data_type}'"
        try:
            df = Database(self.project_id,self.data_type).execute_query(query)
            if df.empty:
                msg_log = f"Not found kafka topic in project_id: {self.project_id} and data_type: {self.data_type}"
                self.logger.error(msg_log)
                raise Exception (msg_log)
            else:
                qty_topic = len(df)
                offsets = []
                for i in range(qty_topic):
                    kafka_topic = df.loc[i, 'kafka_topic']
                    kafka_partition = df.loc[i, 'kafka_partition']
                    try:
                        tp = TopicPartition(topic = kafka_topic, partition = kafka_partition)
                        self.connect_kafka.assign([tp])
                        offset_return = self.connect_kafka.get_watermark_offsets(tp)
                        offsets.append(pd.DataFrame([{'kafka_topic': kafka_topic,
                                                            'current_offset': offset_return[1],
                                                            'min_offset': offset_return[0]}]))
                    except Exception as e:
                        msg_log = f"{prefix} -> Error getting current offset for topic {kafka_topic}, partition {kafka_partition}: {e}"
                        self.logger.error(msg_log)
                if offsets:
                    df = pd.concat(offsets, ignore_index=True)
                    return df
                else:
                    self.logger.error(f"Not found current kafka offset for project_id: {self.project_id} and data_type: {self.data_type}")
                    return None
                
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
 
    # get kafka data follow logic
    def kafka_consumer_logic(self,df_kafka_params):
        prefix = self.prefix_log()
        results = []
        for i in range(len(df_kafka_params)):
            try:
                kafka_topic = df_kafka_params.loc[i, 'kafka_topic']
                kafka_partition = df_kafka_params.loc[i, 'kafka_partition']
                previous_offset = int(df_kafka_params.loc[i, 'previous_offset'])
                current_offset = int(df_kafka_params.loc[i, 'current_offset'])
                min_offset = int(df_kafka_params.loc[i, 'min_offset'])
                # check start_offset > previous_offset
                if (current_offset > previous_offset) and (current_offset != min_offset): # have new data
                    if previous_offset > min_offset: 
                        # get data from previous_offset to current_offset
                        result = self.kafka_consumer(kafka_topic, kafka_partition, previous_offset, current_offset-1)
                        results.append(result)
                    else:
                        # get data from min_offset to current_offset
                        result = self.kafka_consumer(kafka_topic, kafka_partition, min_offset, current_offset - 1)
                        results.append(result)
                else:
                    msg_log = f"{prefix} -> No new data for topic {kafka_topic}, partition {kafka_partition} in the specified offset range"
                    self.logger.warning(msg_log)
                    raise Exception(msg_log)
            except Exception as e:
                msg_log = f"{prefix} -> {e}"
                self.logger.error(msg_log)
                raise Exception (msg_log)
            
        self.connect_kafka.close()
        # conncet all results
        if results:
            df_results = pd.concat(results, ignore_index=True)
            try:
                df_results.fillna(0,inplace=True)
                df_split = df_results['topic'].str.split('/',expand=True)
                df_results['mc_no'] = df_split[3].values
                df_results['process'] = df_split[2].values

                # create df_offset
                df_offset = df_results.copy()
                df_offset = df_offset.sort_values(by=['kafka_topic','offset'],ascending=[True,False])
                df_offset = df_offset[['kafka_topic', 'offset']]
                df_offset = df_offset.groupby('kafka_topic').head(1)
                df_offset['offset'] = df_offset['offset'] + 1

                return df_results, df_offset
            except Exception as e:
                msg_log = f"{prefix} ->Error processing results: {e}"
                self.logger.error(msg_log)
                raise Exception(msg_log)
        else:
            msg_log = f"{prefix} ->Cannot consumed from Kafka for project_id: {self.project_id} and data_type: {self.data_type}"
            self.logger.error(msg_log)
            raise Exception(msg_log)

    # get data only follow data type
    def separate_kafka_data(self,df_kafka,data_type):
        prefix = self.prefix_log()
        try:    
            df = df_kafka.copy()
            data_type = [data_type,"ext"]
            df = df_kafka[df_kafka["topic"].str.startswith(tuple([d + "/" for d in data_type]))]
            # df = df_kafka[df_kafka['topic'].str.startswith(data_type)]
            df = df.sort_values(by='timestamp',ascending=False)
            df.drop(columns=['broker','modbus','mac_id','ts'],inplace=True)
            return df
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # get device data
    def separate_kafka_device(self,df_kafka,data_type,project_id,diff_time):
        prefix = self.prefix_log()
        try:
            df = df_kafka.copy()
            df = df_kafka[df_kafka['topic'].str.startswith(data_type)]
            df = df.sort_values(by='timestamp',ascending=False)
            
            # select head
            head_time = df.head(1)['timestamp'].iloc[0]
            head_time = pd.to_datetime(head_time)
            # convert to time format
            df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
            df = df[df['timestamp'].sub(head_time).abs() <= timedelta(minutes=diff_time+1)]

            # drop duplicates
            df = df.drop_duplicates(subset=['mc_no','process'])
            df = df[['process','mc_no','broker','modbus','mac_id','timestamp']]
            # check time over limit ?
            df = self.judgement_difftime(df,diff_time)

            # create master mc_no process for merge with df
            query_mc_no = f"SELECT mc_no FROM machine_tb WHERE project_id = '{project_id}'"
            mc_no = Database(self.project_id,self.data_type).execute_query(query_mc_no)
            query_process =  f"SELECT process FROM project_tb WHERE project_id = '{project_id}'"
            process  = Database(self.project_id,self.data_type).execute_query(query_process)

            df_mc_all = mc_no.explode('mc_no').reset_index(drop=True)
            df_mc_all['process'] = process.loc[0, 'process']
            # merge 
            df_device = pd.merge(df_mc_all, df, on=['mc_no','process'], how='left')
            df_device.drop(columns=['diff','current_time','timestamp'],inplace=True)
            df_device.fillna(0,inplace=True)
            return df_device
        
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        
    # check device diff time
    def judgement_difftime(self,df,difftime):
        prefix = self.prefix_log()
        try:
            df = df.copy()
            current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            df["current_time"] =  current_time
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            df['current_time'] = pd.to_datetime(df['current_time'])
            df['diff'] = df["current_time"] - df["timestamp"]
            df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
            df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=difftime) else 1)
            return df
        
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        
# Main class for Airflow logic
class AirflowLogic:
    def __init__(self, project_id,data_type):
        dotenv.load_dotenv()
        self.data_type = data_type
        self.project_id = project_id
        self.location = "/opt/airflow/dags/parquet/"
        self.logger = LoggingMsg.get_logger(self.project_id,self.data_type)

    # prefix log
    def prefix_log(self):
        return f"{self.__class__.__name__}:{inspect.currentframe().f_back.f_code.co_name}"
    
    # get project param for start loop
    def project_params(self):
        prefix = self.prefix_log()
        query = f"select * from project_tb where project_id = '{self.project_id}'"
        try:
            df = Database(self.project_id,self.data_type).execute_query(query)
            if df.empty:
                msg_log = f"{prefix} -> Not found project_id= {self.project_id}"
                self.logger.error(msg_log)
                raise Exception(msg_log)
            else:
                init_project = df.loc[0,'init_project']
                init_db = df.loc[0,'init_db']
                if init_project == True and init_db == True:
                    self.logger.info(f"{prefix} -> successful")
                    return df
                else:
                    msg_log = f"{prefix} -> Project {self.project_id} not init"
                    self.logger.error(msg_log)
                    raise Exception(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
    
    # get kafka param for create boundary when consumer kafka
    def kafka_params(self):
        prefix = self.prefix_log()
        try:
            # check kafka connection
            check_kafka_connection = KafkaOperations(self.project_id,self.data_type).check_kafka_connection()
            if not check_kafka_connection:
                msg_log = f"{prefix} -> Kafka connection not established."
                self.logger.error(f"Kafka connection not established.")
                raise Exception (msg_log)
            else:
                query = f"SELECT kafka_topic, kafka_partition, previous_offset FROM kafka_tb WHERE project_id = '{self.project_id}' AND data_type = '{self.data_type}'"
                df_prev = Database(self.project_id,self.data_type).execute_query(query)
                if df_prev.empty:
                    msg_log = f"{prefix} -> Not found kafka topic in project_id: {self.project_id} and data_type: {self.data_type}"
                    self.logger.warning(msg_log)
                    raise Exception (msg_log) 
                else:
                    df_current = KafkaOperations(self.project_id,self.data_type).current_kafka_offset()
                    if df_current is None:
                        msg_log = f"{prefix} -> No current Kafka offset found for project_id: {self.project_id}, data_type: {self.data_type}"
                        self.logger.warning(msg_log)
                        raise Exception (msg_log)
                    else:
                        # merge previous and current offset
                        df = pd.merge(df_prev, df_current, on=['kafka_topic'], how='left')
                        df.fillna(0,inplace=True)
                        print(df)
                        df.to_parquet(f'{self.location}kafka_params-{self.project_id}-{self.data_type}.parquet',index=False)
                        self.logger.info(f"{prefix} -> successful")

        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # consume kafka data
    def kafka_consume_data(self):
        prefix = self.prefix_log()
        try:
            df_kafka_params = pd.read_parquet(f'{self.location}kafka_params-{self.project_id}-{self.data_type}.parquet')
            try:
                if df_kafka_params.empty:
                    msg_log = f"{prefix} -> {self.project_id}: No Kafka parameters found for project_id: {self.project_id} and data_type: {self.data_type}"
                    self.logger.error(msg_log)
                    raise Exception(msg_log)
            except Exception as e:
                msg_log = f"{prefix} -> {e}"
                self.logger.error(msg_log)
                raise Exception (msg_log)

            df_kafka_all, df_kafka_offset = KafkaOperations(self.project_id,self.data_type).kafka_consumer_logic(df_kafka_params)
            df_kafka_all.fillna(0,inplace=True)
            
            df_kafka_result = KafkaOperations(self.project_id,self.data_type).separate_kafka_data(df_kafka_all,self.data_type)
            df_kafka_device = KafkaOperations(self.project_id,self.data_type).separate_kafka_device(df_kafka_all,'mqtt',self.project_id,5) # check 5 minute

            # merge df_data & df_device
            df_kafka_final =  pd.merge(df_kafka_device,df_kafka_result, on=['mc_no','process'], how='left') 
            # create device_status for show situation device
            df_kafka_final['device_status'] = df_kafka_final.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
            # sort
            df_kafka_final = df_kafka_final.sort_values(by=['mc_no','timestamp'],ascending=[True,False])
            # clean data
            df_kafka_final.drop(columns=['topic','kafka_topic'],inplace=True)
            df_kafka_final['timestamp'] = pd.to_datetime(df_kafka_final['timestamp'], errors='coerce')

            df_kafka_final['timestamp'] = df_kafka_final.apply(
                lambda row: pd.Timestamp('2000-01-01 00:00:00')
                if (row['judge'] == 1 and (row['timestamp'] == "" or pd.isna(row['timestamp'])))
                else row['timestamp'],
                axis=1
            )
            # df_kafka_final.fillna(0,inplace=True)
            df_kafka_final = df_kafka_final[df_kafka_final['timestamp'].notna() & (df_kafka_final['timestamp'] != "")]
            # convert str col
            df_kafka_final = Transform(self.project_id,self.data_type).convert_str_col(df_kafka_final)

            df_kafka_final.to_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet',index=False)
            df_kafka_offset.to_parquet(f'{self.location}kafka_offset-{self.project_id}-{self.data_type}.parquet',index=False)
            self.logger.info(f"{prefix} -> successful")

        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
    
    # calculate method
    def calculate_method(self):
        prefix = self.prefix_log()
        try:
            if self.data_type == 'data':
                query = f"SELECT calculate_no FROM calculate_tb WHERE project_id = '{self.project_id}' and data_type = '{self.data_type}'"
                calculate_no = Database(self.project_id,self.data_type).execute_query(query=query)['calculate_no'].values[0]
                if calculate_no !='':
                    calculate_no = f"calculate_{calculate_no}"
                    self.logger.info(f"{prefix} -> successful")
                    return calculate_no
                else:
                    self.logger.info(f"{prefix} -> successful")
                    return 'calculate_1'
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # select top1 each group data--> separate by 'calculate_factor'    
    def calculate_1(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet')
            query = f"SELECT calculate_factor FROM calculate_tb WHERE project_id = '{self.project_id}' and data_type = '{self.data_type}'"
            cal_factor = Database(self.project_id,self.data_type).execute_query(query=query)['calculate_factor'].tolist()
            if not df.empty:
                # check calculate_factor
                if not cal_factor:
                    # select top1 each 'mc_no'
                    df = df.groupby('mc_no', as_index=False).head(1)
                    df = df.sort_values(by='mc_no',ascending=True)
                    df.fillna(0,inplace=True)
                    df.drop(columns=['judge'],inplace=True)
                else:
                    # join each cal_factor for grouping data ==> abc = a | b |c
                    df['combine_1'] = df[cal_factor].fillna('').astype(str).agg(''.join, axis=1)
                    # add group_index each group ==> group_index1 = abc | 1
                    df['group_index'] = (df['combine_1'] != df['combine_1'].shift()).cumsum()
                    # join  combine_1 & group_index , because 1 period time maybe have cal_fator run not continue --> need to separate by group_index
                    df['combine_2'] = df['mc_no'].astype(str) + df['combine_1'].astype(str) + df['group_index'].astype(str)
                    # add rank(index) each combine_2 for can select drop duplicate no
                    df['rank'] = df.groupby('combine_2').cumcount() + 1
                    df = df[(df['rank'] == 2) | (df['rank'] == 1)].drop(columns=['rank'])
                    df = df.drop_duplicates(subset=['combine_2'],keep='last')
                    df.fillna(0,inplace=True)
                    df.drop(columns=['combine_2','combine_1','group_index','judge'],inplace=True)
                
                df.to_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet',index=False)
                self.logger.info(f"{prefix} -> successful")
                return df
            else:
                msg_log = f"{prefix} -> Calculate1 data empty"
                self.logger.error(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # select all data from kafka
    def calculate_2(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet')
            if not df.empty:
                df.drop(columns=['judge'],inplace=True)
                df.fillna(0,inplace=True)
                df = df.sort_values(by=['mc_no','offset'],ascending=[True,True])
                df.to_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet',index=False)
                self.logger.info(f"{prefix} -> successful")
                return df
            else:
                msg_log = f"{prefix} -> Calculate2 data empty"
                self.logger.error(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # join with ext data
    def calculate_3(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet').sort_values(by=['mc_no','timestamp'],ascending=[True,True])
            df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
            # query = f"SELECT calculate_factor FROM calculate_tb WHERE project_id = '{self.project_id}' and data_type = '{self.data_type}'"
            query = f"SELECT external_col FROM external_col_tb WHERE project_id = '{self.project_id}'"
            select_col_ext =  Database(self.project_id,self.data_type).execute_query(query=query)['external_col'].tolist() # e.g. ["wos", "tol_c1", "tol_c2",..]
            remain_cols = [col for col in df.columns if col not in select_col_ext]
            # Clean data
            df_rev_data = df.copy()
            mask_ext = (df_rev_data[select_col_ext].replace(["0", "0.0", "0.00"], 0) != 0).any(axis=1)
            df_rev_data.loc[mask_ext, remain_cols] = df_rev_data.loc[mask_ext, remain_cols].replace(0, np.nan)
            df_data = df_rev_data.drop(columns=select_col_ext).dropna(how="any").dropna(subset=["timestamp"])
            
            df_ext_col = df[select_col_ext]
            df_ext_clean = df_ext_col.replace(["0", "0.0", "0.00"], 0)
            mask_all_zero = df_ext_clean.eq(0).all(axis=1)
            df.loc[mask_all_zero, select_col_ext] = np.nan
            df_ext = df[["timestamp", "mc_no"] + select_col_ext].dropna(subset=select_col_ext, how="any")
            
            df_left = df_data.sort_values('timestamp')
            df_right = df_ext.sort_values('timestamp')
            
            df_left["ts"] = df_left["timestamp"].dt.strftime("%Y-%m-%d %H:%M")
            df_right["ts"] = df_right["timestamp"].dt.strftime("%Y-%m-%d %H:%M")
            df_left["ts"] = pd.to_datetime(df_left["ts"])
            df_right["ts"] = pd.to_datetime(df_right["ts"])
 
            # merge_asof for join nearest timestamp backward
            df_result = pd.merge_asof(df_left, df_right, on='ts', direction='backward', by='mc_no')
            df_result = df_result.sort_values(by=['mc_no','timestamp_x'],ascending=[True,False])

            if not df_result.empty:
                # numeric is a decimal with 1 position
                for col in select_col_ext:
                    if pd.api.types.is_numeric_dtype(df_result[col]):
                        df_result[col] = df_result[col].round(1)
                
                # fillna with '99' for non datetime columns
                non_datetime_cols = df_result.select_dtypes(exclude=["datetime"]).columns
                df_result[non_datetime_cols] = df_result[non_datetime_cols].fillna(99)
                # join each cal_factor for grouping data ==> abc = a | b |c
                df_result["combine_1"] = (df_result[select_col_ext].astype(str).agg(''.join, axis=1))
                # add group_index each group ==> group_index1 = abc | 1
                df_result['group_index'] = (df_result['combine_1'] != df_result['combine_1'].shift()).cumsum()
                # join  combine_1 & group_index , because 1 period time maybe have select_col_ext run not continue --> need to separate by group_index
                df_result['combine_2'] = df_result['mc_no'].astype(str) + df_result['combine_1'].astype(str) + df_result['group_index'].astype(str)
                # add rank(index) each combine_2 for can select drop duplicate no
                df_result['rank'] = df_result.groupby('combine_2').cumcount() + 1
                df_result = df_result[(df_result['rank'] == 2) | (df_result['rank'] == 1)].drop(columns=['rank'])
                df_result_final = df_result.drop_duplicates(subset=['combine_2'],keep='first')

                df_result_final.drop(columns=['judge','ts','timestamp_y','combine_1','group_index','combine_2'],inplace=True) 
                df_result_final.rename(columns={'timestamp_x':'timestamp'}, inplace=True)
                df_result_final = Transform().convert_str_col(self.data_type,self.project_id,df_result_final)

                # df_result_final.drop(columns=['timestamp'],inplace=True) 
                df_result_final = df_result_final.sort_values(by=['mc_no','offset'],ascending=[True,True])
                df_result_final.to_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet',index=False)
                self.logger.info(f"{prefix} -> successful")
                return df_result_final
            else:
                msg_log = f"{prefix} -> Calculate3 data empty" 
                self.logger.error(msg_log)

        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # select all status from kafka
    def calculate_status(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet')
            if not df.empty:
                df.fillna(0,inplace=True)
                df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'err', axis=1)
                df = df.sort_values(by=['mc_no','offset'],ascending=[True,True])
                df.to_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet',index=False)
                self.logger.info(f"{prefix} -> successful")
                return df
            else:
                msg_log = f"{prefix} -> Calculate_status data empty"
                self.logger.error(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

    # select all alarm from kafka
    def calculate_alarm(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}kafka_data-{self.project_id}-{self.data_type}.parquet')
            if not df.empty:
                df.fillna(0,inplace=True)
                df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'err', axis=1)
                df = df.sort_values(by=['mc_no','offset'],ascending=[True,True])
                df.to_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet',index=False)
                self.logger.info(f"{prefix} -> successful")
                return df
            else:
                msg_log = f"{prefix} -> Calculate_alarm data empty"
                self.logger.error(msg_log)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
        
    # record to datanase
    def record_database(self):
        prefix = self.prefix_log()
        try:
            df = pd.read_parquet(f'{self.location}record_data-{self.project_id}-{self.data_type}.parquet')
            Database(self.project_id,self.data_type).record_to_mssql(self.project_id,self.data_type,df)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
    
    # update kafka offset
    def update_kafka_offset(self):
        prefix = self.prefix_log()
        try:
            # df_param = self.get_project_params()
            df = pd.read_parquet(f'{self.location}kafka_offset-{self.project_id}-{self.data_type}.parquet')
            for index, row in df.iterrows():
                kafka_topic = row['kafka_topic']
                offset = row['offset']
                Database(self.project_id,self.data_type).update_kafka_offset_postgres(kafka_topic,offset)
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)
    
    # delete parquet file
    def delete_parquet(self):
        prefix = self.prefix_log()
        try:
            kafka_params = f"kafka_params-{self.project_id}-{self.data_type}.parquet"
            kafka_offset = f"kafka_offset-{self.project_id}-{self.data_type}.parquet"
            kafka_data = f"kafka_data-{self.project_id}-{self.data_type}.parquet"
            record_data = f"record_data-{self.project_id}-{self.data_type}.parquet"

            file_list = [kafka_params, kafka_offset, kafka_data,record_data]

            for name in file_list:
                if os.path.exists(f"{self.location}{name}"):
                    os.remove(f"{self.location}{name}")
                else:
                    self.logger.error(f"Not found {name}")
            self.logger.info(f"{prefix} -> successful")
        except Exception as e:
            msg_log = f"{prefix} -> {e}"
            self.logger.error(msg_log)
            raise Exception (msg_log)

# if __name__ == "__main__":
#     warnings.filterwarnings('ignore')
#     test = AirflowLogic(project_id='mic01',data_type='data')
#     test.project_params()
#     test.kafka_params()
#     # test.kafka_consume_data()
#     # test.calculate_1()

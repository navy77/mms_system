from fastapi import APIRouter,HTTPException
from database import client,conn_postgres
from datetime import datetime
import pandas as pd 
import os
import psycopg2
import pytz

router = APIRouter()
####################### all machine #######################
# get raw all status this month
@router.get("/{div}/{process}")
def get_status_all(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM status{div}{process} WHERE event_time BETWEEN '{start}' AND '{end}' ORDER BY event_time DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        return status
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw all status between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_status_all_by_date(div:str,process:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM status{div}{process} WHERE event_time BETWEEN '{start}' AND '{end}' ORDER BY event_time DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        return status
    except:
        raise HTTPException(status_code=404,detail="Item not found")

####################### specific machine #######################
# get raw status by mc this month
@router.get("/{div}/{process}/{mc}")
def get_status_all_by_mc(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND event_time BETWEEN '{start}' AND '{end}'ORDER BY event_time DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        return status
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw status by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_status_all_by_mc_date(div:str,process:str,mc:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND event_time BETWEEN '{start}' AND '{end}' ORDER BY event_time DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        return status
    except:
        raise HTTPException(status_code=404,detail="Item not found")
    
# get current status all mc
@router.get("/current/{div}/{process}/")
def get_current_status_all(div:str,process:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY event_time DESC)AS rn FROM iot_db.status{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        df_status.drop(columns=['rn'],inplace=True)
        df_status['mc_no'] = df_status['topic'].str.split("/").str[3]

        # find device status
        df_device = device_status(div,process)
        df = pd.merge(df_device,df_status,on='mc_no',how='left')
        df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
        df = df.fillna(0)
        df.drop(columns=['device_status'],inplace=True)
        print(df)
        return df.to_dict(orient="records")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get current status by mc 
@router.get("/current/{div}/{process}/{mc}/")
def get_current_status_all(div:str,process:str,mc:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY event_time DESC)AS rn FROM iot_db.status{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        df_status.drop(columns=['rn'],inplace=True)
        df_status['mc_no'] = df_status['topic'].str.split("/").str[3]

        # find device status
        df_device = device_status(div,process)
        
        df = pd.merge(df_device,df_status,on='mc_no',how='left')
        df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
        df = df.fillna(0)
        df.drop(columns=['device_status'],inplace=True)
        df = df[df['mc_no']== mc]
        print(df)
        return df.to_dict(orient="records")
    except:
        raise HTTPException(status_code=404,detail="Item not found")
    
def device_status(div,process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY event_time DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]

        # find all mc from database
        query_mc_no = f"SELECT mc_no FROM machine_tb WHERE process = '{process}'"
        conn = conn_postgres
        df_mc_all = pd.read_sql_query(query_mc_no,conn)
        df = pd.merge(df_mc_all,df_mqtt,on='mc_no', how='left')
        df = df.fillna(0)
        current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
        df["current_time"] = current_time
        df['current_time'] = pd.to_datetime(df['current_time'])
        df['event_time'] = pd.to_datetime(df['event_time'])
        df['event_time'] = df['event_time'].dt.tz_localize(None)
        df['diff'] = df["current_time"] - df["event_time"]
        df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
        df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
        df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
        df.drop(columns=['event_time','topic','rn','diff','current_time','judge'],inplace=True)

        return df
    except Exception as e:
        raise print(f"Cannot get device status {e}")
    

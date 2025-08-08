from fastapi import APIRouter,HTTPException
from database import client,conn_postgres
from datetime import datetime
import pandas as pd 
import pytz

router = APIRouter()
# get current status all mc
@router.get("/{div}/{process}")
def get_status_current_all(div:str,process:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.status{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)

        if not df_status.empty:
            df_status.drop(columns=['rn'],inplace=True)
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            # find device status
            df_device = device_status(div,process)
            df = pd.merge(df_device,df_status,on='mc_no',how='left')
            df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
            df = df.fillna(0)
            df = df[['ts','mc_no','topic', 'status']]
            df['ts'] = pd.to_datetime(df['ts'])
            df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
            df = df.sort_values(by='ts', ascending=False)
            return df.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")       
    except:
        raise HTTPException(status_code=400,detail="Item not found")

# get current status by mc
@router.get("/{div}/{process}/{mc}")
def get_status_current_by_mc(div:str,process:str,mc:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.status{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status.drop(columns=['rn'],inplace=True)
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            # find device status
            df_device = device_status(div,process)
            df = pd.merge(df_device,df_status,on='mc_no',how='left')
            df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
            df = df.fillna(0)
            df = df[['ts','mc_no','topic', 'status']]
            df['ts'] = pd.to_datetime(df['ts'])
            df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
            df = df.sort_values(by='ts', ascending=False)
            df = df[df['mc_no'] == mc]
            if not df.empty:
                return df.to_dict(orient="records")
            else:
                raise HTTPException(status_code=400, detail="Item not found") 
        else:
            raise HTTPException(status_code=400, detail="Item not found")       
    except:
        raise HTTPException(status_code=400,detail="Item not found")

def device_status(div,process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
        df_mqtt = df_mqtt[['ts','mc_no','topic','broker']]
        # find all mc from database
        query_mc_no = f"SELECT mc_no FROM machine_tb WHERE process = '{process}'"
        conn = conn_postgres
        df_mc_all = pd.read_sql_query(query_mc_no,conn)
        df = pd.merge(df_mc_all,df_mqtt,on='mc_no', how='left')
        df = df.fillna(0)
       
        current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
        df["current_time"] = current_time
        df['current_time'] = pd.to_datetime(df['current_time'])
        df['ts'] = pd.to_datetime(df['ts'])
        df['ts'] = df['ts'].dt.tz_localize(None)
        
        df['diff'] = df["current_time"] - df["ts"]
        df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
        df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
        df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
        df = df[['mc_no','device_status']]
        return df
    except Exception as e:
        raise print(f"Cannot get device status {e}")




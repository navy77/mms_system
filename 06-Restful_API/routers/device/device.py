from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 

router = APIRouter()

# SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqttmicdemo1) WHERE rn = 1
####################### all machine #######################
# get raw all device this month
@router.get("/{div}/{process}")
def get_mqtt_all(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM mqtt{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df = pd.DataFrame(mqtt)
        if not df.empty:
            df['mc_no'] = df['topic'].str.split("/").str[3]
            return df.to_dict(orient="records")
    except:
        raise HTTPException(mqtt_code=404,detail="Item not found")

# get raw all mqtt between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_mqtt_all_by_date(div:str,process:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM mqtt{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"

        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        if not df_mqtt.empty:
            df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
            return df_mqtt.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

####################### specific machine #######################
# get raw mqtt by mc this month
@router.get("/{div}/{process}/{mc}")
def get_mqtt_all_by_mc(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM mqtt{div}{process} WHERE topic = 'mqtt/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        if not df_mqtt.empty:
            df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
            return df_mqtt.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw mqtt by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_mqtt_all_by_mc_date(div:str,process:str,mc:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM mqtt{div}{process} WHERE topic = 'mqtt/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        if not df_mqtt.empty:
            df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
            return df_mqtt.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

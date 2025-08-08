from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()

# SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqttmicdemo1) WHERE rn = 1
####################### all machine #######################
# get csv all device this month
@router.get("/{div}/{process}")
def get_mqtt_all_csv(div:str,process:str):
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
            buffer = StringIO()
            df.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=mqtt_{div}{process}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(mqtt_code=404,detail="Item not found")

# get csv all mqtt between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_mqtt_all_by_date_csv(div:str,process:str,start_date:str,end_date:str):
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
            buffer = StringIO()
            df_mqtt.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=mqtt_{div}{process}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

####################### specific machine #######################
# get csv mqtt by mc this month
@router.get("/{div}/{process}/{mc}")
def get_mqtt_all_by_mc_csv(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM mqtt{div}{process} WHERE topic = 'mqtt/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        print(query)
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        if not df_mqtt.empty:
            df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
            buffer = StringIO()
            df_mqtt.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=mqtt_{div}{process}_{mc}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get csv mqtt by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_mqtt_all_by_mc_date_csv(div:str,process:str,mc:str,start_date:str,end_date:str):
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
            buffer = StringIO()
            df_mqtt.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=mqtt_{div}{process}_{mc}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

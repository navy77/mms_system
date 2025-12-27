from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()

####################### all machine #######################
# get raw all data this month
@router.get("/{div}/{process}")
def get_data_all(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM iot_db.data{div}{process} WHERE event_time  BETWEEN '{start}' AND '{end}' ORDER BY event_time  DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            return df_data.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw all data between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_data_by_date(div:str,process:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM data{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            return df_data.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

####################### specific machine #######################
# get raw data by mc this month
@router.get("/{div}/{process}/{mc}")
def get_data_by_mc(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM iot_db.data{div}{process} WHERE topic = 'data/{div}/{process}/{mc}' AND event_time BETWEEN '{start}' AND '{end}'ORDER BY event_time DESC"
        print(query)
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            return df_data.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw data by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_data_by_mc_date(div:str,process:str,mc:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM data{div}{process} WHERE topic = 'data/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            return df_data.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

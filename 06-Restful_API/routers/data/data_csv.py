from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()

# get csv all data this month 
@router.get("/{div}/{process}")
def get_data_all_csv(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM data{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            buffer = StringIO()
            df_data.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=data_{div}{process}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get csv all data between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_data_by_date_csv(div:str,process:str,start_date:str,end_date:str):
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
            buffer = StringIO()
            df_data.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=data_{div}{process}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

####################### specific machine #######################
# get csv data by mc this month
@router.get("/{div}/{process}/{mc}")
def get_data_by_mc_csv(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM data{div}{process} WHERE topic = 'data/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            buffer = StringIO()
            df_data.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=data_{div}{process}_{mc}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

# get raw data by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_data_by_mc_date_csv(div:str,process:str,mc:str,start_date:str,end_date:str):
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
            buffer = StringIO()
            df_data.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=data_{div}{process}_{mc}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")

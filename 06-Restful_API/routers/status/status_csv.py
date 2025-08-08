from fastapi import APIRouter,HTTPException
from database import client,conn_postgres
from datetime import datetime
import pandas as pd 
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()
####################### all machine #######################
# get csv all status this month
@router.get("/{div}/{process}")
def get_status_all_csv(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by='ts', ascending=False)
            buffer = StringIO()
            df_status.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_{div}{process}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=400,detail="Item not found")

# get csv all status between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_status_by_date_csv(div:str,process:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by='ts', ascending=False)
            buffer = StringIO()
            df_status.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_{div}{process}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=400,detail="Item not found")

####################### specific machine #######################
# get csv status by mc this month
@router.get("/{div}/{process}/{mc}")
def get_status_by_mc_csv(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by='ts', ascending=False)
            buffer = StringIO()
            df_status.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_{div}{process}_{mc}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=400,detail="Item not found")

# get csv status by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_status_by_mc_date_csv(div:str,process:str,mc:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by='ts', ascending=False)
            buffer = StringIO()
            df_status.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_{div}{process}_{mc}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=400,detail="Item not found")

from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime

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
def get_status_all(div:str,process:str,mc:str,start_date:str,end_date:str):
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
    

from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 
router = APIRouter()


# get summary daily data
@router.get("/{div}/{process}/")
def get_data_summary(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM iot_db.data{div}{process} WHERE event_time BETWEEN '{start}' AND '{end}' ORDER BY event_time DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        if not df_data.empty:
            df_data['mc_no'] = df_data['topic'].str.split("/").str[3]
            df_data_summary = data_summary(df_data)
            print(df_data_summary)
            return df_data_summary.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=404,detail="Item not found")
    
def data_summary(df):
    df = df.copy()
    df['ts'] = pd.to_datetime(df['ts'])
    df['date'] = df['ts'].dt.date
    df = df.groupby(['date','mc_no'], as_index=False).head(1)
    return df

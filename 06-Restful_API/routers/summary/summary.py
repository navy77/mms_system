from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 

router = APIRouter()

# create summary data,status,alarm every 5 min
@router.get("/{div}/{process}/summary")
def get_summary_all(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # create df [time]
        df = pd.DataFrame({"time": pd.date_range(start=start, end=end, freq="5min")})
        
        # data
        query_data = f"SELECT * FROM data{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query_data)
        column_names = result.column_names
        rows = result.result_rows
        data = [dict(zip(column_names, row)) for row in rows]
        df_data = pd.DataFrame(data)
        df_data.rename(columns={'ts':'time'},inplace=True)
        df_summary = pd.merge_asof(df,df_data,on='time',direction='backward')
        df_summary.to_csv('aaa.csv',index=False)
        
        
    except:
        raise HTTPException(status_code=400,detail="Item not found")
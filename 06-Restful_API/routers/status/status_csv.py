from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()

####################### export csv #######################
# get csv status by mc this month
@router.get("/{div}/{process}/{mc}")
def get_status_by_mc_csv(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        if mc == "all":
            query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        else:
            query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by=['mc_no','ts' ], ascending=[True, False])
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
        if mc == "all":
            query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"   
        else:
            query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        status = [dict(zip(column_names, row)) for row in rows]
        df_status = pd.DataFrame(status)
        if not df_status.empty:
            df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
            df_status = df_status[['ts','mc_no','topic', 'status']]
            df_status = df_status.sort_values(by=['mc_no','ts' ], ascending=[True, False])
            buffer = StringIO()
            df_status.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_{div}{process}_{mc}_{start_date}_{end_date}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except:
        raise HTTPException(status_code=400,detail="Item not found")

# # get summary daily status 
# @router.get("/summary_count/{div}/{process}/{mc}/")
# def get_status_summary_count_csv(div:str,process:str,mc:str):
#     try:
#         start = datetime.now().strftime("%Y-%m-01 07:00:00")
#         end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#         if mc == "all":
#             query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
#         else:
#             query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
#         result = client.query(query)
#         column_names = result.column_names
#         rows = result.result_rows
#         status = [dict(zip(column_names, row)) for row in rows]
#         df_status = pd.DataFrame(status)
#         if not df_status.empty:
#             df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
#             df_status = df_status[['ts','mc_no','topic', 'status']]
#             df_status = df_status.sort_values(by=['mc_no','ts'], ascending=[True, False])
#             # call summary
#             result = status_summary_count(df_status)
#             buffer = StringIO()
#             result.to_csv(buffer, index=False)
#             return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_summary_count{div}{process}.csv"})
#         else:
#             raise HTTPException(status_code=400, detail="Item not found")
#     except:
#         raise HTTPException(status_code=400,detail="Item not found")

# # get summary daily duration status 
# @router.get("/summary_duration/{div}/{process}/{mc}")
# def get_status_summary_duration_csv(div:str,process:str,mc:str):
#     try:
#         start = datetime.now().strftime("%Y-%m-01 07:00:00")
#         end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#         if mc == "all":
#             query = f"SELECT * FROM status{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
#         else:
#             query = f"SELECT * FROM status{div}{process} WHERE topic = 'status/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
#         result = client.query(query)
#         column_names = result.column_names
#         rows = result.result_rows
#         status = [dict(zip(column_names, row)) for row in rows]
#         df_status = pd.DataFrame(status)
#         if not df_status.empty:
#             df_status['mc_no'] = df_status['topic'].str.split("/").str[3]
#             df_status = df_status[['ts','mc_no','topic', 'status']]
#             df_status = df_status.sort_values(by='ts', ascending=False)
#             # call summary
#             result = status_summary_duration(df_status)
#             buffer = StringIO()
#             result.to_csv(buffer, index=False)
#             return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=status_summary_ruration{div}{process}.csv"})
#         else:
#             raise HTTPException(status_code=400, detail="Item not found")
#     except:
#         raise HTTPException(status_code=400,detail="Item not found")

# def status_summary_count(df):
#     df['ts'] = pd.to_datetime(df['ts'])
#     df['date'] = df['ts'].dt.date
#     df['date'] = df['ts'].apply(lambda x: (x - pd.Timedelta(days=1)).date() if x.hour < 7 else x.date())
#     df = df.groupby(['date', 'mc_no', 'status'], as_index=False).count()
#     df = df.rename(columns={'ts': 'count'})
#     df = df[['date','mc_no','status','count']]
#         # find ratio %
#     df['ratio'] = df.groupby(['date', 'mc_no'])['count'].transform(lambda x: (x / x.sum()) * 100)
#     df['ratio'] = df['ratio'].round(2)
#     return df

# def status_summary_duration(df):
#     df['ts'] = pd.to_datetime(df['ts'])
#     df['date'] = df['ts'].dt.date
#     df['date'] = df['ts'].apply(lambda x: (x - pd.Timedelta(days=1)).date() if x.hour < 7 else x.date())
#     df = df.sort_values(by=['mc_no','ts'], ascending=[True,True])
#     df['end'] = df.groupby(['date', 'mc_no'])['ts'].shift(-1)
#     df['duration'] = (df['end'] - df['ts']).dt.total_seconds()
#     df = df.groupby(['date', 'mc_no', 'status'], as_index=False)['duration'].sum()
#     df = df[['date','mc_no','status','duration']]
#     # find ratio %
#     df['ratio'] = df.groupby(['date', 'mc_no'])['duration'].transform(lambda x: (x / x.sum()) * 100)
#     df['ratio'] = df['ratio'].round(2)
#     return df

from fastapi import APIRouter,HTTPException
from database import client
from datetime import datetime
import pandas as pd 
import pytz
from fastapi.responses import StreamingResponse
from io import StringIO

router = APIRouter()
####################### all machine #######################
# get csv summary alarm duration
@router.get("/{div}/{process}/duration")
def get_alarm_summary_duration_csv(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM alarm{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df = pd.DataFrame(alarm)
        if not df.empty:
            df_alarm = calculate_alarm(df)
            result = alarm_summary_duration(df_alarm)
            buffer = StringIO()
            result.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=alarm_summary_duration_{div}{process}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except  Exception as e:
        print(f"Error fetching alarm data: {e}")
        raise HTTPException(status_code=400, detail="Item not found")

# get summary alarm count time
@router.get("/{div}/{process}/count")
def get_alarm_summary_count_csv(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM alarm{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df = pd.DataFrame(alarm)
        if not df.empty:
            df_alarm = calculate_alarm(df)
            result = alarm_summary_count(df_alarm)
            buffer = StringIO()
            result.to_csv(buffer, index=False)
            return StreamingResponse(iter([buffer.getvalue()]),media_type="text/csv",headers={"Content-Disposition": f"attachment; filename=alarm_summary_count_{div}{process}.csv"})
        else:
            raise HTTPException(status_code=400, detail="Item not found")
    except  Exception as e:
        print(f"Error fetching alarm data: {e}")
        raise HTTPException(status_code=400, detail="Item not found")

def apply_shift(group):
    result = group["org"].copy()
    # select alarm open
    result[group["compare1"] == "start"] = group["compare1"].shift(-1)
    # select alarm close
    result[group["compare1"] == "end"] = group["compare1"].shift(1)
    group["compare2"] = result
    return group

def judge_selection(row):
    if row['compare1'] == 'start' and  row['compare2'] == 'end':
        return 'normal'
    elif row['compare1'] == 'end' and  row['compare2'] == 'start':
        return 'normal'
    elif row['compare1'] == 'start' and  row['compare2'] == None:
        return 'continue' # have start alarm only
    else:
        return 'reject'

def calculate_alarm(df):
    df["ts"] = pd.to_datetime(df["ts"])
    df['mc_no'] = df['topic'].str.split("/").str[3]
    df['org'] = df['status'].str.replace('_', '', regex=False)
    df['end'] = df['status'].str.endswith('_')
    df['compare1'] = df['end'].apply(lambda x:'end' if x == True else 'start')
    df = df.sort_values(by=['mc_no','org', 'ts']).reset_index(drop=True)
    df = df.groupby(["mc_no","org"], group_keys=False).apply(apply_shift)
    df['judge'] = df.apply(judge_selection, axis=1)
    df.drop(['compare1','compare2'], axis=1, inplace=True)
        
    # case normal ######################
    df1 = df.copy()
    df1 = df1[df1["judge"]=='normal']
    df1['rank'] = df1.groupby('org').cumcount() // 2 
    df1_start = df1[df1['end']==False]
    df1_stop = df1[df1['end']==True]
    # merge for find duration
    
    df_normal  = pd.merge(df1_start[['org', 'ts', 'rank','mc_no']],df1_stop[['org', 'ts', 'rank']],on=['org','rank'],how='left',suffixes=('_start', '_end'))
    
    df_normal['duration'] = df_normal['ts_end'] - df_normal['ts_start']
    df_normal['duration']  = df_normal['duration'].dt.total_seconds()
    df_normal.drop(columns=['rank'],inplace=True)
    df_normal.rename(columns={'org':'status'}, inplace=True)
    
    #  case start only ######################
    df2 = df.copy()
    df2 = df2[df2["judge"]=='continue']
    
    df2.drop(columns=['org','end','judge'],inplace=True)
    df2.rename(columns={'ts':'ts_start'}, inplace=True)

    current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime("%Y-%m-%d %H:%M:%S")
    df2['ts_end'] = current_time
    df2['ts_end'] = pd.to_datetime(current_time)

    df2['duration'] = df2['ts_end'] - df2['ts_start']
    df2['duration']  = df2['duration'].dt.total_seconds()

    df2 = df2[['mc_no','status','ts_start','ts_end','duration']]
    # concat data
    if not df_normal.empty and not df2.empty:
        df_final = pd.concat([df_normal, df2])
    elif not df_normal.empty and df2.empty:
        df_final = df_normal
    elif df_normal.empty and not df2.empty:
        df_final = df2
    return df_final

def alarm_summary_duration(df):
    df['ts_end'] = pd.to_datetime(df['ts_end'])
    df['duration'] = df['duration'].astype(float)
    df['date'] = df['ts_end'].apply(lambda x: (x - pd.Timedelta(days=1)).date() if x.hour < 7 else x.date())
    df = df.groupby(['date', 'mc_no', 'status'], as_index=False)['duration'].sum()
    df = df[['date','mc_no','status','duration']]
    # find ratio %
    df['ratio'] = df.groupby(['date', 'mc_no'])['duration'].transform(lambda x: (x / x.sum()) * 100)
    df['ratio'] = df['ratio'].round(2)
    return df

def alarm_summary_count(df):
    df['ts_end'] = pd.to_datetime(df['ts_end'])
    df['duration'] = df['duration'].astype(float)
    df['date'] = df['ts_end'].apply(lambda x: (x - pd.Timedelta(days=1)).date() if x.hour < 7 else x.date())
    df = df.groupby(['date', 'mc_no', 'status'], as_index=False)['duration'].count()
    df = df.rename(columns={'duration': 'count'})
    df = df[['date','mc_no','status','count']]
    df['ratio'] = df.groupby(['date', 'mc_no'])['count'].transform(lambda x: (x / x.sum()) * 100)
    df['ratio'] = df['ratio'].round(2)
    return df
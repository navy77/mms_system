from fastapi import APIRouter,HTTPException
from database import client,conn_postgres
from datetime import datetime
import pandas as pd 
import pytz

router = APIRouter()
####################### all machine #######################
# get raw all alarm this month
@router.get("/{div}/{process}")
def get_alarm_all(div:str,process:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM alarm{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        if result.result_rows:
            column_names = result.column_names
            rows = result.result_rows
            alarm = [dict(zip(column_names, row)) for row in rows]
            df = pd.DataFrame(alarm)
            if not df.empty:
                df_alarm = calculate_alarm(df)
                return df_alarm.to_dict(orient="records")
            
        else: raise HTTPException(alarm_code=500,detail="No data found")
    except  Exception as e:
        raise HTTPException(status_code=500, detail="No data found")

# get raw all alarm between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{start_date}/{end_date}")
def get_alarm_all_by_date(div:str,process:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM alarm{div}{process} WHERE ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df = pd.DataFrame(alarm)
        if not df.empty():
            df_alarm = calculate_alarm(df)
            return df_alarm.to_dict(orient="records")
        else: print("not data")
    except:
        raise HTTPException(alarm_code=404,detail="Item not found")

####################### specific machine #######################
# get raw alarm by mc this month
@router.get("/{div}/{process}/{mc}")
def get_alarm_all_by_mc(div:str,process:str,mc:str):
    try:
        start = datetime.now().strftime("%Y-%m-01 07:00:00")
        end = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        query = f"SELECT * FROM alarm{div}{process} WHERE topic = 'alarm/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}'ORDER BY ts DESC"
        try:
            result = client.query(query)
            column_names = result.column_names
            rows = result.result_rows
            alarm = [dict(zip(column_names, row)) for row in rows]
            df = pd.DataFrame(alarm)
        except:
            raise HTTPException(alarm_code=404,detail="Item not found")
  
        if not df.empty:
            df_alarm = calculate_alarm(df)
            return df_alarm.to_dict(orient="records")
        else:
            return {"Item not found"}
    except:
        raise HTTPException(alarm_code=404,detail="Item not found")

# get raw alarm by mc between date format %Y-%m-%d [2025-09-20]
@router.get("/{div}/{process}/{mc}/{start_date}/{end_date}")
def get_alarm_all_by_mc_date(div:str,process:str,mc:str,start_date:str,end_date:str):
    try:
        start = f'{start_date} 07:00:00'
        end = f'{end_date} 06:59:00'
        query = f"SELECT * FROM alarm{div}{process} WHERE topic = 'alarm/{div}/{process}/{mc}' AND ts BETWEEN '{start}' AND '{end}' ORDER BY ts DESC"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df = pd.DataFrame(alarm)
        df_alarm = calculate_alarm(df)
        return df_alarm.to_dict(orient="records")
    except:
        raise HTTPException(alarm_code=404,detail="Item not found")
    
def device_status(div,process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
        # find all mc from database
        query_mc_no = f"SELECT mc_no FROM machine_tb WHERE process = '{process}'"
        conn = conn_postgres
        df_mc_all = pd.read_sql_query(query_mc_no,conn)
        df = pd.merge(df_mc_all,df_mqtt,on='mc_no', how='left')
        df = df.fillna(0)
        current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
        df["current_time"] = current_time
        df['current_time'] = pd.to_datetime(df['current_time'])
        df['ts'] = pd.to_datetime(df['ts'])
        df['ts'] = df['ts'].dt.tz_localize(None)
        df['diff'] = df["current_time"] - df["ts"]
        df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
        df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
        df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
        df.drop(columns=['ts','topic','rn','diff','current_time','judge'],inplace=True)

        return df
    except Exception as e:
        raise print(f"Cannot get device status {e}")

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
    df_final.to_csv('df_final.csv',index=False)
    return df_final
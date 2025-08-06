from fastapi import APIRouter,HTTPException
from database import client,conn_postgres
from datetime import datetime
import pandas as pd 
import pytz

router = APIRouter()

@router.get("/{div}/{process}/")
def get_alarm_current_all(div:str,process:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.alarm{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df_alarm = pd.DataFrame(alarm)
        if not df_alarm.empty:
            df_alarm.drop(columns=['rn'],inplace=True)
            df_alarm['mc_no'] = df_alarm['topic'].str.split("/").str[3]
            df_alarm = df_alarm[['ts','mc_no','topic', 'status']]
            # find device status
            df_device = device_status(div,process)
            df = pd.merge(df_device,df_alarm,on='mc_no',how='left')

            df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
            df = df.fillna(0)
            df = df[['ts','mc_no','topic', 'status']]
            df['ts'] = pd.to_datetime(df['ts'])
            df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
            df = df.sort_values(by='ts', ascending=False)
            return df.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail="Item not found")       
    except:
        raise HTTPException(status_code=400,detail="Item not found")

@router.get("/{div}/{process}/{mc}")
def get_alarm_current_by_mc(div:str,process:str,mc:str):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.alarm{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        alarm = [dict(zip(column_names, row)) for row in rows]
        df_alarm = pd.DataFrame(alarm)
        if not df_alarm.empty:
            df_alarm.drop(columns=['rn'],inplace=True)
            df_alarm['mc_no'] = df_alarm['topic'].str.split("/").str[3]
            df_alarm = df_alarm[['ts','mc_no','topic', 'status']]
            # find device status
            df_device = device_status(div,process)
            df = pd.merge(df_device,df_alarm,on='mc_no',how='left')

            df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
            df = df.fillna(0)
            df = df[['ts','mc_no','topic', 'status']]
            df['ts'] = pd.to_datetime(df['ts'])
            df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
            df = df.sort_values(by='ts', ascending=False)
            df = df[df['mc_no'] == mc]
            if not df.empty:
                return df.to_dict(orient="records")
            else:
                raise HTTPException(status_code=400, detail="Item not found") 
        else:
            raise HTTPException(status_code=400, detail="Item not found")       
    except:
        raise HTTPException(status_code=400,detail="Item not found")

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

def device_status(div,process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
        df_mqtt = df_mqtt[['ts','mc_no','topic','broker']]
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
        # df.drop(columns=['ts','topic','diff','current_time','judge'],inplace=True)
        df = df[['mc_no','device_status']]

        return df
    except Exception as e:
        raise print(f"Cannot get device status {e}")




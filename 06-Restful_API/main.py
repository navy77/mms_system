from fastapi import FastAPI,Request
from fastapi.middleware.cors import CORSMiddleware
from routers.data import data,data_csv,data_summary
from routers.status import status,status_summary,status_csv,status_current
from routers.alarm import alarm,alarm_summary,alarm_current,alarm_csv

from routers.device import device,device_csv,device_current

import logging
import time

logging.basicConfig(
    filename='log/api.log',
    filemode="a",
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("mms_api")

app = FastAPI()

@app.middleware("http")
async def log_requests(request: Request, call_next):
    start_time = time.time()
    
    logger.info(f"Incoming request: {request.method} {request.url}")
    
    response = await call_next(request)
    
    process_time = time.time() - start_time
    logger.info(
        f"Completed request: {request.method} {request.url} "
        f"Status: {response.status_code} "
        f"Time: {process_time:.3f}s"
    )
    
    return response

# production data api
app.include_router(data.router,prefix="/data",tags=["data"])
app.include_router(data_summary.router,prefix="/data_summary",tags=["data_summary"])
app.include_router(data_csv.router,prefix="/data_csv",tags=["data_csv"])

# status api 
app.include_router(status.router,prefix="/status",tags=["status"])
app.include_router(status_summary.router,prefix="/status_summary",tags=["status_summary"])
app.include_router(status_current.router,prefix="/status_current",tags=["status_current"])
app.include_router(status_csv.router,prefix="/status_csv",tags=["status_csv"])

# alarm api
app.include_router(alarm.router,prefix="/alarm",tags=["alarm"])
app.include_router(alarm_summary.router,prefix="/alarm_summary",tags=["alarm_summary"])
app.include_router(alarm_current.router,prefix="/alarm_current",tags=["alarm_current"])
app.include_router(alarm_csv.router,prefix="/alarm_csv",tags=["alarm_csv"])

# # device api
app.include_router(device.router,prefix="/device",tags=["device"])
app.include_router(device_csv.router,prefix="/device_csv",tags=["device_csv"])
app.include_router(device_current.router,prefix="/device_current",tags=["device_current"])

# add origins
origins = [
    "http://localhost:3000",  
    "http://localhost:8000",
    "http://192.168.0.191:8000",
      
]

# allow middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], 
    allow_credentials=True,
    allow_methods=["*"], 
    allow_headers=["*"], 
)
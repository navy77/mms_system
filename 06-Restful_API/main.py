from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from routers import data,status,alarm,device,status_current,alarm_current,alarm_summary,data_summary,status_summary

app = FastAPI()
# record api
app.include_router(data.router,prefix="/data",tags=["data"])
app.include_router(status.router,prefix="/status",tags=["status"])
app.include_router(alarm.router,prefix="/alarm",tags=["alarm"])
app.include_router(device.router,prefix="/mqtt",tags=["mqtt"])
# current api
app.include_router(status_current.router,prefix="/status_current",tags=["status_current"])
app.include_router(alarm_current.router,prefix="/alarm_current",tags=["alarm_current"])
# summary api
app.include_router(data_summary.router,prefix="/data_summary",tags=["data_summary"])
app.include_router(alarm_summary.router,prefix="/alarm_summary",tags=["alarm_summary"])
app.include_router(status_summary.router,prefix="/status_summary",tags=["status_summary"])

# add origins
origins = [
    "http://localhost:3000",  
    "http://localhost:8000",
      
]

# allow middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins, 
    allow_credentials=True,
    allow_methods=["*"], 
    allow_headers=["*"], 
)


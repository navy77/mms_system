from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from routers import data,status,alarm,device

app = FastAPI()

app.include_router(data.router,prefix="/data",tags=["data"])
app.include_router(status.router,prefix="/status",tags=["status"])
app.include_router(alarm.router,prefix="/alarm",tags=["alarm"])
app.include_router(device.router,prefix="/mqtt",tags=["mqtt"])

# # add origins
# origins = [
#     "http://localhost:3000",  
#     "http://localhost:8000",  
# ]

# # allow middleware
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=origins, 
#     allow_credentials=True,
#     allow_methods=["*"], 
#     allow_headers=["*"], 
# )


from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import os
import asyncio
from typing import Set, Dict
from huggingface_hub import hf_hub_download
import json
from helper import *
import traceback as tb
from functools import lru_cache
from fastapi import FastAPI, Request, File, UploadFile, Form
from pathlib import Path
import shutil

# from dotenv import load_dotenv
# load_dotenv()

app = FastAPI()
CAT_PROCESSING_STATE = {}
DATA_PATH = None
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], 
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.post("/test")
async def test_post():
    return {"message": "POST works!"}
@app.get("/")
def read_root():
    return {"Hello": "World"}


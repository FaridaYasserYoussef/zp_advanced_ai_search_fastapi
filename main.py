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

DATA_PATH = None

DATA_FILE = "products.parquet"

def load_data():
    path = hf_hub_download(
        repo_id="FaridaYasserEl-Lahamy/zp-fastapi-data",
        filename=DATA_FILE,
        repo_type="dataset"
    )
    return path

@app.on_event("startup")
def startup():
    global DATA_PATH
    DATA_PATH = load_data()


@app.post("/get_all_possible_categories")
def get_all_possible_categories():
    try:
        possible_categories = get_possible_categories()
        return {"detail" : "success", "all_categories": possible_categories}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
    
@app.post("/get_master_keys")
def get_master_keys(request: Request):
    try:
        data = request.json()
        master_keys = fetch_master_keys(data["category_id"], DATA_PATH)
        return {"detail" : "success", "master_keys": master_keys}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
    

@app.post("/get_cleaned_values")
def get_cleaned_values(request: Request):
    try:
        data = request.json()
        cleaned_values = fetch_cleaned_values(data["key"], data["category_id"])
        return {"detail" : "success", "cleaned_values": cleaned_values}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
    

@app.post("/get_products")
def get_products(request: Request):
    try:
        data = request.json()
        products = fetch_products(data["key"], data["value"], data["category_id"])
        return {"detail" : "success", "products": products}
    except Exception as e:
        return {"detail": "fail", "message": str(e)}
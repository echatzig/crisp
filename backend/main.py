# main.py
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from db import get_tables, get_table_rows, get_row_by_id, get_crisp_conversations_rows_filtered, get_table_rows_full

app = FastAPI()

# Allow frontend to connect (adjust origin as needed)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # You can restrict this to your frontend domain in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/tables")
def list_tables():
    return {"tables": get_tables()}

@app.get("/table/{table_name}")
def read_table(table_name: str, limit: int = 100, offset: int = 0, searchTerm: str = None):
    try:
        rows = get_table_rows(table_name, limit, offset, searchTerm)
        return {"data": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/crisp_conversations")
def read_table(limit: int = 100, offset: int = 0, searchTerm: str = None):
    try:
        rows = get_crisp_conversations_rows_filtered(limit, offset, searchTerm)
        return {"data": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/table_full/{table_name}")
def read_table(table_name: str, searchTerm: str = None):
    try:
        rows = get_table_rows_full(table_name, searchTerm)
        return {"data": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/table/{table_name}/{row_id}")
def read_row(table_name: str, row_id: int):
    row = get_row_by_id(table_name, row_id)
    if not row:
        raise HTTPException(status_code=404, detail="Row not found")
    return {"row": row}

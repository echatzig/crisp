# db.py
import psycopg2
from psycopg2.extras import RealDictCursor
from config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

def get_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )

def get_tables():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
                ORDER BY table_name;
            """)
            return [row[0] for row in cur.fetchall()]

def get_table_rows(table_name, limit=100, offset=0, searchTerm=None):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if searchTerm:
                SQL = f"SELECT * FROM {table_name} WHERE {searchTerm} LIMIT %s OFFSET %s"
                print(f'get_table_rows: SQL= {SQL}')
                cur.execute(
                    SQL,
                    (limit, offset)
                )
            else:
                cur.execute(
                    f"SELECT * FROM {table_name} LIMIT %s OFFSET %s",
                    (limit, offset)
                )
            return cur.fetchall()

def get_table_rows_full(table_name, searchTerm=None):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if searchTerm:
                SQL = f"SELECT * FROM {table_name} WHERE {searchTerm}"
                print(f'get_table_full: SQL= {SQL}')
                cur.execute(
                    SQL
                )
            else:
                cur.execute(
                    f"SELECT * FROM {table_name}"
                )
            return cur.fetchall()

def get_row_by_id(table_name, row_id):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                f"SELECT * FROM {table_name} WHERE id = %s",
                (row_id,)
            )
            return cur.fetchone()

def get_crisp_conversations_rows_filtered(limit=100, offset=0, searchTerm=None):
    with get_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if searchTerm:
                SQL= f"""
                    SELECT * FROM crisp_conversations
                    WHERE session_id IN (
                        SELECT session_id FROM crisp_messages
                        WHERE (content::text ILIKE %s) or (metadata ->> 'subject' ILIKE %s)
                    )
                    order by updated_at DESC
                    LIMIT %s OFFSET %s
                    """
                print(f'get_crisp_conversations_rows_filtered: SQL= {SQL}')
                cur.execute(
                    SQL,
                    (f"%{searchTerm}%", f"%{searchTerm}%", limit, offset)
                )
            else:
                SQL = f"""
                    SELECT * FROM crisp_conversations 
                    order by updated_at DESC
                    LIMIT %s OFFSET %s
                    """
                print(f'get_crisp_conversations_rows_filtered: SQL= {SQL}')
                cur.execute(
                    SQL,
                    (limit, offset)
                )
            return cur.fetchall()

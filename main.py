from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import psycopg2
import asyncio
import base64
from typing import Dict
from contextlib import asynccontextmanager
from fastapi.responses import JSONResponse
import os
from dotenv import load_dotenv

load_dotenv()

# --- Configuración de la Base de Datos ---
DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"), 
    "client_encoding": os.getenv("CLIENT_ENCODING")
}
DB_CONFIG_TDA = {
    "host": os.getenv("DB_TIENDA_HOST"),
    "port": os.getenv("DB_TIENDA_PORT"),
    "dbname": os.getenv("DB_TIENDA_NAME"),
    "user": os.getenv("DB_TIENDA_USER"),
    "password": os.getenv("DB_TIENDA_PASSWORD"),
    "client_encoding": os.getenv("CLIENT_ENCODING")
}

# Lista de conexiones WebSocket activas
active_connections:list[WebSocket] = []

# Último ID de evento visto en la base de datos
last_event_id_seen = 0

async def monitor_db_changes():
    """Monitorea la base de datos en busca de nuevos eventos y los envía a los clientes WebSocket."""
    global last_event_id_seen
    conn = None

    try:
        conn = psycopg2.connect(**DB_CONFIG)
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(id) FROM eventos")
            result = cur.fetchone()
            if result and result[0] is not None:
                last_event_id_seen = result[0]
        print(f"[Backend] Conexión inicial a DB exitosa. Último ID visto: {last_event_id_seen}")
    except Exception as e:
        print(f"[Backend] Error de conexión inicial a DB: {e}")
        return

    while True:
        try:
            if conn.closed:
                print("[Backend] Conexión DB cerrada. Intentando reconectar...")
                conn = psycopg2.connect(**DB_CONFIG)
                print("[Backend] Reconexión DB exitosa.")

            with conn.cursor() as cur:
                cur.execute("SELECT id, mensaje, fecha_creacion, imagen_evento FROM eventos WHERE id > %s ORDER BY id", (last_event_id_seen,))
                new_events = cur.fetchall()

                if new_events:
                    print(f"[Backend] Se encontraron {len(new_events)} nuevos eventos en DB.")
                    for event in new_events:
                        event_id, mensaje, fecha_creacion, imagen_evento_bytes = event
                        
                        imagen_base64 = None
                        if imagen_evento_bytes:
                            imagen_base64 = base64.b64encode(imagen_evento_bytes).decode('utf-8')

                        event_data = {
                            "id": event_id,
                            "mensaje": mensaje,
                            "fecha_creacion": str(fecha_creacion),
                            "imagen_evento": imagen_base64
                        }

                        for connection in active_connections[:]:
                            try:
                                await connection.send_json(event_data)
                            except Exception as e:
                                print(f"[Backend] Error al enviar a WS, removiendo conexión: {e}")
                                if connection in active_connections:
                                    active_connections.remove(connection)
                        
                        last_event_id_seen = event_id

        except psycopg2.Error as e:
            print(f"[Backend] Error de base de datos durante el monitoreo: {e}")
            if conn: conn.close()
            await asyncio.sleep(10)
        except Exception as e:
            print(f"[Backend] Error inesperado en el monitoreo: {e}")
            await asyncio.sleep(10)
        
        await asyncio.sleep(5)

# --- Lifespan Event Handler ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Se ejecuta al iniciar la aplicación
    print("[Backend] Servicio FastAPI iniciando...")
    # Creamos la tarea de monitoreo de la DB en segundo plano
    task = asyncio.create_task(monitor_db_changes())
    print("[Backend] Monitoreo de DB en segundo plano iniciado.")
    yield # Aquí la aplicación está "viva" y lista para recibir peticiones
    # Se ejecuta al cerrar la aplicación
    print("[Backend] Cerrando el servicio y cancelando tareas...")
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        print("[Backend] Tarea de monitoreo cancelada exitosamente.")

app = FastAPI(lifespan=lifespan)

# --- Endpoints ---
@app.websocket("/ws/events")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.append(websocket)
    print(f"[Backend] Cliente WebSocket conectado: {websocket.client}")
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        print(f"[Backend] Cliente WebSocket desconectado: {websocket.client}")
    finally:
        if websocket in active_connections:
            active_connections.remove(websocket)

@app.get("/")
async def read_root():
    return {"message": "Backend de monitoreo de eventos activo"}

@app.get("/marcas-criticas")
async def get_marcas_criticas():
    """
    Endpoint para obtener todas las marcas críticas desde la base de datos,
    agrupadas por código de producto y con conteo de status.
    """
    conn = None
    try:
        conn = psycopg2.connect(**DB_CONFIG_TDA)
        with conn.cursor() as cur:
            query = """
            SELECT 
                a.num_codigo,
                b.talla,
                b.precio,
                c.descripcion,
                a.des_serieBaliza,
                a.idu_status
            FROM 
                ctl_marcascriticas AS a
            INNER JOIN 
                roinvent AS b ON a.num_codigo = b.codigo AND a.num_talla = b.talla
            INNER JOIN
                rodescripciondcf AS c ON a.num_departamento = c.departamento 
                                        AND a.num_clase = c.clase 
                                        AND a.num_familia = c.familia;
            """
            cur.execute(query)
            rows = cur.fetchall()

            if not rows:
                return []

            grouped_results: Dict[int, Dict] = {}
            for row in rows:
                codigo, talla, precio, desc, baliza, status = row
                
                if codigo not in grouped_results:
                    grouped_results[codigo] = {
                        "num_codigo": codigo,
                        "num_talla": talla,
                        "num_precio": float(precio),
                        "descripcion": desc.strip(),
                        "balizas": [],
                        "cantidad": 0,
                        "seguro": 0,
                        "fuera_de_rango": 0,
                        "rango_inseguro": 0
                    }
                
                grouped_results[codigo]["balizas"].append(baliza.strip())
                grouped_results[codigo]["cantidad"] += 1

                if status == 0:
                    grouped_results[codigo]["seguro"] += 1
                elif status == 1:
                    grouped_results[codigo]["fuera_de_rango"] += 1
                elif status == 2:
                    grouped_results[codigo]["rango_inseguro"] += 1

            return list(grouped_results.values())

    except Exception as e:
        print(f"[Backend] Error al consultar marcas críticas: {e}")
        return JSONResponse(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, content={"message": "Error interno del servidor"})
    finally:
        if conn:
            conn.close()
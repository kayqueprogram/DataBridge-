import os
import json
import sys
import logging
import time
from datetime import datetime
from dotenv import load_dotenv
import firebase_admin
from firebase_admin import credentials, firestore
import mysql.connector

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

load_dotenv()

COLLECTIONS = [
    "users",
    "ordens",
    "logs",
    "preventive",
    "preventive_logs",
    "checklists",
    "checklist_carretas",
    "scannerLogs",
    "pedidosParalelos",
    "pecas",
]

def to_mysql_datetime(value):
    if value is None:
        return None
    # Firestore Timestamp (admin)
    if hasattr(value, "timestamp"):
        try:
            return datetime.fromtimestamp(value.timestamp())
        except Exception:
            pass
    # ISO string
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)
        except Exception:
            return None
    return None

def pick_updated_at(data: dict):
    for k in ["updatedAt", "createdAt", "timestamp"]:
        if k in data:
            dt = to_mysql_datetime(data[k])
            if dt:
                return dt
    return None

def ensure_tables(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS firebase_raw (
            collection_name VARCHAR(120) NOT NULL,
            doc_id          VARCHAR(191) NOT NULL,
            parent_id       VARCHAR(191) NULL,
            payload         JSON NOT NULL,
            updated_at      DATETIME NULL,
            synced_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (collection_name, doc_id)
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS etl_checkpoint (
            collection_name VARCHAR(120) PRIMARY KEY,
            last_sync       DATETIME NULL
        )
    """)

def upsert_raw(cursor, collection_name, doc_id, payload, parent_id=None):
    updated_at = pick_updated_at(payload)
    cursor.execute("""
        INSERT INTO firebase_raw (collection_name, doc_id, parent_id, payload, updated_at, synced_at)
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON DUPLICATE KEY UPDATE
            parent_id = VALUES(parent_id),
            payload = VALUES(payload),
            updated_at = VALUES(updated_at),
            synced_at = NOW()
    """, (collection_name, doc_id, parent_id, json.dumps(payload, default=str), updated_at))

def get_last_checkpoint(cursor, collection_name):
    """Obtém a última data de sincronização de uma coleção"""
    cursor.execute(
        "SELECT last_sync FROM etl_checkpoint WHERE collection_name = %s",
        (collection_name,)
    )
    result = cursor.fetchone()
    return result[0] if result else None

def sync_collection_batch(db, cursor, conn, collection_name, batch_size=100, delay_seconds=1):
    """Sincroniza uma coleção em lotes para evitar timeout e quota exceeded"""
    total_docs = 0
    last_doc = None
    last_checkpoint = get_last_checkpoint(cursor, collection_name)
    
    logger.info(f"  Último checkpoint: {last_checkpoint or 'Nunca sincronizado'}")
    
    while True:
        try:
            # Query com paginação
            query = db.collection(collection_name).limit(batch_size)
            
            # Sincronização incremental: apenas docs modificados após último checkpoint
            if last_checkpoint:
                query = query.where("updatedAt", ">=", last_checkpoint)
            
            if last_doc:
                query = query.start_after(last_doc)
            
            docs_list = list(query.stream())
            
            if not docs_list:
                break
            
            for doc in docs_list:
                data = doc.to_dict() or {}
                upsert_raw(cursor, collection_name, doc.id, data)
                total_docs += 1
                
                # subcoleção pecas/{id}/logs
                if collection_name == "pecas":
                    logs_docs = doc.reference.collection("logs").stream()
                    for ldoc in logs_docs:
                        upsert_raw(cursor, "pecas_logs", ldoc.id, ldoc.to_dict() or {}, parent_id=doc.id)
                        total_docs += 1
            
            last_doc = docs_list[-1]
            conn.commit()
            logger.info(f"  → Processados {total_docs} documentos até agora...")
            
            # Delay para evitar exceder quota
            if delay_seconds > 0:
                time.sleep(delay_seconds)
            
            # Se recebemos menos docs que o batch_size, terminamos
            if len(docs_list) < batch_size:
                break
                
        except Exception as e:
            error_msg = str(e)
            if "429" in error_msg or "Quota exceeded" in error_msg:
                logger.warning(f"Quota excedida! Aguardando 60 segundos...")
                time.sleep(60)
                continue
            elif "DEADLINE_EXCEEDED" in error_msg or "Timeout" in error_msg:
                logger.warning(f"Timeout! Aguardando 10 segundos...")
                time.sleep(10)
                if last_doc:
                    conn.commit()
                    continue
            else:
                logger.error(f"Erro no batch: {error_msg}")
                raise
    
    return total_docs

def run():
    # FIREBASE_SERVICE_ACCOUNT_FILE=caminho do json da service account
    service_account_path = os.getenv("FIREBASE_SERVICE_ACCOUNT_FILE")
    if not service_account_path:
        logger.error("Defina FIREBASE_SERVICE_ACCOUNT_FILE no .env")
        raise ValueError("Defina FIREBASE_SERVICE_ACCOUNT_FILE no .env")
    
    if not os.path.exists(service_account_path):
        logger.error(f"Arquivo de credenciais não encontrado: {service_account_path}")
        raise FileNotFoundError(f"Arquivo de credenciais não encontrado: {service_account_path}")

    logger.info("Inicializando Firebase...")
    try:
        # Verificar se já foi inicializado
        if not firebase_admin._apps:
            cred = credentials.Certificate(service_account_path)
            firebase_admin.initialize_app(cred)
        db = firestore.client()
        logger.info("Firebase inicializado com sucesso")
    except Exception as e:
        logger.error(f"Erro ao inicializar Firebase: {str(e)}")
        raise

    logger.info("Conectando ao MySQL...")
    try:
        conn = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", "localhost"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"),
            database=os.getenv("MYSQL_DATABASE"),
            autocommit=False
        )
        cursor = conn.cursor()
        logger.info("MySQL conectado com sucesso")
    except mysql.connector.Error as e:
        logger.error(f"Erro ao conectar ao MySQL: {str(e)}")
        raise
    
    try:
        logger.info("Criando tabelas...")
        ensure_tables(cursor)
        conn.commit()
        logger.info("Tabelas criadas/verificadas com sucesso")

        total_docs = 0
        for col in COLLECTIONS:
            logger.info(f"Sincronizando coleção: {col}")
            try:
                col_docs = sync_collection_batch(db, cursor, conn, col, batch_size=100, delay_seconds=2)
                total_docs += col_docs

                cursor.execute("""
                    INSERT INTO etl_checkpoint (collection_name, last_sync)
                    VALUES (%s, NOW())
                    ON DUPLICATE KEY UPDATE last_sync = NOW()
                """, (col,))
                conn.commit()
                logger.info(f"Coleção {col} sincronizada com sucesso ({col_docs} documentos)")
            except Exception as e:
                logger.error(f"Erro ao sincronizar coleção {col}: {str(e)}")
                conn.rollback()
                raise

        logger.info(f"ETL concluído com sucesso. Total de documentos processados: {total_docs}")
    except Exception as e:
        logger.error(f"Erro durante o ETL: {str(e)}")
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()
        logger.info("Conexão MySQL fechada")

if __name__ == "__main__":
    try:
        run()
        sys.exit(0)
    except Exception as e:
        logger.error(f"Execução falhou: {str(e)}", exc_info=True)
        sys.exit(1)
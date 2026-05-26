#!/usr/bin/env python3
"""migrator.py

Herramienta ligera para migrar filas desde MySQL hacia documentos en MongoDB.

Características:
- Conexión a MySQL usando `mysql-connector-python`.
- Lectura por lotes para evitar consumo excesivo de memoria.
- Conversión de tipos comunes no JSON-serializables (Decimal, datetime, bytes).
- Inserción en MongoDB con `pymongo`, soporte de `upsert` por clave y `--dry-run`.
- Cierre seguro de conexiones y manejo de errores.

Ejemplos de uso y variables de entorno en README.md
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
from decimal import Decimal
from datetime import date, datetime
from typing import Any, Dict, Optional

import mysql.connector
from mysql.connector import Error
from pymongo import MongoClient
from pymongo.errors import BulkWriteError


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def convert_value(value: Any) -> Any:
    """Convertir tipos comunes para que sean seguros en MongoDB/JSON.

    - Decimal -> float
    - datetime/date -> ISO string
    - bytes -> utf-8 string o hex
    - todo: mantener otros tipos tal cual
    """
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except Exception:
            return value.hex()
    return value


def row_to_document(row: Dict[str, Any]) -> Dict[str, Any]:
    """Transforma una fila (dict) de MySQL a un documento compatible con MongoDB.

    Convierte cada valor con `convert_value`.
    """
    return {k: convert_value(v) for k, v in row.items()}


def _safe_close_mysql(conn: Optional[mysql.connector.MySQLConnection]) -> None:
    try:
        if conn is not None and conn.is_connected():
            conn.close()
            logging.info("Conexión MySQL cerrada")
    except Exception:
        logging.exception("Error cerrando conexión MySQL")


def _safe_close_mongo(client: Optional[MongoClient]) -> None:
    try:
        if client is not None:
            client.close()
            logging.info("Cliente MongoDB cerrado")
    except Exception:
        logging.exception("Error cerrando cliente MongoDB")


def migrate(
    mysql_cfg: Dict[str, Any],
    query: str,
    mongo_cfg: Dict[str, Any],
    batch_size: int = 1000,
    upsert_key: Optional[str] = None,
    dry_run: bool = False,
) -> int:
    """Migra los resultados de `query` desde MySQL a MongoDB.

    Args:
        mysql_cfg: configuración de conexión MySQL (host, port, user, password, database).
        query: sentencia SELECT a ejecutar.
        mongo_cfg: configuración Mongo (uri, database, collection).
        batch_size: número de filas por lote.
        upsert_key: si se proporciona, usar este campo como `_id` y realizar upsert por documento.
        dry_run: si True, no realizará inserciones; solo contará/mostraría la cantidad.

    Returns:
        total de documentos procesados (insertados o upserted).
    """
    mysql_conn: Optional[mysql.connector.MySQLConnection] = None
    mongo_client: Optional[MongoClient] = None
    total = 0
    try:
        logging.info(
            "Conectando a MySQL %s@%s/%s",
            mysql_cfg.get("user"),
            mysql_cfg.get("host"),
            mysql_cfg.get("database"),
        )
        mysql_conn = mysql.connector.connect(
            host=mysql_cfg.get("host"),
            port=mysql_cfg.get("port", 3306),
            user=mysql_cfg.get("user"),
            password=mysql_cfg.get("password"),
            database=mysql_cfg.get("database"),
            autocommit=False,
        )

        cursor = mysql_conn.cursor(dictionary=True)
        cursor.execute(query)

        mongo_client = MongoClient(mongo_cfg.get("uri"))
        db = mongo_client[mongo_cfg.get("database")]
        collection = db[mongo_cfg.get("collection")]

        # Leer resultados en lotes y procesarlos.
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                break

            docs = [row_to_document(r) for r in rows]

            if dry_run:
                logging.info("[dry-run] Procesando lote de %d documentos", len(docs))
                total += len(docs)
                continue

            if upsert_key:
                # Upsert por documento: iterar y reemplazar con upsert=True
                for d in docs:
                    # Si la clave de upsert existe en el documento, usarla como `_id`.
                    if upsert_key in d and "_id" not in d:
                        d["_id"] = d.pop(upsert_key)
                    try:
                        result = collection.replace_one({"_id": d.get("_id")}, d, upsert=True)
                        # replace_one no devuelve inserted id para upsert cuando se hace upsert; contamos 1 cuando upserted_id o matched_count
                        total += 1
                    except Exception:
                        logging.exception("Error upsert documento: %s", d)
            else:
                # Insertar por lotes
                try:
                    res = collection.insert_many(docs)
                    inserted = len(res.inserted_ids)
                    total += inserted
                    logging.info("Insertados %d documentos (total %d)", inserted, total)
                except BulkWriteError as bwe:
                    logging.error("Bulk write error: %s", bwe.details)
                    # Fallback: insertar documento a documento
                    for d in docs:
                        try:
                            collection.insert_one(d)
                            total += 1
                        except Exception:
                            logging.exception("Fallo inserción de documento individual: %s", d)

        logging.info("Migración completada. Total procesados: %d", total)
        return total

    except Error as e:
        logging.exception("Error durante migración MySQL: %s", e)
        raise
    finally:
        _safe_close_mysql(mysql_conn)
        _safe_close_mongo(mongo_client)


def env_or_default(name: str, default: Optional[str] = None) -> Optional[str]:
    v = os.getenv(name)
    return v if v is not None else default


def _install_signal_handler(mysql_conn_container: Dict[str, Any], mongo_client_container: Dict[str, Any]) -> None:
    """Instala handler para SIGINT/SIGTERM que cierra conexiones antes de salir."""

    def _on_signal(signum, frame):
        logging.info("Recibida señal %s, cerrando conexiones...", signum)
        _safe_close_mysql(mysql_conn_container.get("conn"))
        _safe_close_mongo(mongo_client_container.get("client"))
        sys.exit(0)

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)


def main() -> None:
    parser = argparse.ArgumentParser(description="Migrador MySQL -> MongoDB")
    parser.add_argument("--query", help="Query SELECT a ejecutar en MySQL")
    parser.add_argument("--batch", type=int, help="Tamaño de lote para lectura e inserción", default=1000)
    parser.add_argument("--upsert-key", help="Columna a usar como clave para upsert en MongoDB (se guarda como _id)")
    parser.add_argument("--dry-run", action="store_true", help="No realiza inserciones; solo muestra cuántos procesaría")
    args = parser.parse_args()

    mysql_cfg = {
        "host": env_or_default("MYSQL_HOST", "localhost"),
        "port": int(env_or_default("MYSQL_PORT", 3306)),
        "user": env_or_default("MYSQL_USER", "root"),
        "password": env_or_default("MYSQL_PASSWORD", ""),
        "database": env_or_default("MYSQL_DATABASE", "test"),
    }

    mongo_cfg = {
        "uri": env_or_default("MONGO_URI", "mongodb://localhost:27017"),
        "database": env_or_default("MONGO_DATABASE", "test"),
        "collection": env_or_default("MONGO_COLLECTION", "migrated"),
    }

    query = args.query or env_or_default("MYSQL_QUERY")
    if not query:
        logging.error("No se proporcionó query. Defina MYSQL_QUERY o use --query")
        sys.exit(2)

    # Contenedores para que el signal handler pueda cerrar conexiones si se instalan.
    mysql_conn_container: Dict[str, Any] = {"conn": None}
    mongo_client_container: Dict[str, Any] = {"client": None}
    _install_signal_handler(mysql_conn_container, mongo_client_container)

    try:
        count = migrate(
            mysql_cfg,
            query,
            mongo_cfg,
            batch_size=args.batch,
            upsert_key=args.upsert_key,
            dry_run=args.dry_run,
        )
        logging.info("Proceso finalizado. Documentos procesados: %d", count)
    except Exception:
        logging.exception("Migración fallida")
        sys.exit(1)


if __name__ == "__main__":
    main()

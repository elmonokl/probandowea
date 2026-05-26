# Migrador MySQL -> MongoDB

Este pequeño proyecto muestra cómo migrar datos desde una base de datos MySQL a MongoDB usando Python.

Variables de entorno (opcionales):

- `MYSQL_HOST` (default: `localhost`)
- `MYSQL_PORT` (default: `3306`)
- `MYSQL_USER` (default: `root`)
- `MYSQL_PASSWORD`
- `MYSQL_DATABASE` (default: `test`)
- `MYSQL_QUERY` (query `SELECT` a ejecutar si no se pasa `--query`)
- `MONGO_URI` (default: `mongodb://localhost:27017`)
- `MONGO_DATABASE` (default: `test`)
- `MONGO_COLLECTION` (default: `migrated`)

Instalación:

```bash
pip install -r requirements.txt
```

Ejemplo de uso:

```bash
# exportar las variables necesarias
export MYSQL_HOST=127.0.0.1
export MYSQL_USER=root
export MYSQL_PASSWORD=secret
export MYSQL_DATABASE=mydb
export MYSQL_QUERY="SELECT id, name, created_at FROM users"
export MONGO_URI="mongodb://localhost:27017"
export MONGO_DATABASE=mydb_mongo
export MONGO_COLLECTION=users

python migrator.py --batch 500
```

O pasando el query por argumento:

```bash
python migrator.py --query "SELECT * FROM orders WHERE status='paid'" --batch 1000
```

Descripción técnica breve:

- Se conecta a MySQL con `mysql-connector-python` y usa `cursor(dictionary=True)` para obtener filas como diccionarios.
- Convierte tipos no JSON-serializables (Decimal, datetime, bytes) a formatos compatibles.
- Inserta en MongoDB con `pymongo` en lotes (`insert_many`) y maneja errores por lote.
- Asegura cierre correcto de conexiones en `finally`.

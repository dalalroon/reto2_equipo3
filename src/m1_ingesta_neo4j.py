import argparse
import os
import json
from pathlib import Path

import pandas as pd
from neo4j import GraphDatabase

URI = "bolt://neo4j:7687"
AUTH = ("neo4j", "P@ssw0rd")
DB = "neo4j"

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE_DIR / "data"))
RUTA_CSV_DEFECTO = DATA_DIR / "data_test" / "nodos_carteras.csv"
RUTA_CSV_FORENSE = DATA_DIR / "data_test" / "nodos_carteras.csv"
RUTA_JSON_DEFECTO = DATA_DIR / "data_test" / "bloques_transacciones.json"
COLUMNAS_REQUERIDAS = {"wallet_id", "tipo", "kyc", "pais_registro", "riesgo_previo"}

CONSULTA_WALLET = """
UNWIND $filas AS fila
MERGE (w:Wallet {id: fila.id})
SET w.kyc = fila.kyc,
    w.pais_registro = fila.pais_registro,
    w.riesgo_previo = fila.riesgo_previo
"""

CONSULTA_EXCHANGE = """
UNWIND $filas AS fila
MERGE (e:Exchange {id: fila.id})
SET e.kyc = fila.kyc,
    e.pais_registro = fila.pais_registro,
    e.riesgo_previo = fila.riesgo_previo
"""

CONSULTAS_POR_TIPO = {
    "Wallet": CONSULTA_WALLET,
    "Exchange": CONSULTA_EXCHANGE,
}

CONSULTA_TRANSFIERE = """
UNWIND $filas AS fila
MATCH (a:Wallet|Exchange {id: fila.origen})
MATCH (b:Wallet|Exchange {id: fila.destino})
MERGE (a)-[t:TRANSFIERE {tx_hash: fila.tx_hash}]->(b)
SET t.monto_btc  = fila.monto_btc,
    t.fee_btc    = fila.fee_btc,
    t.timestamp  = fila.timestamp,
    t.bloque_idx = fila.bloque_idx
RETURN count(t) AS creadas
"""

def limpiar_base_datos(driver):
    with driver.session(database=DB) as session:
        session.run("""
            MATCH (n)
            CALL (n) {
                DETACH DELETE n
            }""").consume()

        for nombre in session.run("SHOW CONSTRAINTS YIELD name").value("name"):
            session.run(f"DROP CONSTRAINT `{nombre}` IF EXISTS").consume()

        for nombre in session.run(
            "SHOW INDEXES YIELD name, type WHERE type <> 'LOOKUP' RETURN name"
        ).value("name"):
            session.run(f"DROP INDEX `{nombre}` IF EXISTS").consume()


def crear_constraints_e_indices(driver):
    sentencias = [
        """CREATE CONSTRAINT wallet_id_unique IF NOT EXISTS
           FOR (w:Wallet) REQUIRE w.id IS UNIQUE""",
        """CREATE CONSTRAINT exchange_id_unique IF NOT EXISTS
           FOR (e:Exchange) REQUIRE e.id IS UNIQUE""",
        """CREATE INDEX transfiere_timestamp IF NOT EXISTS
           FOR ()-[t:TRANSFIERE]-() ON (t.timestamp)""",
    ]
    with driver.session(database=DB) as session:
        for s in sentencias:
            session.run(s).consume()


def _normalizar_kyc(valor):
    if pd.isna(valor):
        return False
    if isinstance(valor, bool):
        return valor
    texto = str(valor).strip().lower()
    return texto in {"true", "1", "1.0", "si", "sí", "yes", "y", "t", "verdadero"}


def _normalizar_pais(valor):
    if pd.isna(valor):
        return "DESCONOCIDO"
    texto = str(valor).strip().upper()
    if texto in {"", "NAN", "NONE", "NULL"}:
        return "DESCONOCIDO"
    return texto


def _normalizar_tipo(valor):
    if pd.isna(valor):
        return "Wallet"
    texto = str(valor).strip().lower()
    return "Exchange" if texto == "exchange" else "Wallet"


def leer_nodos_carteras(ruta_csv):
    df = pd.read_csv(ruta_csv, dtype=str)

    faltantes = COLUMNAS_REQUERIDAS - set(df.columns)
    if faltantes:
        raise ValueError(
            f"Faltan columnas en {ruta_csv}: {', '.join(sorted(faltantes))}"
        )

    df["wallet_id"] = df["wallet_id"].astype(str).str.strip()
    df = df[df["wallet_id"].ne("")].reset_index(drop=True)

    limpio = pd.DataFrame(
        {
            "id": df["wallet_id"],
            "kyc": df["kyc"].map(_normalizar_kyc).astype(bool),
            "pais_registro": df["pais_registro"].map(_normalizar_pais),
            "riesgo_previo": pd.to_numeric(
                df["riesgo_previo"], errors="coerce"
            )
            .fillna(0.0)
            .astype(float),
            "tipo": df["tipo"].map(_normalizar_tipo),
        }
    )
    return limpio


def cargar_nodos_carteras(driver, ruta_csv=RUTA_CSV_DEFECTO, batch_size=500):
    df = leer_nodos_carteras(ruta_csv)
    columnas_lote = ["id", "kyc", "pais_registro", "riesgo_previo"]
    cargados = {}

    with driver.session(database=DB) as session:
        for tipo, grupo in df.groupby("tipo", sort=True):
            consulta = CONSULTAS_POR_TIPO[tipo]
            filas = grupo[columnas_lote].to_dict("records")

            for inicio in range(0, len(filas), batch_size):
                lote = filas[inicio : inicio + batch_size]
                session.execute_write(
                    lambda tx, q=consulta, l=lote: tx.run(q, filas=l).consume()
                )

            cargados[tipo] = len(filas)

    return cargados


def _parsear_argumentos():
    parser = argparse.ArgumentParser(
        description="Limpia la BD Neo4j y carga los nodos de carteras."
    )
    parser.add_argument(
        "--csv",
        default=str(RUTA_CSV_DEFECTO),
        help=f"Ruta al CSV de nodos (por defecto: {RUTA_CSV_DEFECTO})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Registros por lote para UNWIND (por defecto: 500)",
    )
    parser.add_argument(
        "--bloques",
        default=str(RUTA_JSON_DEFECTO),
        help=f"Ruta al JSON de bloques (por defecto: {RUTA_JSON_DEFECTO})",
    )
    return parser.parse_args()

def aplanar_bloques(ruta_json):
    with open(ruta_json, encoding="utf-8") as f:
        bloques = json.load(f)

    filas = []
    for bloque in bloques:  
        for tx in bloque.get("transacciones", []):
            filas.append(
                {
                    "tx_hash": str(tx["tx_hash"]).strip(),
                    "origen": str(tx["origen"]).strip(),
                    "destino": str(tx["destino"]).strip(),
                    "monto_btc": float(tx.get("monto_btc") or 0.0),
                    "fee_btc": float(tx.get("fee_btc") or 0.0),
                    "timestamp": tx.get("timestamp"),
                    "bloque_idx": int(tx.get("bloque_idx")),
                }
            )
    return filas

def cargar_transferencias(driver, ruta_json=RUTA_JSON_DEFECTO, batch_size=1000):
    filas = aplanar_bloques(ruta_json)
    creadas = 0
    with driver.session(database=DB) as session:
        for inicio in range(0, len(filas), batch_size):
            lote = filas[inicio : inicio + batch_size]
            creadas += session.execute_write(
                lambda tx, l=lote: tx.run(CONSULTA_TRANSFIERE, filas=l).single()["creadas"]
            )

    return len(filas), creadas

if __name__ == "__main__":
    args = _parsear_argumentos()
    with GraphDatabase.driver(URI, auth=AUTH) as driver:
        driver.verify_connectivity()
        limpiar_base_datos(driver)
        crear_constraints_e_indices(driver)
        resumen = cargar_nodos_carteras(driver, args.csv, args.batch_size)
        for tipo, cantidad in resumen.items():
            print(f"{tipo}: {cantidad} nodos cargados")
        
        total, creadas = cargar_transferencias(driver, args.bloques)
        print(f"TRANSFIERE: {creadas} relaciones creadas de {total} transacciones")
        if creadas < total:
            print(f"Aviso: {total - creadas} transacciones descartadas (cartera origen/destino inexistente)")
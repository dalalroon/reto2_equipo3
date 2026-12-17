import argparse
from neo4j import GraphDatabase

URI = "bolt://neo4j:7687"
AUTH = ("neo4j", "P@ssw0rd")
DB = "neo4j"

CONSULTA_WASH_TRADING = """
MATCH p = (w:Wallet)-[ts:TRANSFIERE*3..6]->(w)
WHERE ($cartera_id IS NULL OR w.id = $cartera_id)
  AND ALL(t IN relationships(p) WHERE t.monto_btc > $monto_minimo)
  AND ALL(
      idx IN range(1, size(nodes(p)) - 2)
      WHERE NOT nodes(p)[idx] IN nodes(p)[0..idx - 1]
  )
WITH
    w.id AS cartera_origen,
    size(relationships(p)) AS saltos,
    [n IN nodes(p) | n.id] AS secuencia_nodos,
    reduce(total = 0.0, t IN relationships(p) | total + t.monto_btc) AS volumen_total_btc
RETURN
    cartera_origen,
    saltos,
    secuencia_nodos,
    round(volumen_total_btc * 100000000) / 100000000.0 AS volumen_total_btc
ORDER BY volumen_total_btc DESC, saltos ASC
"""


def detectar_ciclos_wash_trading(
    driver,
    monto_minimo: float = 1.0,
    cartera_id: str | None = None,
    limite: int | None = None,
) -> list[dict]:
    consulta = CONSULTA_WASH_TRADING
    parametros = {
        "monto_minimo": float(monto_minimo),
        "cartera_id": cartera_id.strip() if cartera_id else None,
    }

    if limite is not None:
        consulta = f"{consulta}\nLIMIT $limite"
        parametros["limite"] = int(limite)

    with driver.session(database=DB) as session:
        resultado = session.run(consulta, **parametros)
        return [registro.data() for registro in resultado]


def _parsear_argumentos():
    parser = argparse.ArgumentParser(
        description="Tarea 2.1 - Detección de ciclos de lavado (Wash Trading)."
    )
    parser.add_argument(
        "--monto-minimo",
        type=float,
        default=1.0,
        help="Importe mínimo en BTC exigido a cada transferencia del ciclo (por defecto: 1.0)",
    )
    parser.add_argument(
        "--cartera-id",
        type=str,
        default=None,
        help="Filtrar por una cartera origen concreta (opcional)",
    )
    parser.add_argument(
        "--limite",
        type=int,
        default=None,
        help="Número máximo de rutas a devolver (opcional)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parsear_argumentos()
    with GraphDatabase.driver(URI, auth=AUTH) as driver:
        driver.verify_connectivity()
        ciclos = detectar_ciclos_wash_trading(
            driver,
            monto_minimo=args.monto_minimo,
            cartera_id=args.cartera_id,
            limite=args.limite,
        )

    for ciclo in ciclos:
        ruta = " -> ".join(ciclo["secuencia_nodos"])
        print(
            f"Origen: {ciclo['cartera_origen']} | "
            f"Saltos: {ciclo['saltos']} | "
            f"Volumen: {ciclo['volumen_total_btc']} BTC | "
            f"Ruta: {ruta}"
        )
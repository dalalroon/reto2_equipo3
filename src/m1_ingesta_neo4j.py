from neo4j import GraphDatabase

URI = "bolt://neo4j:7687"
AUTH = ("neo4j", "P@ssw0rd")
DB = "neo4j"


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


if __name__ == "__main__":
    with GraphDatabase.driver(URI, auth=AUTH) as driver:
        driver.verify_connectivity()
        limpiar_base_datos(driver)
        crear_constraints_e_indices(driver)
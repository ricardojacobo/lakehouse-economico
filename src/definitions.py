from dagster import Definitions, asset

from src import bronze_inpc, gold_inpc, silver_inpc

CSV_LANDING = "data/landing/inpc_vigente.csv"


@asset(group_name="inpc", description="Ingesta cruda del CSV del INPC con trazabilidad.")
def bronce_inpc():
    bronze_inpc.main(CSV_LANDING)


@asset(
    deps=[bronce_inpc],
    group_name="inpc",
    description="Tipos, jerarquía, deduplicación, MERGE y reglas de calidad.",
)
def plata_inpc():
    silver_inpc.main()


@asset(
    deps=[plata_inpc],
    group_name="inpc",
    description="Variación mensual, anual y acumulada del año por concepto.",
)
def oro_inpc():
    gold_inpc.main()


defs = Definitions(assets=[bronce_inpc, plata_inpc, oro_inpc])

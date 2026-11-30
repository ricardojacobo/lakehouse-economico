# Lakehouse de datos económicos de México

Pipeline de datos con arquitectura medallón (bronce, plata, oro) sobre PySpark y Delta Lake, con datos del INPC del INEGI. Proyecto en construcción.

## Estado

- [x] Entorno: WSL2, Java 17, PySpark 3.5.3, Delta Lake 3.2.1
- [x] Bronce: ingesta cruda del INPC mensual con trazabilidad (fecha de ingesta, archivo, sha256, lote) e idempotencia por huella del archivo
- [x] Plata: tipos de dato, jerarquía de conceptos, deduplicación, MERGE idempotente y reglas de calidad con pruebas en pytest
- [x] Oro: variación mensual, anual y acumulada del año por concepto, calculadas por fecha (no por posición) y probadas con series sintéticas
- [ ] Dashboard sobre la capa oro
- [ ] Orquestación con Dagster y segunda fuente (Banxico)
- [ ] Integración continua con GitHub Actions

## Cómo ejecutarlo (Ubuntu en WSL2)

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    mkdir -p data/landing
    cp RUTA/inpc_vigente.csv data/landing/
    python -m src.bronze_inpc data/landing/inpc_vigente.csv

Requiere Java 17. El archivo `inpc_vigente.csv` es el conjunto de datos abiertos del INPC mensual del INEGI (2003 a octubre 2026, 2,002 filas).

## Datos

Los datos no se versionan en el repositorio (`data/` está en `.gitignore`).

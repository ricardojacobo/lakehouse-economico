# Lakehouse de datos económicos de México

Pipeline de datos con arquitectura medallón (bronce, plata, oro) sobre PySpark y Delta Lake, con datos del INPC del INEGI. Proyecto en construcción.

## Estado

- [x] Entorno: WSL2, Java 17, PySpark 3.5.3, Delta Lake 3.2.1
- [x] Bronce: ingesta cruda del INPC mensual con trazabilidad (fecha de ingesta, archivo, sha256, lote) e idempotencia por huella del archivo
- [x] Plata: tipos de dato, jerarquía de conceptos, deduplicación, MERGE idempotente y reglas de calidad con pruebas en pytest
- [x] Oro: variación mensual, anual y acumulada del año por concepto, calculadas por fecha (no por posición) y probadas con series sintéticas
- [ ] Dashboard sobre la capa oro
- [x] Orquestación con Dagster: bronce, plata y oro como activos con dependencias
- [ ] Segunda fuente (Banxico)
- [ ] Integración continua con GitHub Actions

## Cómo ejecutarlo (Ubuntu en WSL2)

    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
    mkdir -p data/landing
    cp RUTA/inpc_vigente.csv data/landing/

Cada capa por separado:

    python -m src.bronze_inpc data/landing/inpc_vigente.csv
    python -m src.silver_inpc
    python -m src.gold_inpc
    python -m pytest -q

O el pipeline completo con Dagster (interfaz en http://localhost:3000):

    dagster dev -m src.definitions

Requiere Java 17. El archivo `inpc_vigente.csv` es el conjunto de datos abiertos del INPC mensual del INEGI (2003 a octubre 2026, 2,002 filas).

## Pipeline

![Pipeline en Dagster](docs/dagster.png)

- **Bronce:** datos crudos como texto, con fecha de ingesta, archivo de origen, huella sha256 y lote. Si el archivo ya se ingirió, no escribe nada.
- **Plata:** fechas y números con tipo, jerarquía de conceptos, deduplicación y MERGE. Verifica nulos, duplicados, índices positivos, fechas en día 1 y meses faltantes.
- **Oro:** variación mensual, anual y acumulada del año por concepto. Las comparaciones se hacen por fecha y no por posición, así que un mes faltante no desplaza las variaciones.

## Datos

Los datos no se versionan en el repositorio (`data/` está en `.gitignore`).


import logging
import tempfile
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

import pandas as pd
import pendulum

from airflow.sdk import DAG, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook


LOGGER = logging.getLogger("ingestion_vehicles")

# Connexions configurées dans docker-compose.yml
CONN_SOURCE = "vehicles_postgres"
CONN_BRONZE = "bronze_hdfs"

TABLE = "vehicles_raw"
SCHEMA = "public"
DOSSIER_BRONZE = "/bronze/vehicles"



@task
def extraire_vers_bronze():

    # 1. Connexion à PostgreSQL
    source = PostgresHook(postgres_conn_id=CONN_SOURCE)
    engine = source.get_sqlalchemy_engine()

    query = f"SELECT * FROM {SCHEMA}.{TABLE}"
    chunksize = 10000

    total_lignes = 0

    try:
        # 2. Extraction par lots
        with tempfile.TemporaryDirectory() as dossier_local:

            chemin_local = Path(dossier_local) / "vehicles.parquet"

            with engine.connect() as connection:

                chunks = pd.read_sql_query(
                    query,
                    con=connection,
                    chunksize=chunksize,
                    coerce_float=False
                )

                writer = None

                try:
                    for chunk in chunks:

                        # 3. Conversion du lot en table Arrow
                        table = pa.Table.from_pandas(
                            chunk,
                            preserve_index=False
                        )

                        # Création du writer avec le schéma du premier lot
                        if writer is None:
                            writer = pq.ParquetWriter(
                                chemin_local,
                                table.schema,
                                compression="snappy"
                            )
                        else:
                            table = table.cast(writer.schema)

                        writer.write_table(table)

                        total_lignes += len(chunk)

                        LOGGER.info(
                            "Lot traité : %s lignes | Total : %s",
                            len(chunk),
                            total_lignes
                        )

                finally:
                    if writer is not None:
                        writer.close()

            if total_lignes == 0:
                LOGGER.info("Aucune donnée à extraire.")
                return

            # 4. Vérification du Parquet local
            parquet = pq.ParquetFile(chemin_local)

            if parquet.metadata.num_rows != total_lignes:
                raise ValueError("Nombre de lignes incorrect dans le Parquet.")

            LOGGER.info(
                "Parquet créé : %s lignes, %s octets",
                total_lignes,
                chemin_local.stat().st_size
            )

            # 5. Transfert vers HDFS
            hdfs = WebHDFSHook(
                webhdfs_conn_id=CONN_BRONZE
            )

            destination = f"{DOSSIER_BRONZE}/vehicles.parquet"

            hdfs.load_file(
                str(chemin_local),
                destination,
                overwrite=True
            )

            # 6. Vérification de la présence du fichier dans HDFS
            status = hdfs.get_conn().status(destination)

            if status is None:
                raise FileNotFoundError(
                    "Le fichier n'a pas été trouvé dans HDFS."
                )

            LOGGER.info(
                "Transfert réussi : %s lignes, fichier HDFS : %s, taille : %s octets",
                total_lignes,
                destination,
                status["length"]
            )

    finally:
        engine.dispose()

""" 
@task
def nettoyer_bronze():
 """  

with DAG(
    dag_id="ingestion_vehicles",
    description="Extraction PostgreSQL vers HDFS Bronze",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["vehicles", "ingestion", "bronze"],
) as dag:

    extraire_vers_bronze()

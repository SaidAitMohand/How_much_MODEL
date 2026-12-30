
import logging
import tempfile
from pathlib import Path
from io import BytesIO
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

 
@task
def nettoyer_bronze():
    #connexion à HDFS
    hdfs = WebHDFSHook(
        webhdfs_conn_id=CONN_BRONZE
    )

    #recupere le ficheir parquet
    dataset_original = hdfs.read_file(
        "/bronze/vehicles/vehicles.parquet"
    )
    df = pd.read_parquet(BytesIO(dataset_original), engine='pyarrow')

    #supprimer les colonnes "size" et "county"
    df = df.drop(columns=["size", "county"])

    #définir le schema pour le fichier nettoyé

    schema_vehicles = pa.schema([
        # Identifiants et informations de l'annonce
        pa.field("id", pa.int64(), nullable=False),
        pa.field("url", pa.string(), nullable=True),
        pa.field("region", pa.string(), nullable=True),
        pa.field("region_url", pa.string(), nullable=True),

        # Informations sur le véhicule
        pa.field("price", pa.float64(), nullable=True),
        pa.field("year", pa.float64(), nullable=True),
        pa.field("manufacturer", pa.string(), nullable=True),
        pa.field("model", pa.string(), nullable=True),
        pa.field("condition", pa.string(), nullable=True),
        pa.field("cylinders", pa.string(), nullable=True),
        pa.field("fuel", pa.string(), nullable=True),
        pa.field("odometer", pa.float64(), nullable=True),
        pa.field("title_status", pa.string(), nullable=True),
        pa.field("transmission", pa.string(), nullable=True),
        pa.field("VIN", pa.string(), nullable=True),
        pa.field("drive", pa.string(), nullable=True),
        pa.field("type", pa.string(), nullable=True),
        pa.field("paint_color", pa.string(), nullable=True),

        # Images et description
        pa.field("image_url", pa.string(), nullable=True),
        pa.field("description", pa.string(), nullable=True),

        # Localisation
        pa.field("state", pa.string(), nullable=True),
        pa.field("lat", pa.float64(), nullable=True),
        pa.field("long", pa.float64(), nullable=True),

        # Informations sur l'annonce
        pa.field("posting_date", pa.string(), nullable=True),
        pa.field("seller_type", pa.string(), nullable=True),
        pa.field("title", pa.string(), nullable=True),
        pa.field("updated_date", pa.string(), nullable=True),

        # Adresse
        pa.field("address_street", pa.string(), nullable=True),
        pa.field("address_city", pa.string(), nullable=True),
        pa.field("address_state", pa.string(), nullable=True),
        pa.field("address_postal_code", pa.string(), nullable=True),
        pa.field("address_country", pa.string(), nullable=True),

        # Informations complémentaires
        pa.field("image_count", pa.int64(), nullable=False),
        pa.field("image_urls", pa.string(), nullable=True),
        pa.field("delivery_available", pa.int64(), nullable=False),
        pa.field("odometer_broken", pa.int64(), nullable=False),
        pa.field("odometer_rolled_over", pa.int64(), nullable=False),
        pa.field("monthly_payment", pa.string(), nullable=True),
        pa.field("other_attributes", pa.string(), nullable=True),
    ])
          
    #On remplace les années incohérentes par des valeurs manquantes plutôt que de supprimer les annonces entières
    df.loc[
        (df["year"] < 1900) | (df["year"] > 2026),
        "year"
    ] = None

    #Nettoyer les kilométrages
    df.loc[df["odometer"] < 0, "odometer"] = None

    #Cela supprime les espaces inutiles et transforme les chaînes vides en valeurs manquantes.
    colonnes_texte = df.select_dtypes(include=["object", "str"]).columns

    for colonne in colonnes_texte:
        df[colonne] = df[colonne].str.strip()
        df[colonne] = df[colonne].replace("", None)

    #Uniformiser certaines catégories
    colonnes_categories = [
        "manufacturer",
        "fuel",
        "transmission",
        "condition",
        "drive",
        "type",
        "paint_color"
    ]

    for colonne in colonnes_categories:
        df[colonne] = df[colonne].str.lower().str.strip()

    #conversion de la colonne price en nombre decimal
    df["price"] = pd.to_numeric(df["price"], errors="coerce")

    #Conversion selon le schéma
    df = pa.Table.from_pandas(
        df,
        schema=schema_vehicles,
        preserve_index=False,
        safe=True
    )

    print("Dimensions après nettoyage :", df.shape)
    print("Nombre de colonnes :", df.num_columns)
    print("Nombre de lignes :", df.num_rows)

with DAG(
    dag_id="ingestion_vehicles",
    description="Extraction PostgreSQL vers HDFS Bronze",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["vehicles", "ingestion", "bronze", "silver"],
) as dag:

    extraction = extraire_vers_bronze()
    nettoyage = nettoyer_bronze()

    extraction >> nettoyage

""" ------------   Ingestion des données dans PostgreSQL -------------- """
import pandas as pd
from sqlalchemy import Text
from DB_Connexion import engine, CSV_file_path

#lire le fichier CSV
vehicles_df = pd.read_csv(CSV_file_path)
print("Dataset chargé :", vehicles_df.shape)

#importer le dataframe vers la base de données PostgreSQL
vehicles_df.to_sql(
    name="vehicles_raw",
    con=engine,
    schema="public",
    if_exists="fail",
    index=False,
    chunksize=5000,
    dtype={
        "price": Text()
    }
)
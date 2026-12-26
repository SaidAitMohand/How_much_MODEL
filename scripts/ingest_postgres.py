""" ------------   Ingestion des données dans PostgreSQL -------------- """
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, Text
from sqlalchemy.engine import URL
from dotenv import load_dotenv

# Récupérer la racine du projet et le chemin vers le ficheir CSV 
project_root = Path(__file__).resolve().parent.parent
CSV_file_path = project_root / "data" / "vehicles.csv"

# Charger les variables d'environnement
load_dotenv(project_root / ".env")

POSTGRES_DB=os.getenv("POSTGRES_DB")
POSTGRES_USER=os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD=os.getenv("POSTGRES_PASSWORD")


#lire le fichier CSV
vehicles_df = pd.read_csv(CSV_file_path)
print("Dataset chargé :", vehicles_df.shape)

#----------------------- Connexion à la base de données PostgreSQL ------------------------

# Créer l'URL de connexion à la base de données PostgreSQL
DATABASE_URL = URL.create(
    "postgresql+psycopg",
    username=POSTGRES_USER,
    password=POSTGRES_PASSWORD,
    host="localhost",
    port=5434,
    database=POSTGRES_DB
)

# Créer le moteur SQLAlchemy
engine = create_engine(DATABASE_URL)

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
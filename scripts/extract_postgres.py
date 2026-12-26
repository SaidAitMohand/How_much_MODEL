""" Extraction des données depuis PostgreSQL et creation d'un fichier Parquet """
from DB_Connexion import engine, project_root
import pandas as pd

# Chemins du projet
OUTPUT_DIR = project_root / "data" / "bronze"
OUTPUT_FILE = OUTPUT_DIR / "vehicles.parquet"

def extract_vehicles():

    print("Extraction depuis PostgreSQL...")

    vehicles_df = pd.read_sql_query(
        "SELECT * FROM public.vehicles_raw",
        con=engine
    )

    print(f"Données extraites : {vehicles_df.shape}")

    # Création du dossier de destination
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Export au format Parquet
    vehicles_df.to_parquet(
        OUTPUT_FILE,
        engine="pyarrow",
        index=False
    )

    print(f"Fichier Parquet créé : {OUTPUT_FILE}")
    print(f"Taille : {OUTPUT_FILE.stat().st_size / (1024**2):.2f} MB")


if __name__ == "__main__":
    try:
        extract_vehicles()
    finally:
        engine.dispose()

"""Ce script est fait pour la verification du fichier parquet dans le dossier bronze 
et pour l'analyse des données contenues dans ce fichier pour choisir le bon processus de nettoyage."""

from io import BytesIO
from pathlib import Path
import pandas as pd
from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook

project_root = Path(__file__).resolve().parent.parent
CONN_BRONZE = "bronze_hdfs"

#Se connecter à HDFS
hdfs = WebHDFSHook(
    webhdfs_conn_id=CONN_BRONZE
)

#recupere le ficheir parquet
dataset_original = hdfs.read_file(
    "/bronze/vehicles/vehicles.parquet"
)
df = pd.read_parquet(BytesIO(dataset_original), engine='pyarrow')

#verification et analyse du dataframe 
print(df.shape)
print(df.info())
print("les valeurs manquantes par colonne")
print(df.isnull().sum())

print("\nLes doublons :", 
      df.duplicated().sum()
)

print("\nStatistiques descriptives pour les colonnes 'price' :")
print(df["price"].describe())

#Cette instruction compte le nombre d'occurrences de chaque prix
print("\nLes occurrences de chaque prix :")
print(df["price"].value_counts().head(10))
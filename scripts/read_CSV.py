""" ------------   Lecture du CSV & une premiere analyse des données -------------- """

import pandas as pd 

vehicles_df = pd.read_csv('data/vehicles.csv')

print(vehicles_df.head())
print("Dimensions :", vehicles_df.shape)
print("\nTypes des colonnes :")
print(vehicles_df.dtypes)

print("\n--- Informations générales ---")
vehicles_df.info()

print("\n--- Valeurs manquantes ---")
print(vehicles_df.isnull().sum().sort_values(ascending=False))

print("\n--- Statistiques descriptives ---")
print(vehicles_df.describe(include="all").T)
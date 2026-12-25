# Environnement Data Engineering — prédiction des prix automobiles

Cette pile reprend **la configuration technique du mini-project du professeur** : mêmes images publiées, mêmes versions (Airflow 3.3.2, Hadoop 3.5.0, PostgreSQL 18.0), mêmes Dockerfiles, mêmes réglages de sécurité, réseaux, volumes, healthchecks et démarrage Airflow. Seuls les éléments métier de la boutique ont été retirés.

## Services

- `postgres` : PostgreSQL 18, base vide `vehicles`, port hôte `5434`.
- `airflow-db` : base interne Airflow, non exposée.
- `namenode` et `datanode` : HDFS.
- `hdfs-init` : crée `/bronze` et `/silver`.
- `airflow` : Airflow 3.3.2, UI sur `http://localhost:8081`.

Interface HDFS : `http://localhost:9870`.

## Préparation sous Windows

Utilise le même terminal et le même contexte Docker que celui dans lequel `make up` fonctionne déjà dans le `mini-project`. Ne bascule pas de shell et ne réinstalle pas GNU Make, Docker ou uv.

1. Copie `.env.example` en `.env` (PowerShell : `Copy-Item .env.example .env`).
2. Remplace les trois mots de passe d'exemple dans `.env` par des valeurs personnelles alphanumériques. Ne partage pas ce fichier.
3. Dans le dossier de cet environnement, exécute :

```powershell
make pull
make up
make ps
```

`make up` utilise exactement la stratégie du professeur : `--no-build --pull always --wait --wait-timeout 300 -d`. Il télécharge les images préconstruites puis attend les healthchecks.

Si les images du registre ne sont pas publiées/accessibles, utilise `make up-local` (construction locale, plus longue).

## Connexion PostgreSQL

Depuis l'hôte : `localhost:5434`, base `vehicles`, utilisateur `postgres`, mot de passe `POSTGRES_PASSWORD`.
Depuis les conteneurs : hôte `postgres`, port `5432`.

Airflow contient une connexion préconfigurée `vehicles_postgres`.

## Commandes

- `make pull` : télécharger les images.
- `make up` : démarrer la pile sans build local.
- `make up-local` : construire et démarrer localement.
- `make ps` : état des conteneurs.
- `make logs` : journaux.
- `make down` : arrêter sans supprimer les données.
- `make bronze` : lister HDFS Bronze.
- `make reset` : supprimer les volumes et les données après confirmation.

Aucun dataset, schéma métier, script de génération, DAG de boutique ou notebook n'est inclus : on les construira pour le projet automobile.

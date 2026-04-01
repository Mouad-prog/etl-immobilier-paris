# ETL Immobilier Paris 🏠

Pipeline ETL pour l'analyse des prix immobiliers parisiens (2020-2023) et leurs corrélations avec les indicateurs socio-économiques.

## 📹 Vidéo de présentation

[![YouTube](https://img.shields.io/badge/YouTube-Démonstration-red?logo=youtube)](https://youtu.be/1vCHWzVs0fc)

## 🎯 Problématique

> Dans quelle mesure les indicateurs socio-économiques des quartiers parisiens (revenu médian, taux de pauvreté, niveau de diplôme) déterminent-ils les prix de l'immobilier entre 2020 et 2023 ?

## 📊 Résultats clés

| Indicateur | Corrélation (r) |
|------------|-----------------|
| Revenu médian | **+0.51** |
| Taux de pauvreté | **-0.52** |
| Part diplômés sup. | **+0.52** |

- **254 740 transactions** analysées
- **80 quartiers** parisiens
- Prix moyen : **9 498 €/m²**

## 🏗️ Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  PostgreSQL │◄───│   Airflow   │───►│  Power BI   │
│     15      │    │    2.8.0    │    │  Dashboard  │
└─────────────┘    └─────────────┘    └─────────────┘
```

## 🚀 Démarrage rapide

### Prérequis

- Docker Desktop
- Python 3.11+
- Power BI Desktop (optionnel)

### Installation

```powershell
# Cloner le repo
git clone https://github.com/Mouad-prog/etl-immobilier-paris.git
cd etl-immobilier-paris

# Démarrer l'infrastructure
.\start.ps1

# Ou avec Docker Compose
docker-compose up -d
```

### Accès aux services

| Service | URL | Identifiants |
|---------|-----|--------------|
| Airflow | http://localhost:8080 | admin / admin |
| pgAdmin | http://localhost:5050 | admin@sid.fr / admin |
| PostgreSQL | localhost:5432 | sid_user / sid_password |

## 📁 Structure du projet

```
etl-immobilier-paris/
├── docker-compose.yml      # Infrastructure Docker
├── data_preparation.py     # Script ETL principal
├── start.ps1 / stop.ps1    # Scripts de démarrage
├── sql/
│   ├── schema_postgres.sql # Schéma en étoile
│   ├── chargement_postgres.py
│   └── analyse_kpis.sql    # KPIs et vues analytiques
├── dags/
│   └── etl_immobilier_paris.py  # DAG Airflow
├── config/
│   ├── alertes_config.json
│   └── schema_power_bi.json
└── data/raw/               # À télécharger (voir ci-dessous)
```

## 📥 Données sources

Les fichiers de données ne sont pas inclus dans ce repo. Téléchargez-les depuis les sources officielles :

| Fichier | Source | Lien |
|---------|--------|------|
| `dvf_paris_2020_2023.csv` | DVF (data.gouv.fr) | [Télécharger](https://www.data.gouv.fr/fr/datasets/demandes-de-valeurs-foncieres/) |
| `filosofi_iris_paris_2017_2021.csv` | INSEE Filosofi | [Télécharger](https://www.insee.fr/fr/statistiques/6036907) |
| `recensement_iris_paris_2014_2020.csv` | INSEE Recensement | [Télécharger](https://www.insee.fr/fr/statistiques/6544333) |
| `quartiers_administratifs_paris.csv` | Open Data Paris | [Télécharger](https://opendata.paris.fr/explore/dataset/quartier_paris/) |

Placez les fichiers dans `data/raw/` avant d'exécuter le pipeline.

## 📈 Schéma en étoile

```
                    ┌─────────────────┐
                    │  arrondissement │
                    └────────┬────────┘
                             │
┌───────────┐    ┌───────────┴───────────┐    ┌───────────┐
│ trimestre │────│     transactions      │────│ type_bien │
└───────────┘    │      (254 740)        │    └───────────┘
                 └───────────┬───────────┘
                             │
                    ┌────────┴────────┐
                    │    quartier     │
                    │ (socio-éco)     │
                    └─────────────────┘
```

## 🔄 Pipeline Airflow

Le DAG `etl_immobilier_paris` s'exécute chaque lundi à 06h00 :

```
t1_extract → t2_validate → t3_transform → t4_load → t5_kpis → t6_alerts
```

## 👤 Auteur

**EL ASRI MOUAD** — DATA INE2  
Institut National des Postes et Télécommunications (INPT)

## 📄 Licence

Ce projet est développé dans le cadre du module SID (Systèmes d'Information Décisionnels).

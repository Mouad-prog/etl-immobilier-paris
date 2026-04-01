"""
dags/etl_immobilier_paris.py
BLOC 4 — DAG Airflow : ETL Immobilier Paris
Auteur : EL ASRI MOUAD — DATA INE2

Problématique : Dans quelle mesure les indicateurs socio-économiques
(revenu médian, taux de pauvreté, diplôme) déterminent-ils les prix
de l'immobilier parisien 2020–2023 ?

Pipeline : t1_extract >> t2_validate >> t3_transform >>
           t4_load >> t5_kpis >> t6_alerts
Schedule : chaque lundi 06h00 (0 6 * * 1)
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from airflow.decorators import dag, task
from airflow.hooks.postgres_hook import PostgresHook
from airflow.operators.empty import EmptyOperator

# ─────────────────────────────────────────────────────────────────
#  Chemins (résolus relativement à /opt/airflow dans le container)
# ─────────────────────────────────────────────────────────────────
# En production Docker, le répertoire de travail est /opt/airflow
# Les volumes montés : ./dags → /opt/airflow/dags
# Les données sont à placer dans un volume partagé ou copiées dans
# le container. Ici on utilise des chemins configurables via Airflow
# Variables (Admin → Variables).

RAW_DIR     = Path(os.getenv("SID_RAW_DIR",     "/opt/airflow/data/raw"))
EXPORTS_DIR = Path(os.getenv("SID_EXPORTS_DIR", "/opt/airflow/exports"))
LOGS_DIR    = Path(os.getenv("SID_LOGS_DIR",    "/opt/airflow/logs"))
CONFIG_PATH = Path(os.getenv("SID_CONFIG_PATH", "/opt/airflow/config/alertes_config.json"))

POSTGRES_CONN_ID = "postgres_sid"

# Fichiers sources attendus
RAW_FILES = {
    "dvf":          "dvf_paris_2020_2023.csv",
    "filosofi":     "filosofi_iris_paris_2017_2021.csv",
    "quartiers":    "quartiers_administratifs_paris.csv",
    "recensement":  "recensement_iris_paris_2014_2020.csv",
}

# ─────────────────────────────────────────────────────────────────
#  Paramètres par défaut du DAG
# ─────────────────────────────────────────────────────────────────
default_args = {
    "owner":            "EL ASRI MOUAD",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
}


# ─────────────────────────────────────────────────────────────────
#  DAG
# ─────────────────────────────────────────────────────────────────
@dag(
    dag_id="etl_immobilier_paris",
    description="ETL Immobilier Paris — enrichissement socio-économique",
    schedule="0 6 * * 1",          # chaque lundi 06h00
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["sid", "immobilier", "paris", "etl"],
)
def etl_immobilier_paris():

    # ─────────────────────────────────────────────────────────────
    #  T1 : EXTRACT — vérification et lecture des sources
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t1_extract")
    def t1_extract() -> dict:
        """
        Vérifie l'existence et la non-vacuité de chaque fichier source.
        Retourne un dict avec les statistiques de chaque fichier.
        Déclenche FileNotFoundError si un fichier manque → retry automatique.
        """
        EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
        LOGS_DIR.mkdir(parents=True, exist_ok=True)

        rapport = {}
        for cle, nom in RAW_FILES.items():
            chemin = RAW_DIR / nom
            if not chemin.exists():
                raise FileNotFoundError(
                    f"Fichier source manquant : {chemin}\n"
                    f"Placez les fichiers dans {RAW_DIR} et relancez."
                )
            # Détecter le séparateur
            for sep in [",", ";", "\t"]:
                try:
                    df_test = pd.read_csv(chemin, sep=sep, nrows=5)
                    if df_test.shape[1] > 1:
                        break
                except Exception:
                    continue

            df_head = pd.read_csv(chemin, sep=sep, low_memory=False)
            nb = len(df_head)
            if nb == 0:
                raise ValueError(f"Fichier vide : {chemin}")

            rapport[cle] = {
                "fichier":   nom,
                "sep":       sep,
                "nb_lignes": nb,
                "nb_cols":   len(df_head.columns),
                "colonnes":  list(df_head.columns),
            }
            logging.info("✅ %s — %d lignes, %d colonnes", nom, nb, len(df_head.columns))

        return rapport

    # ─────────────────────────────────────────────────────────────
    #  T2 : VALIDATE — contrôle qualité DVF
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t2_validate")
    def t2_validate(rapport_extract: dict) -> dict:
        """
        Contrôles qualité sur le fichier DVF (colonnes critiques,
        types, nombre de lignes).
        Pousse un rapport JSON via XCom pour t6_alerts.
        Lève ValueError si nb_lignes < 20 000 → retry.
        """
        cfg = _load_config()
        info_dvf = rapport_extract["dvf"]

        chemin = RAW_DIR / info_dvf["fichier"]
        sep    = info_dvf["sep"]
        df     = pd.read_csv(chemin, sep=sep, low_memory=False)

        COLS_CRITIQUES = [
            "id_mutation", "date_mutation", "valeur_fonciere",
            "surface_reelle_bati", "code_quartier", "type_local",
        ]
        manquantes = [c for c in COLS_CRITIQUES if c not in df.columns]
        if manquantes:
            raise ValueError(
                f"Colonnes critiques manquantes dans DVF : {manquantes}\n"
                f"Colonnes présentes : {list(df.columns)}"
            )

        nb_lignes     = len(df)
        nb_null_prix  = int(df["valeur_fonciere"].isna().sum())
        nb_null_surf  = int(df["surface_reelle_bati"].isna().sum())
        types_biens   = df["type_local"].unique().tolist()

        if nb_lignes < cfg["nb_transactions"]["min_lignes_brutes"]:
            raise ValueError(
                f"DVF contient seulement {nb_lignes} lignes "
                f"(minimum attendu : {cfg['nb_transactions']['min_lignes_brutes']})"
            )

        rapport_validation = {
            "statut":           "OK",
            "nb_lignes_brutes": nb_lignes,
            "nb_null_prix":     nb_null_prix,
            "nb_null_surf":     nb_null_surf,
            "types_biens":      types_biens,
            "pct_null_prix":    round(nb_null_prix / nb_lignes * 100, 2),
            "pct_null_surf":    round(nb_null_surf / nb_lignes * 100, 2),
            "run_date":         datetime.now().isoformat(),
        }
        logging.info("Validation DVF OK — %d lignes, %d NULL prix",
                     nb_lignes, nb_null_prix)
        return rapport_validation

    # ─────────────────────────────────────────────────────────────
    #  T3 : TRANSFORM — enrichissement et calculs
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t3_transform")
    def t3_transform(rapport_extract: dict, rapport_validation: dict) -> dict:
        """
        Reproduit la logique de data_preparation.py :
        - Filtre IQR prix_m2
        - Calcul prix_m2, temporalité, jointures socio-éco
        - Enrichissement indice_accessibilite, categorie_marche
        Retourne des métriques de transformation (pas le DataFrame,
        celui-ci est écrit dans exports/).
        """
        cfg = _load_config()
        prix_min = cfg["prix_m2"]["min"]
        prix_max = cfg["prix_m2"]["max"]

        # ── DVF ──
        fpath_dvf = RAW_DIR / rapport_extract["dvf"]["fichier"]
        sep_dvf   = rapport_extract["dvf"]["sep"]
        dvf = pd.read_csv(fpath_dvf, sep=sep_dvf, low_memory=False)

        dvf = dvf.dropna(subset=["valeur_fonciere", "surface_reelle_bati"])
        dvf = dvf[(dvf["valeur_fonciere"] > 0) & (dvf["surface_reelle_bati"] > 0)]
        dvf["prix_m2"] = dvf["valeur_fonciere"] / dvf["surface_reelle_bati"]
        dvf_f = dvf[(dvf["prix_m2"] >= prix_min) & (dvf["prix_m2"] <= prix_max)].copy()

        dvf_f["date_mutation"] = pd.to_datetime(
            dvf_f["date_mutation"], format="mixed", dayfirst=False
        )
        dvf_f["annee"]     = dvf_f["date_mutation"].dt.year
        dvf_f["trimestre"] = dvf_f["date_mutation"].dt.quarter
        dvf_f["mois"]      = dvf_f["date_mutation"].dt.month

        # ── Filosofi ──
        fpath_filo = RAW_DIR / rapport_extract["filosofi"]["fichier"]
        sep_filo   = rapport_extract["filosofi"]["sep"]
        filosofi   = pd.read_csv(fpath_filo, sep=sep_filo, low_memory=False)

        annee_max = filosofi.groupby("num_quartier")["annee"].max().reset_index()
        annee_max.columns = ["num_quartier", "annee_max"]
        filosofi = filosofi.merge(annee_max, on="num_quartier")
        filosofi_rec = filosofi[filosofi["annee"] == filosofi["annee_max"]]
        filosofi_agg = (
            filosofi_rec.groupby("num_quartier")
            .apply(lambda g: pd.Series({
                "revenu_median": np.average(
                    g["revenu_fiscal_median"], weights=g["nb_menages_fiscaux"]
                ),
                "taux_pauvrete": np.average(
                    g["taux_pauvrete"], weights=g["nb_menages_fiscaux"]
                ),
            }))
            .reset_index()
        )

        # ── Recensement ──
        fpath_rec = RAW_DIR / rapport_extract["recensement"]["fichier"]
        sep_rec   = rapport_extract["recensement"]["sep"]
        rec = pd.read_csv(fpath_rec, sep=sep_rec, low_memory=False)
        rec_2020 = rec[rec["annee"] == 2020]
        rec_agg  = (
            rec_2020.groupby("num_quartier")
            .agg(part_diplomes_sup=("part_diplomes_sup", "mean"))
            .reset_index()
        )

        # ── Quartiers ──
        fpath_qrt = RAW_DIR / rapport_extract["quartiers"]["fichier"]
        sep_qrt   = rapport_extract["quartiers"]["sep"]
        quartiers = pd.read_csv(fpath_qrt, sep=sep_qrt, low_memory=False)
        quartiers_slim = quartiers[["code_quartier", "nom_quartier", "arrondissement"]].copy()

        # ── Jointures ──
        df = dvf_f.merge(quartiers_slim, on="code_quartier", how="left")
        df = df.merge(
            filosofi_agg, left_on="code_quartier", right_on="num_quartier", how="left"
        )
        if "num_quartier" in df.columns:
            df.drop(columns=["num_quartier"], inplace=True)
        df = df.merge(
            rec_agg, left_on="code_quartier", right_on="num_quartier", how="left"
        )
        if "num_quartier" in df.columns:
            df.drop(columns=["num_quartier"], inplace=True)

        # ── Indicateurs ──
        df["indice_accessibilite"] = (df["revenu_median"] / df["prix_m2"]).round(4)
        df["categorie_marche"] = np.where(
            df["prix_m2"] > 12000, "Premium",
            np.where(df["prix_m2"] > 9000, "Intermédiaire", "Accessible")
        )

        # ── Export intermédiaire ──
        EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
        out = EXPORTS_DIR / "transactions_master.csv"
        df.to_csv(out, index=False, encoding="utf-8-sig")

        # Corrélation Pearson
        valid = df[["revenu_median", "prix_m2"]].dropna()
        r = float(np.corrcoef(valid["revenu_median"].values, valid["prix_m2"].values)[0, 1])

        metriques = {
            "nb_lignes_brutes":   int(rapport_validation["nb_lignes_brutes"]),
            "nb_lignes_filtrees": int(len(df)),
            "prix_m2_moyen":      round(float(df["prix_m2"].mean()), 2),
            "prix_m2_median":     round(float(df["prix_m2"].median()), 2),
            "r_pearson":          round(r, 4),
            "run_date":           datetime.now().isoformat(),
        }
        logging.info(
            "Transform OK — %d transactions, prix_m2 moyen %.0f €, r=%.4f",
            len(df), df["prix_m2"].mean(), r
        )
        return metriques

    # ─────────────────────────────────────────────────────────────
    #  T4 : LOAD — chargement UPSERT dans PostgreSQL
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t4_load")
    def t4_load(metriques_transform: dict) -> dict:
        """
        Charge transactions_master.csv dans PostgreSQL via PostgresHook.
        Utilise INSERT ... ON CONFLICT UPDATE pour l'idempotence.
        Vérifie le nombre de lignes après chargement.

        PRÉREQUIS Airflow UI :
          Admin → Connections → Add :
            Conn Id   : postgres_sid
            Conn Type : Postgres
            Host      : postgres   (nom du service Docker)
            Schema    : sid_immobilier
            Login     : sid_user
            Password  : sid_password
            Port      : 5432
        """
        try:
            hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
            hook.get_conn()
        except Exception as e:
            raise RuntimeError(
                f"❌ STOP — PostgresHook ne trouve pas la connexion '{POSTGRES_CONN_ID}'.\n\n"
                f"Configurez-la dans Airflow UI :\n"
                f"  Admin → Connections → (+) Add\n"
                f"  Conn Id   : {POSTGRES_CONN_ID}\n"
                f"  Conn Type : Postgres\n"
                f"  Host      : postgres\n"
                f"  Schema    : sid_immobilier\n"
                f"  Login     : sid_user\n"
                f"  Password  : sid_password\n"
                f"  Port      : 5432\n\n"
                f"Erreur originale : {e}"
            )

        master_path = EXPORTS_DIR / "transactions_master.csv"
        if not master_path.exists():
            raise FileNotFoundError(f"transactions_master.csv introuvable : {master_path}")

        df = pd.read_csv(master_path, low_memory=False, parse_dates=["date_mutation"])

        engine = hook.get_sqlalchemy_engine()

        # Résoudre les FK (même logique que chargement_postgres.py)
        with engine.connect() as conn:
            qrt_map  = pd.read_sql("SELECT id_quartier, code_quartier FROM quartier", conn)
            trim_map = pd.read_sql("SELECT id_trimestre, annee, trimestre FROM trimestre", conn)
            type_map = pd.read_sql("SELECT id_type_bien, type_bien FROM type_bien", conn)

        qrt_lookup  = dict(zip(qrt_map["code_quartier"],  qrt_map["id_quartier"]))
        type_lookup = dict(zip(type_map["type_bien"],     type_map["id_type_bien"]))
        trim_map["key"] = trim_map["annee"].astype(str) + "_" + trim_map["trimestre"].astype(str)
        trim_lookup = dict(zip(trim_map["key"], trim_map["id_trimestre"]))

        # Ajouter les trimestres manquants si besoin
        df["annee"]     = pd.to_datetime(df["date_mutation"]).dt.year
        df["trimestre"] = pd.to_datetime(df["date_mutation"]).dt.quarter
        df["_trim_key"] = df["annee"].astype(str) + "_" + df["trimestre"].astype(str)

        nouvelles_periodes = [
            k for k in df["_trim_key"].unique() if k not in trim_lookup
        ]
        if nouvelles_periodes:
            logging.info("Nouveaux trimestres détectés : %s", nouvelles_periodes)
            from sqlalchemy import text as sqlt
            with engine.begin() as conn:
                for k in nouvelles_periodes:
                    a, tr = k.split("_")
                    lib = f"{a}-T{tr}"
                    conn.execute(sqlt(
                        "INSERT INTO trimestre (annee, trimestre, libelle) "
                        "VALUES (:a,:t,:l) ON CONFLICT (annee,trimestre) DO NOTHING"
                    ), {"a": int(a), "t": int(tr), "l": lib})
            # Recharger
            with engine.connect() as conn:
                trim_map2 = pd.read_sql(
                    "SELECT id_trimestre, annee, trimestre FROM trimestre", conn
                )
            trim_map2["key"] = trim_map2["annee"].astype(str) + "_" + trim_map2["trimestre"].astype(str)
            trim_lookup = dict(zip(trim_map2["key"], trim_map2["id_trimestre"]))

        df["id_quartier"]  = df["code_quartier"].map(qrt_lookup)
        df["id_trimestre"] = df["_trim_key"].map(trim_lookup)
        df["id_type_bien"] = df["type_local"].map(type_lookup)

        orphanes = df[df["id_quartier"].isna() | df["id_trimestre"].isna() | df["id_type_bien"].isna()]
        if len(orphanes) > 0:
            raise ValueError(
                f"❌ {len(orphanes)} FK orphelines détectées — chargement annulé.\n"
                f"{orphanes[['code_quartier','_trim_key','type_local']].head(10)}"
            )

        # Préparer les colonnes finales
        tx = df[[
            "id_quartier", "id_trimestre", "id_type_bien",
            "valeur_fonciere", "surface_reelle_bati", "prix_m2",
            "nombre_pieces_principales", "date_mutation"
        ]].rename(columns={
            "valeur_fonciere":           "prix",
            "surface_reelle_bati":       "surface_m2",
            "nombre_pieces_principales": "nb_pieces",
            "date_mutation":             "date_vente",
        })

        # UPSERT : on vide la table et recharge (idempotent pour ce volume)
        from sqlalchemy import text as sqlt
        with engine.begin() as conn:
            conn.execute(sqlt("TRUNCATE TABLE transactions RESTART IDENTITY"))

        BATCH = 10_000
        with engine.begin() as conn:
            for start in range(0, len(tx), BATCH):
                tx.iloc[start:start + BATCH].to_sql(
                    "transactions", conn,
                    if_exists="append", index=False, method="multi"
                )

        # Vérification
        n_pg = hook.get_first("SELECT COUNT(*) FROM transactions")[0]
        if n_pg < metriques_transform["nb_lignes_filtrees"] * 0.99:
            raise ValueError(
                f"Chargement incomplet : {n_pg} lignes en base "
                f"vs {metriques_transform['nb_lignes_filtrees']} attendues"
            )

        logging.info("✅ Chargement OK — %d transactions en base", n_pg)
        return {"nb_lignes_chargees": int(n_pg), "run_date": datetime.now().isoformat()}

    # ─────────────────────────────────────────────────────────────
    #  T5 : KPIs — export des vues CSV pour Power BI
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t5_kpis")
    def t5_kpis(info_load: dict) -> dict:
        """
        Exécute les vues SQL du BLOC 3 et exporte 5 CSV dans exports/
        pour alimentation directe de Power BI.
        """
        hook   = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()
        EXPORTS_DIR.mkdir(parents=True, exist_ok=True)

        exports = {
            "kpi_arrondissement.csv": """
                SELECT arrondissement, nom_arrondissement, nb_transactions,
                       prix_m2_moyen, prix_m2_median, volume_m_euros, categorie_marche
                FROM v_prix_arrondissement
                ORDER BY prix_m2_moyen DESC
            """,
            "evolution_trimestrielle.csv": """
                SELECT annee, trimestre, periode, type_bien,
                       nb_transactions, prix_m2_moyen, volume_m_euros, ecart_type_prix_m2
                FROM v_evolution_trimestrielle
                ORDER BY annee, trimestre, type_bien
            """,
            "comparaison_type_bien.csv": """
                SELECT tb.type_bien,
                       COUNT(*)                                        AS nb_transactions,
                       ROUND(AVG(t.prix_m2)::numeric, 2)              AS prix_m2_moyen,
                       ROUND(SUM(t.prix)::numeric / 1e6, 2)           AS volume_M_euros,
                       ROUND(COUNT(*)*100.0/SUM(COUNT(*)) OVER(), 2)  AS part_marche_pct
                FROM transactions t
                JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
                GROUP BY tb.type_bien
                ORDER BY nb_transactions DESC
            """,
            "accessibilite_marche.csv": """
                SELECT code_quartier, nom_quartier, arrondissement,
                       revenu_median, taux_pauvrete, part_diplomes_sup,
                       prix_m2_moyen, indice_accessibilite,
                       nb_transactions, categorie_marche
                FROM v_accessibilite_marche
                ORDER BY indice_accessibilite DESC
            """,
            "transactions_master.csv": """
                SELECT t.id_transaction, t.date_vente, t.prix, t.surface_m2,
                       t.prix_m2, t.nb_pieces,
                       q.code_quartier, q.nom_quartier, q.arrondissement,
                       q.revenu_median, q.taux_pauvrete, q.part_diplomes_sup,
                       tr.annee, tr.trimestre, tr.libelle AS periode,
                       tb.type_bien,
                       ROUND((q.revenu_median / NULLIF(t.prix_m2,0))::numeric,4)
                           AS indice_accessibilite,
                       CASE WHEN t.prix_m2>12000 THEN 'Premium'
                            WHEN t.prix_m2>9000  THEN 'Intermédiaire'
                            ELSE 'Accessible' END AS categorie_marche
                FROM transactions t
                JOIN quartier   q  ON q.id_quartier   = t.id_quartier
                JOIN trimestre  tr ON tr.id_trimestre = t.id_trimestre
                JOIN type_bien  tb ON tb.id_type_bien = t.id_type_bien
            """,
        }

        rapport_exports = {}
        with engine.connect() as conn:
            for nom_csv, requete in exports.items():
                df_exp = pd.read_sql(requete, conn)
                chemin = EXPORTS_DIR / nom_csv
                df_exp.to_csv(chemin, index=False, encoding="utf-8-sig")
                rapport_exports[nom_csv] = len(df_exp)
                logging.info("Export %s — %d lignes", nom_csv, len(df_exp))

        return {"exports": rapport_exports, "run_date": datetime.now().isoformat()}

    # ─────────────────────────────────────────────────────────────
    #  T6 : ALERTS — vérification des seuils et journalisation
    # ─────────────────────────────────────────────────────────────
    @task(task_id="t6_alerts")
    def t6_alerts(
        rapport_validation: dict,
        metriques_transform: dict,
        info_load: dict,
        rapport_kpis: dict,
    ) -> None:
        """
        Agrège tous les rapports XCom et vérifie les seuils configurés
        dans config/alertes_config.json.
        Écrit les alertes dans logs/alertes_YYYYMMDD.json.
        """
        cfg      = _load_config()
        alertes  = []
        run_date = datetime.now().strftime("%Y%m%d")

        # ── Seuil 1 : prix_m2 hors plage ──
        # (ce contrôle est fait en amont, mais on doc l'état)
        if metriques_transform["nb_lignes_filtrees"] < cfg["nb_transactions"]["min_lignes_filtrees"]:
            alertes.append({
                "type":    "VOLUME_FAIBLE",
                "seuil":   cfg["nb_transactions"]["min_lignes_filtrees"],
                "valeur":  metriques_transform["nb_lignes_filtrees"],
                "message": "Nombre de transactions après filtre inférieur au seuil minimum",
            })

        # ── Seuil 2 : variation trimestrielle ──
        hook   = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()
        seuil_var = cfg["variation_trimestrielle_pct"]["seuil_alerte"]

        with engine.connect() as conn:
            df_var = pd.read_sql("""
                WITH prix_trim AS (
                    SELECT q.arrondissement,
                           tr.annee, tr.trimestre, tr.libelle AS periode,
                           ROUND(AVG(t.prix_m2)::numeric, 2) AS prix_m2_moyen
                    FROM transactions t
                    JOIN quartier  q  ON q.id_quartier   = t.id_quartier
                    JOIN trimestre tr ON tr.id_trimestre = t.id_trimestre
                    GROUP BY q.arrondissement, tr.annee, tr.trimestre, tr.libelle
                )
                SELECT arrondissement, periode, annee, trimestre, prix_m2_moyen,
                       LAG(prix_m2_moyen) OVER (
                           PARTITION BY arrondissement ORDER BY annee, trimestre
                       ) AS prix_precedent
                FROM prix_trim
            """, conn)

        df_var = df_var.dropna(subset=["prix_precedent"])
        df_var["variation_pct"] = (
            (df_var["prix_m2_moyen"] - df_var["prix_precedent"])
            / df_var["prix_precedent"] * 100
        ).round(2)

        anomalies_var = df_var[df_var["variation_pct"].abs() > seuil_var]
        for _, row in anomalies_var.iterrows():
            alertes.append({
                "type":           "VARIATION_TRIMESTRIELLE",
                "arrondissement": int(row["arrondissement"]),
                "periode":        row["periode"],
                "variation_pct":  float(row["variation_pct"]),
                "seuil":          seuil_var,
                "message":        f"Variation > {seuil_var}% — arr. {int(row['arrondissement'])} {row['periode']}",
            })

        # ── Seuil 3 : corrélation faible ──
        seuil_r = cfg["correlation_pearson"]["seuil_warn"]
        r_val   = metriques_transform.get("r_pearson", 1.0)
        if r_val < seuil_r:
            alertes.append({
                "type":    "CORRELATION_FAIBLE",
                "r_pearson": r_val,
                "seuil":   seuil_r,
                "message": f"Corrélation Pearson ({r_val}) < seuil ({seuil_r}) — anomalie potentielle",
            })

        # ── Écriture du journal ──
        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        log_path = LOGS_DIR / f"alertes_{run_date}.json"

        rapport_final = {
            "run_date":                run_date,
            "nb_lignes_brutes":        rapport_validation["nb_lignes_brutes"],
            "nb_lignes_filtrees":      metriques_transform["nb_lignes_filtrees"],
            "nb_lignes_chargees":      info_load["nb_lignes_chargees"],
            "prix_m2_moyen":           metriques_transform["prix_m2_moyen"],
            "r_pearson":               metriques_transform["r_pearson"],
            "exports":                 rapport_kpis["exports"],
            "nb_alertes":              len(alertes),
            "alertes":                 alertes,
        }

        with open(log_path, "w", encoding="utf-8") as f:
            json.dump(rapport_final, f, ensure_ascii=False, indent=2)

        if alertes:
            logging.warning("⚠️ %d alerte(s) détectée(s) — voir %s", len(alertes), log_path)
            for a in alertes:
                logging.warning("  [%s] %s", a["type"], a["message"])
        else:
            logging.info("✅ Aucune alerte — pipeline sain")

        logging.info("Rapport alertes : %s", log_path)

    # ─────────────────────────────────────────────────────────────
    #  CÂBLAGE DES TÂCHES
    # ─────────────────────────────────────────────────────────────
    rapport_extract     = t1_extract()
    rapport_validation  = t2_validate(rapport_extract)
    metriques_transform = t3_transform(rapport_extract, rapport_validation)
    info_load           = t4_load(metriques_transform)
    rapport_kpis        = t5_kpis(info_load)
    t6_alerts(rapport_validation, metriques_transform, info_load, rapport_kpis)


# ─────────────────────────────────────────────────────────────────
#  Helpers (appelables depuis n'importe quelle tâche)
# ─────────────────────────────────────────────────────────────────
def _load_config() -> dict:
    """Charge alertes_config.json depuis le chemin configuré."""
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, encoding="utf-8") as f:
            return json.load(f)
    # Valeurs par défaut si config absente
    return {
        "prix_m2":                    {"min": 1625, "max": 17331},
        "variation_trimestrielle_pct":{"seuil_alerte": 5.0},
        "nb_transactions":            {"min_lignes_brutes": 20000, "min_lignes_filtrees": 15000},
        "correlation_pearson":        {"seuil_warn": 0.3},
        "connexion_postgres":         {"conn_id": "postgres_sid"},
    }


# Instanciation du DAG
dag_instance = etl_immobilier_paris()

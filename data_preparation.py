"""
data_preparation.py
BLOC 1 — ÉTAPE 1B : Préparation et enrichissement des données

Colonnes réelles (issues de l'audit) :
  DVF       : id_mutation, date_mutation, valeur_fonciere, surface_reelle_bati,
               code_quartier, type_local, code_commune, code_postal, ...
  Filosofi  : num_quartier, revenu_fiscal_median, taux_pauvrete, annee, ...
  Quartiers : code_quartier, nom_quartier, arrondissement, ...
  Recensem. : num_quartier, part_diplomes_sup, annee, ...

Clé de jointure : DVF.code_quartier = Filosofi.num_quartier
                  DVF.code_quartier = Recensement.num_quartier
                  DVF.code_quartier = Quartiers.code_quartier

Produit : exports/transactions_master.csv
"""

import sys
import numpy as np
import pandas as pd
from pathlib import Path

RAW_DIR = Path("data/raw")
EXPORTS_DIR = Path("exports")
EXPORTS_DIR.mkdir(exist_ok=True)

PRIX_M2_MIN = 1_625
PRIX_M2_MAX = 17_331

SEP = "=" * 65


# ─────────────────────────────────────────────────────────────
#  Helper : vérification colonnes
# ─────────────────────────────────────────────────────────────
def check_cols(df, required, fichier):
    missing = [c for c in required if c not in df.columns]
    if missing:
        print(f"\n❌ STOP — Colonnes manquantes dans {fichier} :")
        for c in missing:
            print(f"   • {c}")
        print(f"\nColonnes disponibles : {list(df.columns)}")
        sys.exit(1)


# ─────────────────────────────────────────────────────────────
#  1. Chargement DVF
# ─────────────────────────────────────────────────────────────
print(SEP)
print("  CHARGEMENT DVF")
print(SEP)

dvf = pd.read_csv(RAW_DIR / "dvf_paris_2020_2023.csv", low_memory=False)
n_brut = len(dvf)
print(f"Lignes brutes : {n_brut:,}")
print(f"Colonnes      : {list(dvf.columns)}")

check_cols(dvf,
           ["valeur_fonciere", "surface_reelle_bati", "date_mutation",
            "code_quartier", "type_local", "code_commune"],
           "dvf_paris_2020_2023.csv")


# ─────────────────────────────────────────────────────────────
#  2. Calcul prix_m2 + filtre
# ─────────────────────────────────────────────────────────────
print(f"\nNULL valeur_fonciere    : {dvf['valeur_fonciere'].isna().sum():,}")
print(f"NULL surface_reelle_bati: {dvf['surface_reelle_bati'].isna().sum():,}")

# Supprimer lignes incomplètes ou aberrantes
dvf = dvf.dropna(subset=["valeur_fonciere", "surface_reelle_bati"])
dvf = dvf[(dvf["valeur_fonciere"] > 0) & (dvf["surface_reelle_bati"] > 0)]

dvf["prix_m2"] = dvf["valeur_fonciere"] / dvf["surface_reelle_bati"]

dvf_filtered = dvf[
    (dvf["prix_m2"] >= PRIX_M2_MIN) & (dvf["prix_m2"] <= PRIX_M2_MAX)
].copy()

n_filtered = len(dvf_filtered)
print(f"\nAprès nettoyage (non-null, >0)    : {len(dvf):,}")
print(f"Après filtre prix_m2 [{PRIX_M2_MIN}–{PRIX_M2_MAX}] : {n_filtered:,}")


# ─────────────────────────────────────────────────────────────
#  3. Extraction temporelle
# ─────────────────────────────────────────────────────────────
dvf_filtered["date_mutation"] = pd.to_datetime(
    dvf_filtered["date_mutation"], format="mixed", dayfirst=False
)
dvf_filtered["annee"]      = dvf_filtered["date_mutation"].dt.year
dvf_filtered["trimestre"]  = dvf_filtered["date_mutation"].dt.quarter
dvf_filtered["mois"]       = dvf_filtered["date_mutation"].dt.month

print(f"\nPériode couverte : {dvf_filtered['annee'].min()} → {dvf_filtered['annee'].max()}")


# ─────────────────────────────────────────────────────────────
#  4. Chargement & agrégation Filosofi
#     Clé : num_quartier (1–80), on utilise l'année la plus récente
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CHARGEMENT FILOSOFI")
print(SEP)

filosofi = pd.read_csv(
    RAW_DIR / "filosofi_iris_paris_2017_2021.csv", sep=";", low_memory=False
)
check_cols(filosofi,
           ["num_quartier", "revenu_fiscal_median", "taux_pauvrete", "annee"],
           "filosofi_iris_paris_2017_2021.csv")

# Agréger par quartier, en prenant l'année la plus récente disponible
# (moyenne pondérée par nb_menages_fiscaux sur l'année max par quartier)
annee_max = filosofi.groupby("num_quartier")["annee"].max().reset_index()
annee_max.columns = ["num_quartier", "annee_max"]
filosofi = filosofi.merge(annee_max, on="num_quartier")
filosofi_rec = filosofi[filosofi["annee"] == filosofi["annee_max"]]

filosofi_agg = (
    filosofi_rec.groupby("num_quartier")
    .apply(
        lambda g: pd.Series({
            "revenu_median": np.average(
                g["revenu_fiscal_median"], weights=g["nb_menages_fiscaux"]
            ),
            "taux_pauvrete": np.average(
                g["taux_pauvrete"], weights=g["nb_menages_fiscaux"]
            ),
            "annee_filosofi": g["annee"].iloc[0],
        })
    )
    .reset_index()
)

print(f"Quartiers Filosofi agrégés : {len(filosofi_agg)}")
print(f"Années utilisées : {sorted(filosofi_agg['annee_filosofi'].unique().tolist())}")


# ─────────────────────────────────────────────────────────────
#  5. Chargement & agrégation Recensement
#     On utilise année 2020 (seule année disponible qui couvre DVF)
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CHARGEMENT RECENSEMENT")
print(SEP)

recensement = pd.read_csv(
    RAW_DIR / "recensement_iris_paris_2014_2020.csv", sep=";", low_memory=False
)
check_cols(recensement,
           ["num_quartier", "part_diplomes_sup", "annee"],
           "recensement_iris_paris_2014_2020.csv")

rec_2020 = recensement[recensement["annee"] == 2020].copy()
rec_agg = (
    rec_2020.groupby("num_quartier")
    .agg(part_diplomes_sup=("part_diplomes_sup", "mean"))
    .reset_index()
)

print(f"Années disponibles  : {sorted(recensement['annee'].unique().tolist())}")
print(f"Quartiers retenus (2020) : {len(rec_agg)}")


# ─────────────────────────────────────────────────────────────
#  6. Chargement Quartiers administratifs
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CHARGEMENT QUARTIERS ADMINISTRATIFS")
print(SEP)

quartiers = pd.read_csv(
    RAW_DIR / "quartiers_administratifs_paris.csv", sep=";", low_memory=False
)
check_cols(quartiers, ["code_quartier", "nom_quartier", "arrondissement"],
           "quartiers_administratifs_paris.csv")

quartiers_slim = quartiers[
    ["code_quartier", "nom_quartier", "arrondissement"]
].copy()
print(f"Quartiers chargés : {len(quartiers_slim)}")


# ─────────────────────────────────────────────────────────────
#  7. Jointures
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  JOINTURES")
print(SEP)

df = dvf_filtered.copy()

# 7a. DVF ← Quartiers (code_quartier = code_quartier)
df = df.merge(quartiers_slim, on="code_quartier", how="left")
n_no_quartier = df["nom_quartier"].isna().sum()
if n_no_quartier > 0:
    print(f"⚠️  {n_no_quartier} transactions sans correspondance dans quartiers")
else:
    print(f"✅ Jointure Quartiers    : {len(df):,} lignes — 0 non-appariés")

# 7b. DVF ← Filosofi (code_quartier = num_quartier)
df = df.merge(
    filosofi_agg,
    left_on="code_quartier",
    right_on="num_quartier",
    how="left"
)
n_no_filo = df["revenu_median"].isna().sum()
if n_no_filo > n_no_quartier:
    print(f"\n❌ STOP — Jointure Filosofi échouée : {n_no_filo:,} lignes sans revenu_median")
    print("  Vérifiez que DVF.code_quartier (1–80) correspond bien à Filosofi.num_quartier (1–80)")
    sys.exit(1)
else:
    print(f"✅ Jointure Filosofi     : {len(df):,} lignes — {n_no_filo} non-appariés")

# Nettoyer la colonne num_quartier dupliquée
if "num_quartier" in df.columns:
    df.drop(columns=["num_quartier"], inplace=True)

# 7c. DVF ← Recensement (code_quartier = num_quartier)
df = df.merge(
    rec_agg,
    left_on="code_quartier",
    right_on="num_quartier",
    how="left"
)
n_no_rec = df["part_diplomes_sup"].isna().sum()
if n_no_rec > n_no_quartier:
    print(f"\n❌ STOP — Jointure Recensement échouée : {n_no_rec:,} lignes sans part_diplomes_sup")
    print("  Vérifiez que DVF.code_quartier (1–80) correspond bien à Recensement.num_quartier (1–80)")
    sys.exit(1)
else:
    print(f"✅ Jointure Recensement  : {len(df):,} lignes — {n_no_rec} non-appariés")

if "num_quartier" in df.columns:
    df.drop(columns=["num_quartier"], inplace=True)


# ─────────────────────────────────────────────────────────────
#  8. Indicateurs dérivés
# ─────────────────────────────────────────────────────────────
df["indice_accessibilite"] = (df["revenu_median"] / df["prix_m2"]).round(4)

df["categorie_marche"] = np.where(
    df["prix_m2"] > 12_000, "Premium",
    np.where(df["prix_m2"] > 9_000, "Intermédiaire", "Accessible")
)


# ─────────────────────────────────────────────────────────────
#  9. Export
# ─────────────────────────────────────────────────────────────
output = EXPORTS_DIR / "transactions_master.csv"
df.to_csv(output, index=False, encoding="utf-8-sig")
print(f"\n📁 Export réussi : {output}")
print(f"   {len(df):,} transactions × {len(df.columns)} colonnes")
print(f"   Colonnes : {list(df.columns)}")


# ─────────────────────────────────────────────────────────────
#  10. Statistiques finales
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  STATISTIQUES FINALES")
print(SEP)

valid = df[["revenu_median", "prix_m2"]].dropna()
r = np.corrcoef(valid["revenu_median"].values, valid["prix_m2"].values)[0, 1]

by_arr = (
    df.groupby("arrondissement")["prix_m2"]
    .mean()
    .sort_values()
)

dist_marche = df["categorie_marche"].value_counts()

print(f"Transactions brutes                        : {n_brut:,}")
print(f"Transactions après filtre prix_m2          : {n_filtered:,}")
print(f"Transactions dans l'export final           : {len(df):,}")
print(f"Prix m² moyen réel                         : {df['prix_m2'].mean():,.0f} €/m²")
print(f"Prix m² médian                             : {df['prix_m2'].median():,.0f} €/m²")
print(f"Corrélation Pearson r (revenu_median/prix_m²): {r:.4f}")
print(f"Arrondissement le moins cher               : {int(by_arr.index[0])}e — {by_arr.iloc[0]:,.0f} €/m²")
print(f"Arrondissement le plus cher                : {int(by_arr.index[-1])}e — {by_arr.iloc[-1]:,.0f} €/m²")
print(f"\nDistribution catégorie marché :")
for cat, cnt in dist_marche.items():
    pct = cnt / len(df) * 100
    print(f"  {cat:<15} : {cnt:,} ({pct:.1f}%)")

print(f"\n{SEP}")
print("  ✅ BLOC 1 TERMINÉ — En attente de validation")
print(SEP)

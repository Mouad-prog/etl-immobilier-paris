"""
sql/chargement_postgres.py
BLOC 2 — Chargement du schéma en étoile dans PostgreSQL

Flux :
  1. Lit exports/transactions_master.csv
  2. Connexion PostgreSQL via SQLAlchemy (.env)
  3. Exécute sql/schema_postgres.sql
  4. Peuple les dimensions (ARRONDISSEMENT, QUARTIER, TRIMESTRE, TYPE_BIEN)
  5. Peuple TRANSACTIONS avec FK résolues
  6. Vérifie intégrité + prix m² moyen recalculé
"""

import sys
import os
from pathlib import Path
from dotenv import load_dotenv
import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text

# ── Chemins ────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

MASTER_CSV = ROOT / "exports" / "transactions_master.csv"
SCHEMA_SQL = ROOT / "sql" / "schema_postgres.sql"

SEP = "=" * 65

# ── Paramètres de connexion ─────────────────────────────────────
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "sid_immobilier")
DB_USER = os.getenv("DB_USER", "sid_user")
DB_PASS = os.getenv("DB_PASSWORD", "sid_password")

DB_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"


# ─────────────────────────────────────────────────────────────
#  Connexion
# ─────────────────────────────────────────────────────────────
print(SEP)
print("  CONNEXION POSTGRESQL")
print(SEP)
print(f"URL : postgresql://{DB_USER}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

try:
    engine = create_engine(DB_URL, pool_pre_ping=True)
    with engine.connect() as conn:
        result = conn.execute(text("SELECT version()"))
        ver = result.fetchone()[0]
    print(f"✅ Connexion OK — {ver[:40]}...")
except Exception as e:
    print(f"\n❌ STOP — Connexion PostgreSQL impossible :")
    print(f"   {e}")
    print()
    print("Diagnostic :")
    print("  • Vérifiez que Docker est lancé : docker ps")
    print("  • Vérifiez que sid_postgres est healthy : docker inspect --format='{{.State.Health.Status}}' sid_postgres")
    print("  • Ou lancez .\\start.ps1")
    sys.exit(1)


# ─────────────────────────────────────────────────────────────
#  Lecture du master CSV
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CHARGEMENT CSV")
print(SEP)

if not MASTER_CSV.exists():
    print(f"❌ STOP — Fichier introuvable : {MASTER_CSV}")
    print("  Lancez d'abord : python data_preparation.py")
    sys.exit(1)

df = pd.read_csv(MASTER_CSV, low_memory=False, parse_dates=["date_mutation"])
print(f"Lignes chargées : {len(df):,}")
print(f"Colonnes        : {list(df.columns)}")


# ─────────────────────────────────────────────────────────────
#  Exécution du schéma SQL
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CRÉATION DU SCHÉMA")
print(SEP)

schema_sql = SCHEMA_SQL.read_text(encoding="utf-8")

with engine.begin() as conn:
    conn.execute(text(schema_sql))

print("✅ Schéma créé (tables + index + vues)")


# ─────────────────────────────────────────────────────────────
#  Dimension : ARRONDISSEMENT
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  DIMENSION : ARRONDISSEMENT")
print(SEP)

arr_df = (
    df[["arrondissement", "code_postal"]]
    .drop_duplicates()
    .sort_values("arrondissement")
    .assign(
        nom_arrondissement=lambda x: x["arrondissement"].astype(str) + "e arrondissement",
        code_postal=lambda x: x["code_postal"].astype(str).str.zfill(5),
    )
    [["nom_arrondissement", "code_postal"]]
    .reset_index(drop=True)
)

with engine.begin() as conn:
    for _, row in arr_df.iterrows():
        conn.execute(text("""
            INSERT INTO arrondissement (nom_arrondissement, code_postal)
            VALUES (:nom, :cp)
            ON CONFLICT (nom_arrondissement) DO NOTHING
        """), {"nom": row["nom_arrondissement"], "cp": row["code_postal"]})

with engine.connect() as conn:
    n_arr = conn.execute(text("SELECT COUNT(*) FROM arrondissement")).scalar()
print(f"✅ {n_arr} arrondissements insérés")


# ─────────────────────────────────────────────────────────────
#  Dimension : QUARTIER
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  DIMENSION : QUARTIER")
print(SEP)

# Lire la table arrondissement pour résoudre les FK
with engine.connect() as conn:
    arr_map = pd.read_sql(
        "SELECT id_arrondissement, nom_arrondissement FROM arrondissement", conn
    )
    arr_map["arr_num"] = (
        arr_map["nom_arrondissement"]
        .str.extract(r"(\d+)")[0]
        .astype(int)
    )
    arr_lookup = dict(zip(arr_map["arr_num"], arr_map["id_arrondissement"]))

quartier_df = (
    df[[
        "code_quartier", "nom_quartier", "arrondissement",
        "revenu_median", "taux_pauvrete", "part_diplomes_sup"
    ]]
    .drop_duplicates(subset=["code_quartier"])
    .sort_values("code_quartier")
    .reset_index(drop=True)
)

# Population par quartier (issue du recensement si disponible, sinon NULL)
pop_cols = [c for c in df.columns if c == "population"]
if pop_cols:
    pop_df = df.groupby("code_quartier")["population"].mean().reset_index()
    quartier_df = quartier_df.merge(pop_df, on="code_quartier", how="left")
else:
    quartier_df["population"] = None

with engine.begin() as conn:
    for _, row in quartier_df.iterrows():
        id_arr = arr_lookup.get(int(row["arrondissement"]))
        if id_arr is None:
            print(f"❌ STOP — arrondissement {row['arrondissement']} sans FK arrondissement")
            sys.exit(1)
        conn.execute(text("""
            INSERT INTO quartier
                (id_arrondissement, code_quartier, nom_quartier, arrondissement,
                 revenu_median, taux_pauvrete, part_diplomes_sup, population)
            VALUES
                (:id_arr, :cq, :nq, :arr, :rev, :tp, :pdip, :pop)
            ON CONFLICT (code_quartier) DO NOTHING
        """), {
            "id_arr": id_arr,
            "cq":     int(row["code_quartier"]),
            "nq":     row["nom_quartier"],
            "arr":    int(row["arrondissement"]),
            "rev":    float(row["revenu_median"]) if pd.notna(row["revenu_median"]) else None,
            "tp":     float(row["taux_pauvrete"]) if pd.notna(row["taux_pauvrete"]) else None,
            "pdip":   float(row["part_diplomes_sup"]) if pd.notna(row["part_diplomes_sup"]) else None,
            "pop":    int(row["population"]) if pd.notna(row.get("population", np.nan)) else None,
        })

with engine.connect() as conn:
    n_q = conn.execute(text("SELECT COUNT(*) FROM quartier")).scalar()
print(f"✅ {n_q} quartiers insérés")


# ─────────────────────────────────────────────────────────────
#  Dimension : TRIMESTRE
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  DIMENSION : TRIMESTRE")
print(SEP)

trim_df = (
    df[["annee", "trimestre"]]
    .drop_duplicates()
    .sort_values(["annee", "trimestre"])
    .reset_index(drop=True)
)
trim_df["libelle"] = trim_df["annee"].astype(str) + "-T" + trim_df["trimestre"].astype(str)

with engine.begin() as conn:
    for _, row in trim_df.iterrows():
        conn.execute(text("""
            INSERT INTO trimestre (annee, trimestre, libelle)
            VALUES (:a, :t, :l)
            ON CONFLICT (annee, trimestre) DO NOTHING
        """), {"a": int(row["annee"]), "t": int(row["trimestre"]), "l": row["libelle"]})

with engine.connect() as conn:
    n_tr = conn.execute(text("SELECT COUNT(*) FROM trimestre")).scalar()
print(f"✅ {n_tr} trimestres insérés")


# ─────────────────────────────────────────────────────────────
#  Dimension : TYPE_BIEN
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  DIMENSION : TYPE_BIEN")
print(SEP)

types = df["type_local"].dropna().unique().tolist()

with engine.begin() as conn:
    for t in sorted(types):
        conn.execute(text("""
            INSERT INTO type_bien (type_bien)
            VALUES (:t)
            ON CONFLICT (type_bien) DO NOTHING
        """), {"t": t})

with engine.connect() as conn:
    n_tb = conn.execute(text("SELECT COUNT(*) FROM type_bien")).scalar()
print(f"✅ {n_tb} types de bien insérés : {sorted(types)}")


# ─────────────────────────────────────────────────────────────
#  Construire les tables de lookup pour résoudre les FK rapidement
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  RÉSOLUTION DES CLÉS ÉTRANGÈRES")
print(SEP)

with engine.connect() as conn:
    qrt_map = pd.read_sql("SELECT id_quartier, code_quartier FROM quartier", conn)
    trim_map = pd.read_sql("SELECT id_trimestre, annee, trimestre FROM trimestre", conn)
    type_map = pd.read_sql("SELECT id_type_bien, type_bien FROM type_bien", conn)

qrt_lookup  = dict(zip(qrt_map["code_quartier"],  qrt_map["id_quartier"]))
type_lookup = dict(zip(type_map["type_bien"],     type_map["id_type_bien"]))
trim_map["key"] = trim_map["annee"].astype(str) + "_" + trim_map["trimestre"].astype(str)
trim_lookup = dict(zip(trim_map["key"], trim_map["id_trimestre"]))

print(f"Quartiers mappés   : {len(qrt_lookup)}")
print(f"Trimestres mappés  : {len(trim_lookup)}")
print(f"Types mappés       : {len(type_lookup)}")

# Préparer le DataFrame pour l'insert
tx = df.copy()
tx["_trim_key"] = tx["annee"].astype(str) + "_" + tx["trimestre"].astype(str)

tx["id_quartier"]  = tx["code_quartier"].map(qrt_lookup)
tx["id_trimestre"] = tx["_trim_key"].map(trim_lookup)
tx["id_type_bien"] = tx["type_local"].map(type_lookup)

# Contrôle FK avant insertion
fk_issues = tx[
    tx["id_quartier"].isna() |
    tx["id_trimestre"].isna() |
    tx["id_type_bien"].isna()
]
if len(fk_issues) > 0:
    print(f"\n❌ STOP — {len(fk_issues):,} FK orphelines détectées :")
    print(fk_issues[["code_quartier", "_trim_key", "type_local",
                       "id_quartier", "id_trimestre", "id_type_bien"]].head(20).to_string())
    sys.exit(1)

print("✅ Toutes les FK résolues — 0 orphelines")


# ─────────────────────────────────────────────────────────────
#  Table de faits : TRANSACTIONS (bulk insert par batch)
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  CHARGEMENT : TRANSACTIONS")
print(SEP)

tx_insert = tx[[
    "id_quartier", "id_trimestre", "id_type_bien",
    "valeur_fonciere", "surface_reelle_bati", "prix_m2",
    "nombre_pieces_principales", "date_mutation"
]].rename(columns={
    "valeur_fonciere":            "prix",
    "surface_reelle_bati":        "surface_m2",
    "nombre_pieces_principales":  "nb_pieces",
    "date_mutation":              "date_vente",
})

tx_insert = tx_insert.astype({
    "id_quartier":  int,
    "id_trimestre": int,
    "id_type_bien": int,
    "prix":         float,
    "surface_m2":   float,
    "prix_m2":      float,
    "nb_pieces":    int,
})

BATCH = 10_000
total = len(tx_insert)
inserted = 0

with engine.begin() as conn:
    for start in range(0, total, BATCH):
        batch = tx_insert.iloc[start:start + BATCH]
        batch.to_sql(
            "transactions", conn,
            if_exists="append",
            index=False,
            method="multi",
        )
        inserted += len(batch)
        pct = inserted / total * 100
        print(f"  {inserted:,}/{total:,} ({pct:.1f}%) insérés...", end="\r")

print(f"\n✅ {inserted:,} transactions insérées")


# ─────────────────────────────────────────────────────────────
#  Vérifications post-chargement
# ─────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  VÉRIFICATIONS POST-CHARGEMENT")
print(SEP)

with engine.connect() as conn:
    # Nb lignes par table
    tables = ["arrondissement", "quartier", "trimestre", "type_bien", "transactions"]
    print("Nombre de lignes par table :")
    for tbl in tables:
        n = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar()
        print(f"  {tbl:<20} : {n:,}")

    # Intégrité référentielle
    print("\nIntégrité référentielle (FK orphelines) :")
    orphan_qrt = conn.execute(text("""
        SELECT COUNT(*) FROM transactions t
        LEFT JOIN quartier q ON q.id_quartier = t.id_quartier
        WHERE q.id_quartier IS NULL
    """)).scalar()
    orphan_tri = conn.execute(text("""
        SELECT COUNT(*) FROM transactions t
        LEFT JOIN trimestre tr ON tr.id_trimestre = t.id_trimestre
        WHERE tr.id_trimestre IS NULL
    """)).scalar()
    orphan_typ = conn.execute(text("""
        SELECT COUNT(*) FROM transactions t
        LEFT JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
        WHERE tb.id_type_bien IS NULL
    """)).scalar()

    for label, val in [
        ("FK quartier orphelines", orphan_qrt),
        ("FK trimestre orphelines", orphan_tri),
        ("FK type_bien orphelines", orphan_typ),
    ]:
        icon = "✅" if val == 0 else "❌"
        print(f"  {icon} {label:<25} : {val}")

    if any(v > 0 for v in [orphan_qrt, orphan_tri, orphan_typ]):
        print("\n❌ STOP — Violations FK détectées. Vérifiez les logs ci-dessus.")
        sys.exit(1)

    # Prix m² moyen recalculé depuis PostgreSQL
    prix_moyen = conn.execute(text(
        "SELECT ROUND(AVG(prix_m2)::numeric, 2) FROM transactions"
    )).scalar()
    print(f"\n  Prix m² moyen (PostgreSQL)  : {prix_moyen:,.2f} €/m²")

    # Répartition par arrondissement
    print("\n  Top 5 arrondissements par prix m² moyen :")
    rows = conn.execute(text("""
        SELECT q.arrondissement, ROUND(AVG(t.prix_m2)::numeric, 0) AS prix_moyen
        FROM transactions t
        JOIN quartier q ON q.id_quartier = t.id_quartier
        GROUP BY q.arrondissement
        ORDER BY prix_moyen DESC
        LIMIT 5
    """)).fetchall()
    for r in rows:
        print(f"    {int(r[0])}e arr.  →  {float(r[1]):,.0f} €/m²")

    # Répartition par type de bien
    print("\n  Répartition par type de bien :")
    rows = conn.execute(text("""
        SELECT tb.type_bien, COUNT(*) AS nb
        FROM transactions t
        JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
        GROUP BY tb.type_bien
        ORDER BY nb DESC
    """)).fetchall()
    for r in rows:
        print(f"    {r[0]:<25} : {int(r[1]):,}")

print(f"\n{SEP}")
print("  ✅ BLOC 2 TERMINÉ — En attente de validation")
print(SEP)

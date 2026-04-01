-- =============================================================
--  schema_postgres.sql
--  BLOC 2 — Schéma en étoile : SID Immobilier Paris
--  Auteur : EL ASRI MOUAD — DATA INE2
-- =============================================================

-- Nettoyage propre (ordre dépendances)
DROP TABLE IF EXISTS transactions  CASCADE;
DROP TABLE IF EXISTS quartier      CASCADE;
DROP TABLE IF EXISTS arrondissement CASCADE;
DROP TABLE IF EXISTS trimestre     CASCADE;
DROP TABLE IF EXISTS type_bien     CASCADE;

-- =============================================================
--  DIMENSIONS
-- =============================================================

-- -------------------------------------------------------------
--  DIM : ARRONDISSEMENT
-- -------------------------------------------------------------
CREATE TABLE arrondissement (
    id_arrondissement  SERIAL       PRIMARY KEY,
    nom_arrondissement VARCHAR(50)  NOT NULL,
    code_postal        CHAR(5)      NOT NULL,
    UNIQUE (nom_arrondissement)
);

-- -------------------------------------------------------------
--  DIM : QUARTIER
-- -------------------------------------------------------------
CREATE TABLE quartier (
    id_quartier        SERIAL          PRIMARY KEY,
    id_arrondissement  INT             NOT NULL REFERENCES arrondissement(id_arrondissement),
    code_quartier      SMALLINT        NOT NULL UNIQUE,
    nom_quartier       VARCHAR(100)    NOT NULL,
    arrondissement     SMALLINT        NOT NULL,
    revenu_median      NUMERIC(10,2),
    taux_pauvrete      NUMERIC(5,2),
    part_diplomes_sup  NUMERIC(5,2),
    population         INT
);

-- -------------------------------------------------------------
--  DIM : TRIMESTRE
-- -------------------------------------------------------------
CREATE TABLE trimestre (
    id_trimestre  SERIAL       PRIMARY KEY,
    annee         SMALLINT     NOT NULL,
    trimestre     SMALLINT     NOT NULL CHECK (trimestre BETWEEN 1 AND 4),
    libelle       VARCHAR(10)  NOT NULL,   -- ex : "2021-T3"
    UNIQUE (annee, trimestre)
);

-- -------------------------------------------------------------
--  DIM : TYPE_BIEN
-- -------------------------------------------------------------
CREATE TABLE type_bien (
    id_type_bien  SERIAL      PRIMARY KEY,
    type_bien     VARCHAR(50) NOT NULL UNIQUE
);

-- =============================================================
--  TABLE DE FAITS : TRANSACTIONS
-- =============================================================
CREATE TABLE transactions (
    id_transaction   SERIAL          PRIMARY KEY,
    id_quartier      INT             NOT NULL REFERENCES quartier(id_quartier),
    id_trimestre     INT             NOT NULL REFERENCES trimestre(id_trimestre),
    id_type_bien     INT             NOT NULL REFERENCES type_bien(id_type_bien),
    prix             NUMERIC(12,2)   NOT NULL,
    surface_m2       NUMERIC(8,2)    NOT NULL,
    prix_m2          NUMERIC(10,2)   NOT NULL,
    nb_pieces        SMALLINT        NOT NULL DEFAULT 1,
    date_vente       DATE            NOT NULL
);

-- =============================================================
--  INDEX SIMPLES
-- =============================================================
CREATE INDEX idx_tx_id_quartier   ON transactions (id_quartier);
CREATE INDEX idx_tx_id_trimestre  ON transactions (id_trimestre);
CREATE INDEX idx_tx_id_type_bien  ON transactions (id_type_bien);
CREATE INDEX idx_tx_date_vente    ON transactions (date_vente);
CREATE INDEX idx_tx_prix_m2       ON transactions (prix_m2);

-- =============================================================
--  INDEX COMPOSITES
-- =============================================================
CREATE INDEX idx_tx_quartier_prix_surface  ON transactions (id_quartier, prix_m2, surface_m2);
CREATE INDEX idx_tx_trim_type              ON transactions (id_trimestre, id_type_bien);
CREATE INDEX idx_qrt_arr_revenu            ON quartier (arrondissement, revenu_median);

-- =============================================================
--  VUES UTILITAIRES (pour Power BI et analyses SQL)
-- =============================================================
CREATE OR REPLACE VIEW v_transactions_enrichies AS
SELECT
    t.id_transaction,
    t.date_vente,
    t.prix,
    t.surface_m2,
    t.prix_m2,
    t.nb_pieces,
    q.code_quartier,
    q.nom_quartier,
    q.arrondissement,
    q.revenu_median,
    q.taux_pauvrete,
    q.part_diplomes_sup,
    q.population,
    a.nom_arrondissement,
    a.code_postal,
    tr.annee,
    tr.trimestre,
    tr.libelle       AS periode,
    tb.type_bien,
    ROUND(q.revenu_median / NULLIF(t.prix_m2, 0), 4) AS indice_accessibilite,
    CASE
        WHEN t.prix_m2 > 12000 THEN 'Premium'
        WHEN t.prix_m2 > 9000  THEN 'Intermédiaire'
        ELSE 'Accessible'
    END AS categorie_marche
FROM transactions     t
JOIN quartier         q  ON q.id_quartier   = t.id_quartier
JOIN arrondissement   a  ON a.id_arrondissement = q.id_arrondissement
JOIN trimestre        tr ON tr.id_trimestre  = t.id_trimestre
JOIN type_bien        tb ON tb.id_type_bien  = t.id_type_bien;

-- Fin du schéma

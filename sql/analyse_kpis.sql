-- =============================================================
--  analyse_kpis.sql
--  BLOC 3 — Analyse SQL & KPIs
--  Auteur : EL ASRI MOUAD — DATA INE2
--
--  Problématique : Dans quelle mesure les indicateurs
--  socio-économiques (revenu médian, taux de pauvreté,
--  niveau de diplôme) déterminent-ils les prix de
--  l'immobilier parisien 2020–2023 ?
-- =============================================================


-- =============================================================
--  VUES SQL
--  Créées en premier car les KPIs les référencent
-- =============================================================

-- -------------------------------------------------------------
--  VUE 1 : v_prix_arrondissement
--  Prix m² moyen, volume financier et nb transactions
--  par arrondissement — base pour tous les KPIs spatiaux
-- -------------------------------------------------------------
DROP VIEW IF EXISTS v_prix_arrondissement CASCADE;
CREATE VIEW v_prix_arrondissement AS
SELECT
    q.arrondissement,
    a.nom_arrondissement,
    a.code_postal,
    COUNT(t.id_transaction)               AS nb_transactions,
    ROUND(AVG(t.prix_m2)::numeric, 2)     AS prix_m2_moyen,
    ROUND(MIN(t.prix_m2)::numeric, 2)     AS prix_m2_min,
    ROUND(MAX(t.prix_m2)::numeric, 2)     AS prix_m2_max,
    ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.prix_m2)::numeric, 2)
                                          AS prix_m2_median,
    ROUND(SUM(t.prix)::numeric / 1e6, 2)  AS volume_M_euros,
    CASE
        WHEN AVG(t.prix_m2) > 12000 THEN 'Premium'
        WHEN AVG(t.prix_m2) > 9000  THEN 'Intermédiaire'
        ELSE 'Accessible'
    END                                   AS categorie_marche
FROM transactions     t
JOIN quartier         q ON q.id_quartier       = t.id_quartier
JOIN arrondissement   a ON a.id_arrondissement = q.id_arrondissement
GROUP BY q.arrondissement, a.nom_arrondissement, a.code_postal
ORDER BY prix_m2_moyen DESC;


-- -------------------------------------------------------------
--  VUE 2 : v_evolution_trimestrielle
--  Évolution des prix par trimestre et type de bien —
--  utile pour détecter les dynamiques de marché saisonnières
-- -------------------------------------------------------------
DROP VIEW IF EXISTS v_evolution_trimestrielle CASCADE;
CREATE VIEW v_evolution_trimestrielle AS
SELECT
    tr.annee,
    tr.trimestre,
    tr.libelle                                AS periode,
    tr.annee * 10 + tr.trimestre              AS ordre_chronologique,
    tb.type_bien,
    COUNT(t.id_transaction)                   AS nb_transactions,
    ROUND(AVG(t.prix_m2)::numeric, 2)         AS prix_m2_moyen,
    ROUND(SUM(t.prix)::numeric / 1e6, 2)      AS volume_M_euros,
    ROUND(STDDEV(t.prix_m2)::numeric, 2)      AS ecart_type_prix_m2
FROM transactions t
JOIN trimestre    tr ON tr.id_trimestre = t.id_trimestre
JOIN type_bien    tb ON tb.id_type_bien = t.id_type_bien
GROUP BY tr.annee, tr.trimestre, tr.libelle, tb.type_bien
ORDER BY tr.annee, tr.trimestre, tb.type_bien;


-- -------------------------------------------------------------
--  VUE 3 : v_accessibilite_marche
--  Indice d'accessibilité = revenu_median / prix_m2_moyen
--  Mesure directe du lien entre capital social et prix foncier
-- -------------------------------------------------------------
DROP VIEW IF EXISTS v_accessibilite_marche CASCADE;
CREATE VIEW v_accessibilite_marche AS
SELECT
    q.code_quartier,
    q.nom_quartier,
    q.arrondissement,
    q.revenu_median,
    q.taux_pauvrete,
    q.part_diplomes_sup,
    ROUND(AVG(t.prix_m2)::numeric, 2)                           AS prix_m2_moyen,
    ROUND((q.revenu_median / NULLIF(AVG(t.prix_m2), 0))::numeric, 4)
                                                                AS indice_accessibilite,
    COUNT(t.id_transaction)                                     AS nb_transactions,
    CASE
        WHEN AVG(t.prix_m2) > 12000 THEN 'Premium'
        WHEN AVG(t.prix_m2) > 9000  THEN 'Intermédiaire'
        ELSE 'Accessible'
    END                                                         AS categorie_marche
FROM transactions t
JOIN quartier     q ON q.id_quartier = t.id_quartier
GROUP BY
    q.code_quartier, q.nom_quartier, q.arrondissement,
    q.revenu_median, q.taux_pauvrete, q.part_diplomes_sup
ORDER BY indice_accessibilite DESC;


-- =============================================================
--  KPI 1 : Prix m² moyen par arrondissement
--  Répond à : quels arrondissements sont les plus chers ?
--  Quelle catégorie de marché leur correspond ?
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 1 — Prix m² moyen par arrondissement'
\echo '────────────────────────────────────────────────────────'
SELECT
    arrondissement,
    nom_arrondissement,
    nb_transactions,
    prix_m2_moyen,
    prix_m2_median,
    volume_M_euros,
    categorie_marche
FROM v_prix_arrondissement
ORDER BY prix_m2_moyen DESC;


-- =============================================================
--  KPI 2 : Évolution trimestrielle des prix (tous types confondus)
--  Répond à : la hausse est-elle constante ou par vagues ?
--  Permet de situer les transactions DVF dans une tendance temporelle.
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 2 — Évolution trimestrielle des prix'
\echo '────────────────────────────────────────────────────────'
SELECT
    periode,
    annee,
    trimestre,
    SUM(nb_transactions)                          AS nb_transactions,
    ROUND(AVG(prix_m2_moyen)::numeric, 2)         AS prix_m2_moyen_global,
    ROUND(SUM(volume_M_euros)::numeric, 2)        AS volume_total_M_euros,
    -- Variation vs trimestre précédent (window function)
    ROUND(
        (AVG(prix_m2_moyen) - LAG(AVG(prix_m2_moyen))
            OVER (ORDER BY annee, trimestre))
        / NULLIF(LAG(AVG(prix_m2_moyen)) OVER (ORDER BY annee, trimestre), 0)
        * 100
    , 2)                                          AS variation_pct_vs_trim_precedent
FROM v_evolution_trimestrielle
GROUP BY periode, annee, trimestre
ORDER BY annee, trimestre;


-- =============================================================
--  KPI 3 : Corrélation Pearson revenu médian vs prix m²
--  Répond directement à la problématique centrale :
--  mesure statistique de la relation revenu / prix foncier.
--  CORR() est une fonction agrégat native PostgreSQL (ISO SQL 2003).
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 3 — Corrélation Pearson revenu_median vs prix_m2'
\echo '────────────────────────────────────────────────────────'

-- Corrélation globale
SELECT
    'Global (toutes transactions)'   AS scope,
    COUNT(*)                         AS n,
    ROUND(CORR(q.revenu_median, t.prix_m2)::numeric, 4) AS r_pearson,
    ROUND(CORR(q.revenu_median, t.prix_m2)::numeric * 100, 2) AS "r² (%)"
FROM transactions t
JOIN quartier q ON q.id_quartier = t.id_quartier
WHERE q.revenu_median IS NOT NULL;

-- Corrélation par arrondissement
SELECT
    q.arrondissement,
    COUNT(*)                         AS n,
    ROUND(CORR(q.revenu_median, t.prix_m2)::numeric, 4) AS r_pearson,
    ROUND(AVG(q.revenu_median)::numeric, 0)              AS revenu_median_moyen,
    ROUND(AVG(t.prix_m2)::numeric, 0)                    AS prix_m2_moyen
FROM transactions t
JOIN quartier q ON q.id_quartier = t.id_quartier
WHERE q.revenu_median IS NOT NULL
GROUP BY q.arrondissement
ORDER BY r_pearson DESC;


-- =============================================================
--  KPI 4 : Indice d'accessibilité — TOP 10 accessible / inaccessible
--  Répond à : quels quartiers sont abordables pour leurs résidents ?
--  Un indice élevé = les revenus couvrent bien le prix du m².
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 4 — TOP 10 quartiers accessibles / inaccessibles'
\echo '────────────────────────────────────────────────────────'

-- TOP 10 les plus accessibles (indice le plus élevé)
SELECT
    'TOP Accessible'    AS rang_type,
    RANK() OVER (ORDER BY indice_accessibilite DESC) AS rang,
    nom_quartier,
    arrondissement,
    revenu_median,
    prix_m2_moyen,
    indice_accessibilite,
    categorie_marche
FROM v_accessibilite_marche
WHERE indice_accessibilite IS NOT NULL
ORDER BY indice_accessibilite DESC
LIMIT 10;

-- TOP 10 les plus inaccessibles (indice le plus faible)
SELECT
    'TOP Inaccessible'  AS rang_type,
    RANK() OVER (ORDER BY indice_accessibilite ASC) AS rang,
    nom_quartier,
    arrondissement,
    revenu_median,
    prix_m2_moyen,
    indice_accessibilite,
    categorie_marche
FROM v_accessibilite_marche
WHERE indice_accessibilite IS NOT NULL
ORDER BY indice_accessibilite ASC
LIMIT 10;


-- =============================================================
--  KPI 5 : Volume de transactions et part de marché
--  Répond à : quelle structure du marché parisien ?
--  Quels types de biens dominent par arrondissement ?
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 5 — Volume transactions et parts de marché'
\echo '────────────────────────────────────────────────────────'

-- Par type de bien (global)
SELECT
    tb.type_bien,
    COUNT(*)                                   AS nb_transactions,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS part_marche_pct,
    ROUND(AVG(t.prix_m2)::numeric, 2)          AS prix_m2_moyen,
    ROUND(SUM(t.prix)::numeric / 1e6, 2)       AS volume_M_euros
FROM transactions t
JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
GROUP BY tb.type_bien
ORDER BY nb_transactions DESC;

-- Par arrondissement × type de bien
SELECT
    q.arrondissement,
    tb.type_bien,
    COUNT(*)                                   AS nb_transactions,
    ROUND(COUNT(*) * 100.0 /
        SUM(COUNT(*)) OVER (PARTITION BY q.arrondissement), 2) AS part_arr_pct,
    ROUND(AVG(t.prix_m2)::numeric, 2)          AS prix_m2_moyen
FROM transactions t
JOIN quartier  q  ON q.id_quartier  = t.id_quartier
JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
GROUP BY q.arrondissement, tb.type_bien
ORDER BY q.arrondissement, nb_transactions DESC;


-- =============================================================
--  KPI 6 (opérationnel) : Détection des anomalies IQR
--  Transactions hors plage [1 625 ; 17 331] €/m² —
--  les données ont été filtrées en entrée, ce KPI vérifie
--  qu'aucune anomalie ne subsiste en base et documente
--  les extrêmes dans la plage retenue.
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 6 — Anomalies IQR et valeurs extrêmes'
\echo '────────────────────────────────────────────────────────'

-- Vérification : transactions hors plage (devrait être 0)
SELECT
    'Hors plage [1625–17331]' AS type_anomalie,
    COUNT(*)                  AS nb_transactions
FROM transactions
WHERE prix_m2 < 1625 OR prix_m2 > 17331;

-- Distribution par décile pour comprendre la dispersion
SELECT
    percentile_cont(ARRAY[0.01,0.05,0.1,0.25,0.5,0.75,0.9,0.95,0.99])
        WITHIN GROUP (ORDER BY prix_m2) AS percentiles_prix_m2
FROM transactions;

-- Top 20 valeurs extrêmes hautes (dans la plage) avec contexte
SELECT
    t.id_transaction,
    t.date_vente,
    t.prix_m2,
    t.surface_m2,
    t.prix,
    q.nom_quartier,
    q.arrondissement,
    tb.type_bien
FROM transactions t
JOIN quartier  q  ON q.id_quartier  = t.id_quartier
JOIN type_bien tb ON tb.id_type_bien = t.id_type_bien
ORDER BY t.prix_m2 DESC
LIMIT 20;


-- =============================================================
--  KPI 7 (opérationnel) : Variation inter-trimestrielle
--  par arrondissement — alerte si delta > 5%
--  Répond à : quels marchés locaux accélèrent ou ralentissent ?
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'KPI 7 — Variation inter-trimestrielle (alerte > 5%)'
\echo '────────────────────────────────────────────────────────'
WITH prix_trim AS (
    SELECT
        q.arrondissement,
        tr.annee,
        tr.trimestre,
        tr.libelle                             AS periode,
        ROUND(AVG(t.prix_m2)::numeric, 2)      AS prix_m2_moyen,
        COUNT(*)                               AS nb_tx
    FROM transactions t
    JOIN quartier  q  ON q.id_quartier   = t.id_quartier
    JOIN trimestre tr ON tr.id_trimestre = t.id_trimestre
    GROUP BY q.arrondissement, tr.annee, tr.trimestre, tr.libelle
),
avec_variation AS (
    SELECT
        arrondissement,
        periode,
        annee,
        trimestre,
        prix_m2_moyen,
        nb_tx,
        LAG(prix_m2_moyen) OVER (
            PARTITION BY arrondissement ORDER BY annee, trimestre
        )                                      AS prix_m2_trim_precedent,
        ROUND(
            (prix_m2_moyen
             - LAG(prix_m2_moyen) OVER (
                 PARTITION BY arrondissement ORDER BY annee, trimestre))
            / NULLIF(LAG(prix_m2_moyen) OVER (
                 PARTITION BY arrondissement ORDER BY annee, trimestre), 0)
            * 100
        , 2)                                   AS variation_pct
    FROM prix_trim
)
SELECT
    arrondissement,
    periode,
    prix_m2_moyen,
    prix_m2_trim_precedent,
    variation_pct,
    nb_tx,
    CASE
        WHEN variation_pct >  5 THEN '⚠️ HAUSSE > 5%'
        WHEN variation_pct < -5 THEN '⚠️ BAISSE > 5%'
        ELSE 'Stable'
    END AS alerte
FROM avec_variation
WHERE variation_pct IS NOT NULL
ORDER BY ABS(variation_pct) DESC, arrondissement, annee, trimestre;


-- =============================================================
--  REQUÊTES AVANCÉES
-- =============================================================

-- -------------------------------------------------------------
--  WINDOW FUNCTION : rang des quartiers par prix m²
--  au sein de chaque arrondissement
--  Permet de comparer les quartiers entre eux dans leur
--  contexte local, indépendamment du niveau de prix global.
-- -------------------------------------------------------------
\echo '────────────────────────────────────────────────────────'
\echo 'AVANCÉ 1 — Rang des quartiers par prix m² (RANK OVER PARTITION)'
\echo '────────────────────────────────────────────────────────'
SELECT
    q.arrondissement,
    q.nom_quartier,
    ROUND(AVG(t.prix_m2)::numeric, 2)                          AS prix_m2_moyen,
    COUNT(t.id_transaction)                                    AS nb_transactions,
    RANK() OVER (
        PARTITION BY q.arrondissement
        ORDER BY AVG(t.prix_m2) DESC
    )                                                          AS rang_dans_arr,
    RANK() OVER (ORDER BY AVG(t.prix_m2) DESC)                 AS rang_global,
    ROUND(AVG(t.prix_m2)::numeric
          - AVG(AVG(t.prix_m2)) OVER (PARTITION BY q.arrondissement)
    , 2)                                                       AS ecart_vs_moy_arr
FROM transactions t
JOIN quartier q ON q.id_quartier = t.id_quartier
GROUP BY q.arrondissement, q.nom_quartier, q.code_quartier
ORDER BY q.arrondissement, rang_dans_arr;


-- -------------------------------------------------------------
--  CTE : quartiers "opportunité"
--  Définition : revenu médian supérieur à la médiane globale
--  ET prix m² encore inférieur à la médiane globale.
--  Ce sont des zones dont le pouvoir d'achat résidentiel
--  est fort mais dont les prix n'ont pas encore rattrapé
--  le niveau des quartiers aisés voisins.
-- -------------------------------------------------------------
\echo '────────────────────────────────────────────────────────'
\echo 'AVANCÉ 2 — Quartiers opportunité (CTE)'
\echo '────────────────────────────────────────────────────────'
WITH medianes_globales AS (
    SELECT
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY q.revenu_median) AS med_revenu,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.prix_m2)       AS med_prix_m2
    FROM transactions t
    JOIN quartier q ON q.id_quartier = t.id_quartier
    WHERE q.revenu_median IS NOT NULL
),
stats_quartier AS (
    SELECT
        q.code_quartier,
        q.nom_quartier,
        q.arrondissement,
        q.revenu_median,
        q.taux_pauvrete,
        q.part_diplomes_sup,
        ROUND(AVG(t.prix_m2)::numeric, 2)   AS prix_m2_moyen,
        COUNT(*)                            AS nb_transactions
    FROM transactions t
    JOIN quartier q ON q.id_quartier = t.id_quartier
    WHERE q.revenu_median IS NOT NULL
    GROUP BY q.code_quartier, q.nom_quartier, q.arrondissement,
             q.revenu_median, q.taux_pauvrete, q.part_diplomes_sup
)
SELECT
    s.code_quartier,
    s.nom_quartier,
    s.arrondissement,
    s.revenu_median,
    s.prix_m2_moyen,
    m.med_revenu                                              AS mediane_revenu_globale,
    m.med_prix_m2                                             AS mediane_prix_m2_globale,
    ROUND((s.revenu_median / NULLIF(s.prix_m2_moyen, 0))::numeric, 4)
                                                             AS indice_accessibilite,
    s.part_diplomes_sup,
    s.nb_transactions,
    'Opportunité'                                             AS label
FROM stats_quartier s
CROSS JOIN medianes_globales m
WHERE s.revenu_median > m.med_revenu
  AND s.prix_m2_moyen < m.med_prix_m2
ORDER BY s.revenu_median DESC, s.prix_m2_moyen ASC;


-- -------------------------------------------------------------
--  CASE WHEN : classification dynamique du marché
--  Croise revenus / prix / diplômes pour produire un score
--  qualitatif du quartier — aide à la lecture Power BI.
-- -------------------------------------------------------------
\echo '────────────────────────────────────────────────────────'
\echo 'AVANCÉ 3 — Classification dynamique multi-critères (CASE WHEN)'
\echo '────────────────────────────────────────────────────────'
SELECT
    q.nom_quartier,
    q.arrondissement,
    q.revenu_median,
    q.part_diplomes_sup,
    ROUND(AVG(t.prix_m2)::numeric, 2)                AS prix_m2_moyen,
    ROUND((q.revenu_median / NULLIF(AVG(t.prix_m2), 0))::numeric, 4)
                                                     AS indice_accessibilite,
    -- Catégorie prix
    CASE
        WHEN AVG(t.prix_m2) > 12000 THEN 'Premium'
        WHEN AVG(t.prix_m2) > 9000  THEN 'Intermédiaire'
        ELSE 'Accessible'
    END                                              AS cat_prix,
    -- Catégorie revenu
    CASE
        WHEN q.revenu_median > 35000 THEN 'Revenu élevé'
        WHEN q.revenu_median > 25000 THEN 'Revenu moyen'
        ELSE 'Revenu modeste'
    END                                              AS cat_revenu,
    -- Catégorie diplôme
    CASE
        WHEN q.part_diplomes_sup > 50 THEN 'Très diplômé'
        WHEN q.part_diplomes_sup > 35 THEN 'Diplômé'
        ELSE 'Peu diplômé'
    END                                              AS cat_diplome,
    -- Profil synthétique du quartier
    CASE
        WHEN AVG(t.prix_m2) > 12000
             AND q.revenu_median > 35000
             AND q.part_diplomes_sup > 50  THEN 'Élite'
        WHEN AVG(t.prix_m2) > 9000
             AND q.revenu_median > 25000   THEN 'Aisé'
        WHEN AVG(t.prix_m2) < 8000
             AND q.revenu_median < 25000   THEN 'Populaire'
        WHEN AVG(t.prix_m2) < 9000
             AND q.revenu_median > 28000   THEN 'Opportunité'
        ELSE 'Mixte'
    END                                              AS profil_quartier
FROM transactions t
JOIN quartier q ON q.id_quartier = t.id_quartier
WHERE q.revenu_median IS NOT NULL
  AND q.part_diplomes_sup IS NOT NULL
GROUP BY
    q.nom_quartier, q.arrondissement,
    q.revenu_median, q.part_diplomes_sup
ORDER BY prix_m2_moyen DESC;


-- =============================================================
--  RAPPORT SYNTHÈSE — EXPORT POUR POWER BI
--  Résumé global en une seule requête analytique
-- =============================================================
\echo '────────────────────────────────────────────────────────'
\echo 'SYNTHÈSE — Tableau de bord global'
\echo '────────────────────────────────────────────────────────'
SELECT
    'Total transactions'                         AS indicateur,
    COUNT(*)::text                               AS valeur
FROM transactions
UNION ALL
SELECT 'Prix m² moyen global',
    ROUND(AVG(prix_m2)::numeric, 2)::text        FROM transactions
UNION ALL
SELECT 'Prix m² médian global',
    ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY prix_m2)::numeric, 2)::text
    FROM transactions
UNION ALL
SELECT 'Volume total (M€)',
    ROUND(SUM(prix)::numeric / 1e6, 2)::text     FROM transactions
UNION ALL
SELECT 'Corrélation Pearson r (revenu vs prix_m2)',
    ROUND(CORR(q.revenu_median, t.prix_m2)::numeric, 4)::text
    FROM transactions t JOIN quartier q ON q.id_quartier = t.id_quartier
    WHERE q.revenu_median IS NOT NULL
UNION ALL
SELECT 'Arrondissement le plus cher (6e)',
    MAX(prix_m2_moyen)::text FROM v_prix_arrondissement
UNION ALL
SELECT 'Arrondissement le moins cher (18e)',
    MIN(prix_m2_moyen)::text FROM v_prix_arrondissement;

-- Fin de analyse_kpis.sql

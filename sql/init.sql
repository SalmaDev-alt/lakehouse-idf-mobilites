-- init.sql — Création des tables datamarts Gold
-- Exécuté automatiquement au démarrage de PostgreSQL

CREATE TABLE IF NOT EXISTS dm_frequentation_station (
    station_id                VARCHAR(20),
    nom_station               VARCHAR(100),
    reseau                    VARCHAR(20),
    annee                     INT,
    mois                      INT,
    total_validations_mois    BIGINT,
    moy_validations_jour      FLOAT,
    pic_mensuel               INT,
    total_incidents_mois      INT,
    moy_mobile_globale        FLOAT,
    part_marche_moy_reseau    FLOAT,
    nb_jours_actifs           INT,
    tendance                  VARCHAR(10),
    score_fiabilite           FLOAT,
    loaded_at                 TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (station_id, annee, mois)
);

CREATE TABLE IF NOT EXISTS dm_performance_reseau (
    reseau                         VARCHAR(20),
    annee                          INT,
    mois                           INT,
    is_weekend                     BOOLEAN,
    nb_stations_actives            INT,
    total_validations              BIGINT,
    moy_validations_station_jour   FLOAT,
    max_station_jour               INT,
    total_incidents                INT,
    severite_moyenne               FLOAT,
    duree_totale_perturbations_min INT,
    incidents_par_station          FLOAT,
    taux_regularite_pct            FLOAT,
    loaded_at                      TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (reseau, annee, mois, is_weekend)
);

CREATE TABLE IF NOT EXISTS dm_incidents_impact (
    station_id                     VARCHAR(20),
    nom_station                    VARCHAR(100),
    reseau                         VARCHAR(20),
    categorie_incident             VARCHAR(30),
    nb_occurrences                 INT,
    moy_validations_avec_categorie FLOAT,
    deviation_moyenne_pct          FLOAT,
    duree_moy_perturbation         FLOAT,
    severite_max_observee          INT,
    meilleur_rang_reseau           INT,
    loaded_at                      TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (station_id, reseau, categorie_incident)
);
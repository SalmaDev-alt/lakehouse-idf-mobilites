"""
api.py — API REST sécurisée JWT
Expose les datamarts via des endpoints REST avec pagination.

Démarrage :
  python api.py --db-url postgresql://admin:admin2024!@localhost:5432/datamarts
               --secret-key MonSecretJWT2024!
               --port 5000
"""

import argparse
import logging
import os
import sys
from datetime import timedelta
from math import ceil

from flask import Flask, jsonify, request, g
from flask_jwt_extended import (
    JWTManager, create_access_token, jwt_required,
    get_jwt_identity, get_jwt
)
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker


def setup_logging():
    os.makedirs("logs", exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler("logs/api.log", encoding="utf-8")
        ]
    )

logger = logging.getLogger("api")


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--db-url",     required=True)
    p.add_argument("--secret-key", required=True)
    p.add_argument("--port",       default=5000, type=int)
    p.add_argument("--debug",      action="store_true")
    return p.parse_args()


def create_app(db_url, secret_key):
    app = Flask(__name__)
    app.config["JWT_SECRET_KEY"]           = secret_key
    app.config["JWT_ACCESS_TOKEN_EXPIRES"] = timedelta(hours=8)

    JWTManager(app)

    engine       = create_engine(db_url, pool_pre_ping=True)
    SessionLocal = sessionmaker(bind=engine)

    def get_db():
        if "db" not in g:
            g.db = SessionLocal()
        return g.db

    @app.teardown_appcontext
    def close_db(error):
        db = g.pop("db", None)
        if db:
            db.close()

    def paginate(query, params, page, per_page):
        db     = get_db()
        total  = db.execute(text(f"SELECT COUNT(*) FROM ({query}) s"), params).scalar()
        rows   = db.execute(
            text(f"{query} LIMIT :limit OFFSET :offset"),
            {**params, "limit": per_page, "offset": (page-1)*per_page}
        ).mappings().all()
        return {
            "data": [dict(r) for r in rows],
            "pagination": {
                "page": page, "per_page": per_page,
                "total_rows": total,
                "total_pages": ceil(total / per_page) if per_page else 1
            }
        }

    # ── Utilisateurs (demo) ──────────────────────────────────
    USERS = {
        "admin":  {"password": "admin2024!", "role": "admin"},
        "viewer": {"password": "viewer2024", "role": "viewer"},
    }

    # ── Auth ─────────────────────────────────────────────────
    @app.post("/auth/login")
    def login():
        body     = request.get_json(silent=True) or {}
        username = body.get("username", "")
        password = body.get("password", "")
        user     = USERS.get(username)
        if not user or user["password"] != password:
            logger.warning(f"[AUTH] Échec connexion : {username}")
            return jsonify({"error": "Identifiants invalides"}), 401
        token = create_access_token(
            identity=username,
            additional_claims={"role": user["role"]}
        )
        logger.info(f"[AUTH] Connexion OK : {username}")
        return jsonify({"access_token": token, "token_type": "Bearer"}), 200

    # ── Endpoint 1 : Fréquentation stations ──────────────────
    @app.get("/api/v1/frequentation")
    @jwt_required()
    def get_frequentation():
        reseau   = request.args.get("reseau")
        annee    = request.args.get("annee",    type=int)
        mois     = request.args.get("mois",     type=int)
        page     = request.args.get("page",     default=1,  type=int)
        per_page = min(request.args.get("per_page", default=20, type=int), 100)

        conds  = ["1=1"]
        params = {}
        if reseau: conds.append("reseau = :reseau"); params["reseau"] = reseau.upper()
        if annee:  conds.append("annee = :annee");   params["annee"]  = annee
        if mois:   conds.append("mois = :mois");     params["mois"]   = mois

        query = f"""
            SELECT station_id, nom_station, reseau, annee, mois,
                   total_validations_mois, moy_validations_jour,
                   pic_mensuel, total_incidents_mois,
                   part_marche_moy_reseau, score_fiabilite, tendance
            FROM dm_frequentation_station
            WHERE {" AND ".join(conds)}
            ORDER BY total_validations_mois DESC
        """
        try:
            result = paginate(query, params, page, per_page)
            logger.info(f"[GET /frequentation] user={get_jwt_identity()} page={page}")
            return jsonify(result), 200
        except Exception as e:
            logger.error(f"[GET /frequentation] {e}")
            return jsonify({"error": "Erreur serveur"}), 500

    # ── Endpoint 2 : Performance réseau ──────────────────────
    @app.get("/api/v1/performance-reseau")
    @jwt_required()
    def get_performance():
        reseau     = request.args.get("reseau")
        annee      = request.args.get("annee", type=int)
        page       = request.args.get("page",     default=1,  type=int)
        per_page   = min(request.args.get("per_page", default=20, type=int), 100)

        conds  = ["1=1"]
        params = {}
        if reseau: conds.append("reseau = :reseau"); params["reseau"] = reseau.upper()
        if annee:  conds.append("annee = :annee");   params["annee"]  = annee

        query = f"""
            SELECT reseau, annee, mois, is_weekend,
                   nb_stations_actives, total_validations,
                   total_incidents, taux_regularite_pct,
                   incidents_par_station, duree_totale_perturbations_min
            FROM dm_performance_reseau
            WHERE {" AND ".join(conds)}
            ORDER BY annee DESC, mois DESC, reseau
        """
        try:
            result = paginate(query, params, page, per_page)
            logger.info(f"[GET /performance-reseau] user={get_jwt_identity()} page={page}")
            return jsonify(result), 200
        except Exception as e:
            logger.error(f"[GET /performance-reseau] {e}")
            return jsonify({"error": "Erreur serveur"}), 500

    # ── Endpoint 3 : Impact incidents ────────────────────────
    @app.get("/api/v1/incidents-impact")
    @jwt_required()
    def get_incidents():
        reseau    = request.args.get("reseau")
        categorie = request.args.get("categorie_incident")
        page      = request.args.get("page",     default=1,  type=int)
        per_page  = min(request.args.get("per_page", default=20, type=int), 100)

        conds  = ["1=1"]
        params = {}
        if reseau:    conds.append("reseau = :reseau");                   params["reseau"]    = reseau.upper()
        if categorie: conds.append("categorie_incident = :categorie");    params["categorie"] = categorie.upper()

        query = f"""
            SELECT station_id, nom_station, reseau,
                   categorie_incident, nb_occurrences,
                   moy_validations_avec_categorie,
                   deviation_moyenne_pct, duree_moy_perturbation,
                   severite_max_observee
            FROM dm_incidents_impact
            WHERE {" AND ".join(conds)}
            ORDER BY deviation_moyenne_pct ASC
        """
        try:
            result = paginate(query, params, page, per_page)
            logger.info(f"[GET /incidents-impact] user={get_jwt_identity()} page={page}")
            return jsonify(result), 200
        except Exception as e:
            logger.error(f"[GET /incidents-impact] {e}")
            return jsonify({"error": "Erreur serveur"}), 500

    # ── Endpoint 4 : Résumé KPIs ─────────────────────────────
    @app.get("/api/v1/stats/summary")
    @jwt_required()
    def get_summary():
        try:
            db = get_db()
            return jsonify({"data": {
                "total_validations": db.execute(text(
                    "SELECT COALESCE(SUM(total_validations_mois),0) FROM dm_frequentation_station"
                )).scalar(),
                "nb_stations": db.execute(text(
                    "SELECT COUNT(DISTINCT station_id) FROM dm_frequentation_station"
                )).scalar(),
                "total_incidents": db.execute(text(
                    "SELECT COALESCE(SUM(total_incidents),0) FROM dm_performance_reseau"
                )).scalar(),
                "taux_regularite_moyen": db.execute(text(
                    "SELECT ROUND(AVG(taux_regularite_pct)::numeric,2) FROM dm_performance_reseau"
                )).scalar(),
            }}), 200
        except Exception as e:
            logger.error(f"[GET /stats/summary] {e}")
            return jsonify({"error": "Erreur serveur"}), 500

    # ── Health check ─────────────────────────────────────────
    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "service": "IDF Datamarts API"}), 200

    return app


if __name__ == "__main__":
    setup_logging()
    args = parse_args()
    app  = create_app(db_url=args.db_url, secret_key=args.secret_key)
    logger.info(f"API démarrée sur le port {args.port}")
    app.run(host="0.0.0.0", port=args.port, debug=args.debug)
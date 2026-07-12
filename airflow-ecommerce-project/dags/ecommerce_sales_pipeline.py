from __future__ import annotations

import os
from datetime import datetime, timedelta

import pandas as pd
import pendulum
from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

DATA_DIR = os.environ.get("ECOMMERCE_DATA_DIR", "/opt/airflow/data")
DATASET_FILE = os.path.join(DATA_DIR, "dataset.csv")
ERROR_FILE = os.path.join(DATA_DIR, "errors.csv")
FILE_SENSOR_CONN_ID = os.environ.get("ECOMMERCE_FS_CONN_ID", "fs_default")
FILE_SENSOR_PATH = os.environ.get("ECOMMERCE_SENSOR_PATH", "dataset.csv")

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017/")
MONGO_DB = "ecommerce_analytics"
MONGO_COLLECTION = "sales_metrics"

DATASET_NAME = os.environ.get("ECOMMERCE_DATASET_NAME", "olist")

REQUIRED_COLUMNS = [
    "order_id",
    "date",
    "produit",
    "quantite",
    "prix",
    "montant",
    "region",
    "client",
]

TOP_CATEGORIES = 5


def _categories_dynamiques() -> list[str]:
    repli = [
        "computers_accessories",
        "telephony",
        "furniture_decor",
        "cool_stuff",
        "perfumery",
    ]
    try:
        if not os.path.exists(DATASET_FILE):
            return repli
        df = pd.read_csv(DATASET_FILE, usecols=["produit", "montant"])
        top = (
            df.groupby("produit")["montant"]
            .sum()
            .sort_values(ascending=False)
            .head(TOP_CATEGORIES)
            .index.tolist()
        )
        return top or repli
    except Exception:
        return repli


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _verifier_existence(**context):
    if not os.path.exists(DATASET_FILE):
        raise FileNotFoundError(f"Fichier introuvable : {DATASET_FILE}")
    return DATASET_FILE


def _verifier_non_vide(**context):
    taille = os.path.getsize(DATASET_FILE)
    if taille == 0:
        raise ValueError("Le fichier CSV est vide, arrêt du workflow.")

    df = pd.read_csv(DATASET_FILE, nrows=1)
    if df.empty:
        raise ValueError("Le fichier CSV ne contient aucune ligne de données.")
    return taille


def _controle_qualite(**context):
    df = pd.read_csv(DATASET_FILE)
    total = len(df)

    colonnes_manquantes = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if colonnes_manquantes:
        raise ValueError(f"Colonnes manquantes : {colonnes_manquantes}")

    df["montant"] = pd.to_numeric(df["montant"], errors="coerce")
    df["quantite"] = pd.to_numeric(df["quantite"], errors="coerce")
    df["prix"] = pd.to_numeric(df["prix"], errors="coerce")

    id_manquant = df["order_id"].isna()
    doublon = df.duplicated(subset=["order_id", "produit"], keep="first")
    montant_invalide = df["montant"].isna() | (df["montant"] < 0)
    quantite_invalide = df["quantite"].isna() | (df["quantite"] <= 0)

    masque_invalide = id_manquant | doublon | montant_invalide | quantite_invalide

    lignes_invalides = df[masque_invalide].copy()
    lignes_valides = df[~masque_invalide]

    if not lignes_invalides.empty:
        motifs = pd.Series("", index=lignes_invalides.index)
        motifs[id_manquant[masque_invalide]] += "id_manquant;"
        motifs[doublon[masque_invalide]] += "identifiant_duplique;"
        motifs[montant_invalide[masque_invalide]] += "montant_negatif;"
        motifs[quantite_invalide[masque_invalide]] += "quantite_invalide;"
        lignes_invalides["motif_rejet"] = motifs.str.rstrip(";")
        lignes_invalides.to_csv(ERROR_FILE, index=False)

    ti = context["ti"]
    ti.xcom_push(key="valid_rows", value=int(len(lignes_valides)))
    ti.xcom_push(key="invalid_rows", value=int(len(lignes_invalides)))
    ti.xcom_push(key="total_rows", value=int(total))

    return int(len(lignes_valides))


def _choisir_chemin(**context):
    ti = context["ti"]
    valid_rows = ti.xcom_pull(key="valid_rows", task_ids="controle_qualite")
    invalid_rows = ti.xcom_pull(key="invalid_rows", task_ids="controle_qualite")

    if not valid_rows:
        return "arret_donnees_invalides"
    if invalid_rows and invalid_rows > 0:
        ti.xcom_push(key="status", value="partial")
    else:
        ti.xcom_push(key="status", value="success")
    return "charger_donnees"


def _arret_donnees_invalides(**context):
    context["ti"].xcom_push(key="status", value="failed")
    raise ValueError("Aucune ligne valide, arrêt propre du workflow.")


def _charger_donnees(**context):
    df = pd.read_csv(DATASET_FILE)

    df["montant"] = pd.to_numeric(df["montant"], errors="coerce")
    df["quantite"] = pd.to_numeric(df["quantite"], errors="coerce")
    df["prix"] = pd.to_numeric(df["prix"], errors="coerce")

    masque_valide = (
        df["order_id"].notna()
        & df["montant"].notna()
        & (df["montant"] >= 0)
        & df["quantite"].notna()
        & (df["quantite"] > 0)
        & ~df.duplicated(subset=["order_id", "produit"], keep="first")
    )
    df = df[masque_valide].copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")

    chemin_propre = os.path.join(DATA_DIR, "_clean_dataset.parquet")
    df.to_parquet(chemin_propre, index=False)
    context["ti"].xcom_push(key="clean_path", value=chemin_propre)
    return chemin_propre


def _lire_donnees_propres(ti) -> pd.DataFrame:
    chemin = ti.xcom_pull(key="clean_path", task_ids="charger_donnees")
    return pd.read_parquet(chemin)


def _calculer_indicateurs(**context):
    ti = context["ti"]
    df = _lire_donnees_propres(ti)

    df["date"] = pd.to_datetime(df["date"], errors="coerce")

    nb_commandes = int(df["order_id"].nunique())
    nb_clients = int(df["client"].nunique())
    chiffre_affaires = float(df["montant"].sum())
    panier_moyen = float(chiffre_affaires / nb_commandes) if nb_commandes else 0.0

    top_produits = (
        df.groupby("produit")
        .agg(sales=("quantite", "sum"), revenue=("montant", "sum"))
        .sort_values("sales", ascending=False)
        .head(10)
        .reset_index()
    )
    top_produits_list = [
        {
            "product": row["produit"],
            "sales": int(row["sales"]),
            "revenue": round(float(row["revenue"]), 2),
        }
        for _, row in top_produits.iterrows()
    ]

    ca_par_categorie = (
        df.groupby("produit")["montant"].sum().round(2).sort_values(ascending=False)
    )
    categorie_metrics = [
        {"category": cat, "revenue": float(rev)}
        for cat, rev in ca_par_categorie.items()
    ]

    df["region_short"] = df["region"].astype(str).str.split(",").str[-1].str.strip()
    region_group = (
        df.groupby("region_short")
        .agg(orders=("order_id", "nunique"), revenue=("montant", "sum"))
        .sort_values("revenue", ascending=False)
        .reset_index()
    )
    region_metrics = [
        {
            "region": row["region_short"],
            "orders": int(row["orders"]),
            "revenue": round(float(row["revenue"]), 2),
        }
        for _, row in region_group.iterrows()
    ]

    df["mois"] = df["date"].dt.to_period("M").astype(str)
    evolution = df.groupby("mois")["montant"].sum().round(2)
    evolution_metrics = [
        {"month": mois, "revenue": float(rev)} for mois, rev in evolution.items()
    ]

    ti.xcom_push(
        key="global_metrics",
        value={
            "nb_commandes": nb_commandes,
            "nb_clients": nb_clients,
            "chiffre_affaires": round(chiffre_affaires, 2),
            "panier_moyen": round(panier_moyen, 2),
        },
    )
    ti.xcom_push(key="top_products", value=top_produits_list)
    ti.xcom_push(key="category_metrics", value=categorie_metrics)
    ti.xcom_push(key="region_metrics", value=region_metrics)
    ti.xcom_push(key="evolution_metrics", value=evolution_metrics)

    top_categories = [c["category"] for c in categorie_metrics[:TOP_CATEGORIES]]
    ti.xcom_push(key="top_categories", value=top_categories)
    return top_categories


def _analyser_categorie(categorie: str, **context):
    ti = context["ti"]
    df = _lire_donnees_propres(ti)
    sous_ensemble = df[df["produit"] == categorie]

    resultat = {
        "category": categorie,
        "orders": int(sous_ensemble["order_id"].nunique()),
        "quantity": int(sous_ensemble["quantite"].sum()),
        "revenue": round(float(sous_ensemble["montant"].sum()), 2),
    }
    ti.xcom_push(key=f"analyse_{categorie}", value=resultat)
    return resultat


def _generer_rapport(**context):
    ti = context["ti"]
    status = ti.xcom_pull(key="status", task_ids="choisir_chemin") or "success"
    global_metrics = ti.xcom_pull(key="global_metrics", task_ids="calculer_indicateurs")
    top_products = ti.xcom_pull(key="top_products", task_ids="calculer_indicateurs")
    region_metrics = ti.xcom_pull(key="region_metrics", task_ids="calculer_indicateurs")
    category_metrics = ti.xcom_pull(
        key="category_metrics", task_ids="calculer_indicateurs"
    )
    evolution_metrics = ti.xcom_pull(
        key="evolution_metrics", task_ids="calculer_indicateurs"
    )
    valid_rows = ti.xcom_pull(key="valid_rows", task_ids="controle_qualite")
    invalid_rows = ti.xcom_pull(key="invalid_rows", task_ids="controle_qualite")

    document = {
        "execution_date": context["ds"],
        "dag_id": "ecommerce_sales_pipeline",
        "dataset": DATASET_NAME,
        "source_file": os.path.basename(DATASET_FILE),
        "status": status,
        "global_metrics": global_metrics,
        "top_products": top_products,
        "category_metrics": category_metrics,
        "region_metrics": region_metrics,
        "evolution_metrics": evolution_metrics,
        "quality": {
            "valid_rows": valid_rows,
            "invalid_rows": invalid_rows,
            "error_file": os.path.basename(ERROR_FILE)
            if invalid_rows
            else None,
        },
    }
    ti.xcom_push(key="report_document", value=document)
    return document


def _stocker_mongodb(**context):
    from pymongo import MongoClient

    ti = context["ti"]
    document = ti.xcom_pull(key="report_document", task_ids="generer_rapport")

    client = MongoClient(MONGO_URI)
    try:
        collection = client[MONGO_DB][MONGO_COLLECTION]
        result = collection.insert_one(document)
        ti.xcom_push(key="mongo_id", value=str(result.inserted_id))
    finally:
        client.close()
    return "stocke"


with DAG(
    dag_id="ecommerce_sales_pipeline",
    description="Pipeline e-commerce : extraction, qualité, KPI et stockage MongoDB",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    tags=["ecommerce", "kpi", "mongodb"],
) as dag:

    attendre_fichier = FileSensor(
        task_id="attendre_fichier",
        fs_conn_id=FILE_SENSOR_CONN_ID,
        filepath=FILE_SENSOR_PATH,
        poke_interval=30,
        timeout=60 * 10,
        mode="reschedule",
    )

    verifier_existence = PythonOperator(
        task_id="verifier_existence",
        python_callable=_verifier_existence,
    )

    verifier_non_vide = PythonOperator(
        task_id="verifier_non_vide",
        python_callable=_verifier_non_vide,
    )

    controle_qualite = PythonOperator(
        task_id="controle_qualite",
        python_callable=_controle_qualite,
    )

    choisir_chemin = BranchPythonOperator(
        task_id="choisir_chemin",
        python_callable=_choisir_chemin,
    )

    arret_donnees_invalides = PythonOperator(
        task_id="arret_donnees_invalides",
        python_callable=_arret_donnees_invalides,
    )

    charger_donnees = PythonOperator(
        task_id="charger_donnees",
        python_callable=_charger_donnees,
    )

    calculer_indicateurs = PythonOperator(
        task_id="calculer_indicateurs",
        python_callable=_calculer_indicateurs,
    )

    generer_rapport = PythonOperator(
        task_id="generer_rapport",
        python_callable=_generer_rapport,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    stocker_mongodb = PythonOperator(
        task_id="stocker_mongodb",
        python_callable=_stocker_mongodb,
    )

    attendre_fichier >> verifier_existence >> verifier_non_vide >> controle_qualite
    controle_qualite >> choisir_chemin
    choisir_chemin >> arret_donnees_invalides
    choisir_chemin >> charger_donnees >> calculer_indicateurs

    taches_categories = []
    for _cat in _categories_dynamiques():
        tache = PythonOperator(
            task_id=f"analyse_categorie_{_cat}",
            python_callable=_analyser_categorie,
            op_kwargs={"categorie": _cat},
        )
        calculer_indicateurs >> tache >> generer_rapport
        taches_categories.append(tache)

    generer_rapport >> stocker_mongodb

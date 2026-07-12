from __future__ import annotations

from pathlib import Path

import pandas as pd

from dags import ecommerce_sales_pipeline as pipeline


class DummyTI:
	def __init__(self):
		self.pushed = {}
		self.preloaded = {}

	def xcom_push(self, key, value):
		self.pushed[(None, key)] = value

	def xcom_pull(self, key=None, task_ids=None):
		if (task_ids, key) in self.preloaded:
			return self.preloaded[(task_ids, key)]
		return self.pushed.get((None, key))


def test_dag_structure_minimale():
	dag = pipeline.dag
	assert dag.dag_id == "ecommerce_sales_pipeline"

	expected = {
		"attendre_fichier",
		"verifier_existence",
		"verifier_non_vide",
		"controle_qualite",
		"choisir_chemin",
		"arret_donnees_invalides",
		"charger_donnees",
		"calculer_indicateurs",
		"generer_rapport",
		"stocker_mongodb",
	}
	assert expected.issubset(set(dag.task_ids))


def test_controle_qualite_rejette_lignes_invalides(tmp_path, monkeypatch):
	data_file = tmp_path / "dataset.csv"
	error_file = tmp_path / "errors.csv"

	df = pd.DataFrame(
		[
			{
				"order_id": "o1",
				"date": "2026-06-01",
				"produit": "pc",
				"quantite": 1,
				"prix": 100,
				"montant": 100,
				"region": "Paris, FR",
				"client": "c1",
			},
			{
				"order_id": "o1",
				"date": "2026-06-01",
				"produit": "pc",
				"quantite": 1,
				"prix": 100,
				"montant": 100,
				"region": "Paris, FR",
				"client": "c1",
			},
			{
				"order_id": "o2",
				"date": "2026-06-01",
				"produit": "mouse",
				"quantite": 1,
				"prix": 50,
				"montant": -5,
				"region": "Lyon, FR",
				"client": "c2",
			},
			{
				"order_id": "o3",
				"date": "2026-06-01",
				"produit": "keyboard",
				"quantite": 0,
				"prix": 80,
				"montant": 80,
				"region": "Nice, FR",
				"client": "c3",
			},
			{
				"order_id": None,
				"date": "2026-06-01",
				"produit": "screen",
				"quantite": 1,
				"prix": 200,
				"montant": 200,
				"region": "Lille, FR",
				"client": "c4",
			},
		]
	)
	df.to_csv(data_file, index=False)

	monkeypatch.setattr(pipeline, "DATASET_FILE", str(data_file))
	monkeypatch.setattr(pipeline, "ERROR_FILE", str(error_file))

	ti = DummyTI()
	valid_count = pipeline._controle_qualite(ti=ti)

	assert valid_count == 1
	assert ti.pushed[(None, "valid_rows")] == 1
	assert ti.pushed[(None, "invalid_rows")] == 4
	assert ti.pushed[(None, "total_rows")] == 5
	assert error_file.exists()

	rejected = pd.read_csv(error_file)
	assert "motif_rejet" in rejected.columns
	assert (rejected["motif_rejet"].str.contains("identifiant_duplique")).any()
	assert (rejected["motif_rejet"].str.contains("montant_negatif")).any()
	assert (rejected["motif_rejet"].str.contains("quantite_invalide")).any()


def test_calcul_indicateurs_pousse_les_kpi(tmp_path, monkeypatch):
	clean_path = tmp_path / "clean.parquet"
	df = pd.DataFrame(
		[
			{
				"order_id": "o1",
				"date": "2026-06-01",
				"produit": "pc",
				"quantite": 2,
				"prix": 100,
				"montant": 200,
				"region": "Paris, FR",
				"client": "c1",
			},
			{
				"order_id": "o2",
				"date": "2026-06-15",
				"produit": "mouse",
				"quantite": 1,
				"prix": 50,
				"montant": 50,
				"region": "Lyon, FR",
				"client": "c2",
			},
		]
	)
	df.to_parquet(clean_path, index=False)

	ti = DummyTI()
	ti.preloaded[("charger_donnees", "clean_path")] = str(clean_path)

	result = pipeline._calculer_indicateurs(ti=ti)

	global_metrics = ti.pushed[(None, "global_metrics")]
	assert global_metrics["nb_commandes"] == 2
	assert global_metrics["nb_clients"] == 2
	assert global_metrics["chiffre_affaires"] == 250.0
	assert global_metrics["panier_moyen"] == 125.0
	assert len(ti.pushed[(None, "top_products")]) >= 1
	assert len(ti.pushed[(None, "region_metrics")]) >= 1
	assert len(ti.pushed[(None, "evolution_metrics")]) >= 1
	assert isinstance(result, list)


def test_generer_rapport_structure_document():
	ti = DummyTI()
	ti.preloaded[("choisir_chemin", "status")] = "success"
	ti.preloaded[("calculer_indicateurs", "global_metrics")] = {
		"nb_commandes": 2,
		"nb_clients": 2,
		"chiffre_affaires": 250.0,
		"panier_moyen": 125.0,
	}
	ti.preloaded[("calculer_indicateurs", "top_products")] = [
		{"product": "pc", "sales": 2, "revenue": 200.0}
	]
	ti.preloaded[("calculer_indicateurs", "category_metrics")] = [
		{"category": "pc", "revenue": 200.0}
	]
	ti.preloaded[("calculer_indicateurs", "region_metrics")] = [
		{"region": "FR", "orders": 2, "revenue": 250.0}
	]
	ti.preloaded[("calculer_indicateurs", "evolution_metrics")] = [
		{"month": "2026-06", "revenue": 250.0}
	]
	ti.preloaded[("controle_qualite", "valid_rows")] = 2
	ti.preloaded[("controle_qualite", "invalid_rows")] = 0

	document = pipeline._generer_rapport(ti=ti, ds="2026-06-01")

	assert document["dag_id"] == "ecommerce_sales_pipeline"
	assert document["dataset"] == pipeline.DATASET_NAME
	assert document["status"] == "success"
	assert "global_metrics" in document
	assert "top_products" in document
	assert "region_metrics" in document
	assert document["quality"]["valid_rows"] == 2
	assert document["quality"]["invalid_rows"] == 0
	assert ti.pushed[(None, "report_document")]["dag_id"] == "ecommerce_sales_pipeline"

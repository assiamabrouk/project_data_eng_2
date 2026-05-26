# Documentation Opérationnelle et Technique : Mexora Data Lake RH

![Version](https://img.shields.io/badge/version-2.0.0-blue.svg)
![Python](https://img.shields.io/badge/python-3.9%2B-green.svg)

Bienvenue dans le référentiel principal du projet **Mexora Data Lake RH**. Ce système est une infrastructure complète de traitement de données (Data Engineering) spécialisée dans l'ingestion, le nettoyage, l'enrichissement sémantique (NLP) et l'analyse avancée des offres d'emploi dans le secteur des technologies de l'information (IT) au Maroc.

Ce document fournit un guide exhaustif pour comprendre l'architecture, déployer le système localement, exécuter les pipelines ETL et interpréter les résultats générés.

---

## Table des Matières
1. [Contexte et Objectifs Stratégiques](#1-contexte-et-objectifs-stratégiques)
2. [Architecture du Système (Modèle Medallion)](#2-architecture-du-système-modèle-medallion)
3. [Structure de l'Espace de Travail](#3-structure-de-lespace-de-travail)
4. [Guide d'Installation et de Déploiement](#4-guide-dinstallation-et-de-déploiement)
5. [Orchestration et Exécution du Pipeline](#5-orchestration-et-exécution-du-pipeline)
6. [Dictionnaire de Données (Couches)](#6-dictionnaire-de-données-couches)
7. [Visualisations et Livrables](#7-visualisations-et-livrables)
8. [Résolution des Problèmes (Troubleshooting)](#8-résolution-des-problèmes-troubleshooting)

---

## 1. Contexte et Objectifs Stratégiques

Le marché IT marocain est en pleine mutation, avec une forte demande pour des profils hautement qualifiés (Data Engineers, Cloud Architects, Full Stack Developers) concentrés sur des pôles spécifiques comme Casablanca, Rabat et Tanger. 

**Objectifs du Data Lake :**
*   **Centralisation :** Agréger les données de multiples sources (LinkedIn, Rekrute, MarocAnnonces) en un point unique.
*   **Qualité :** Nettoyer le "bruit" des données web (valeurs aberrantes, doublons, formats de salaires multiples).
*   **Intelligence :** Utiliser le Traitement du Langage Naturel (NLP) pour extraire avec précision les compétences techniques noyées dans les descriptions de postes.
*   **Aide à la Décision :** Fournir aux ressources humaines (DRH) des tableaux de bord interactifs pour adapter les grilles salariales et les stratégies d'acquisition de talents.

---

## 2. Architecture du Système (Modèle Medallion)

Le projet repose sur l'architecture standard de l'industrie **Medallion**, garantissant la gouvernance, la qualité et la performance du traitement de la donnée.

### Couche Bronze (La Source de Vérité Immuable)
*   **Rôle :** Stocker les données brutes exactement telles qu'elles ont été collectées. Aucune donnée n'est supprimée ou modifiée.
*   **Format :** Fichiers `JSON` hiérarchiques.
*   **Stratégie de Partitionnement :** `data_lake/bronze/<source>/<année_mois>/`. Ce découpage optimise la relecture et isole les erreurs de collecte.

### Couche Silver (La Raffinerie de Données)
*   **Rôle :** Nettoyer, filtrer, et standardiser les données (formats de date, conversion des salaires en MAD, écrêtage des valeurs aberrantes).
*   **Enrichissement NLP :** Croisement des descriptions textuelles avec un référentiel de +300 compétences IT pour extraire les technologies clés via des expressions régulières (Regex).
*   **Format :** `Apache Parquet` (colonnaire, fortement typé, compressé via Snappy).
*   **Stratégie de Partitionnement :** `data_lake/silver/offres_clean/ville=<ville>/partition_month=<mois>/`.

### Couche Gold (Les Données Métier)
*   **Rôle :** Tables analytiques agrégées, prêtes pour la Business Intelligence (Power BI, Tableau) ou les algorithmes de Machine Learning.
*   **Moteur de Calcul :** **DuckDB** est utilisé pour exécuter des requêtes SQL analytiques (OLAP) ultra-rapides directement sur les fichiers Parquet de la couche Silver.
*   **Format :** `Apache Parquet`.

---

## 3. Structure de l'Espace de Travail

Une compréhension claire de l'arborescence est essentielle pour naviguer dans le projet :

```text
mexora_data_lake/
├── analysis/               # Scripts d'extraction des données Gold vers CSV
├── data/                   # Fichiers sources statiques
│   ├── entreprises_it_maroc.csv
│   ├── offres_emploi_it_maroc.json
│   └── referentiel_competences_it.json
├── data_lake/              # Répertoire principal généré par le pipeline
│   ├── bronze/             # Fichiers JSON partitionnés
│   ├── silver/             # Fichiers Parquet nettoyés et extractions NLP
│   └── gold/               # Tables agrégées
├── latex/                  # Code source LaTeX pour les rapports et visualisations
├── livrables/              # Documents finaux classés par étape du projet
├── notebooks/              # Tableaux de bord interactifs (Jupyter)
├── pipeline/               # Code source du moteur ETL
│   ├── bronze_ingestion.py
│   ├── silver_transform.py
│   ├── silver_nlp.py
│   ├── gold_aggregation.py
│   └── utils.py
├── reports/                # Exports analytiques (fichiers CSV)
├── main.py                 # Orchestrateur central (Point d'entrée CLI)
└── requirements.txt        # Liste des dépendances Python
```

---

## 4. Guide d'Installation et de Déploiement

### 4.1. Prérequis Système
*   **Système d'exploitation :** Linux, macOS, ou Windows (avec WSL2 recommandé).
*   **Python :** Version 3.9 à 3.12.
*   **Espace disque :** Minimum 500 Mo disponibles.

### 4.2. Installation Étape par Étape

1.  **Cloner le référentiel :**
    Téléchargez le projet sur votre machine locale et accédez au répertoire.

2.  **Créer un environnement virtuel (Fortement recommandé) :**
    Il est crucial d'isoler les dépendances du projet de votre système global.
    ```bash
    python3 -m venv .venv
    ```

3.  **Activer l'environnement virtuel :**
    *   *Sur Linux/macOS :* `source .venv/bin/activate`
    *   *Sur Windows (CMD) :* `.venv\Scripts\activate.bat`
    *   *Sur Windows (PowerShell) :* `.venv\Scripts\Activate.ps1`

4.  **Installer les dépendances :**
    ```bash
    pip install --upgrade pip
    pip install -r requirements.txt
    ```

### 4.3. Vérification des Données Sources
Avant de lancer le pipeline, vérifiez que le dossier `data/` contient bien le fichier `offres_emploi_it_maroc.json` (dataset de 5000 offres synthétiques/réelles) et `referentiel_competences_it.json`.

---

## 5. Orchestration et Exécution du Pipeline

L'ensemble du système est piloté par un script orchestrateur unique : `main.py`. Il expose une interface en ligne de commande (CLI) flexible.

### Exécution Intégrale (Recommandée)
Pour exécuter le pipeline de bout en bout (de la lecture du JSON source à la génération des rapports CSV finaux) :
```bash
python3 main.py --mode full
```

### Exécution Modulaire (Étape par Étape)
Utile pour le débogage ou si vous modifiez la logique d'une couche spécifique.

*   **Ingestion Bronze Uniquement :** Lit le fichier source et génère les partitions JSON.
    ```bash
    python3 main.py --mode bronze
    ```
*   **Transformation Silver :** Nettoie les données Bronze et applique l'extraction NLP.
    ```bash
    python3 main.py --mode silver
    ```
*   **Agrégation Gold :** Utilise DuckDB pour créer les tables métiers à partir des fichiers Silver.
    ```bash
    python3 main.py --mode gold
    ```
*   **Analyse et Exports :** Génère les fichiers `.csv` dans le dossier `reports/`.
    ```bash
    python3 main.py --mode analysis
    ```

---

## 6. Visualisations et Livrables

La finalité du Data Lake est de produire de l'information décisionnelle.

*   **Le Tableau de Bord Interactif :**
    Ouvrez `notebooks/tableau_bord_it_maroc.ipynb` avec Jupyter ou VS Code. Il contient des visualisations interactives (Plotly) avancées : cartes géographiques, corrélations, et benchmarks salariaux.
*   **Rapports Managériaux :**
    Le dossier `latex/` contient les codes sources permettant de générer des PDF de haute qualité :
    *   `rapport_RH.pdf` : Rapport textuel stratégique pour la Direction des Ressources Humaines.
    *   `visualisations_dashboard.pdf` : Annexes graphiques reproduisant statiquement les visualisations interactives.
    *   `conception_architecture.pdf` : Document d'ingénierie détaillant les choix techniques.

---

## 7. Résolution des Problèmes (Troubleshooting)

*   **Erreur `FileNotFoundError` lors de l'exécution Silver ou Gold :**
    *   *Cause :* Vous essayez d'exécuter une couche supérieure sans avoir exécuté les couches inférieures.
    *   *Solution :* Lancez `python3 main.py --mode full` pour reconstruire l'ensemble du Data Lake.
*   **Erreur liée à `pyarrow` ou `duckdb` :**
    *   *Cause :* Incompatibilité de version ou bibliothèques manquantes.
    *   *Solution :* Assurez-vous d'avoir activé votre environnement virtuel (`source .venv/bin/activate`) et réinstallez les dépendances : `pip install -r requirements.txt --force-reinstall`.
*   **Comportement inattendu lors de la modification du code :**
    *   *Solution :* Supprimez manuellement le dossier `data_lake/` pour forcer un nettoyage complet avant de relancer le pipeline `full`.

---
*Maintenu par l'Équipe Data Engineering Mexora - 2024/2026*

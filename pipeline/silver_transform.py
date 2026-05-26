"""
TRANSFORMATION SILVER
Nettoie et standardise les offres brutes de la couche Bronze.
Sortie : format Parquet normalisé et typé.
"""

import json
import logging
import pandas as pd
import glob
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any

from utils import (
    DataLakePaths, log_stage, standardize_city, parse_salary,
    standardize_contract_type, parse_experience, standardize_date_format,
    validate_date_coherence, save_parquet
)

logger = logging.getLogger(__name__)


def load_bronze_offers(paths: DataLakePaths) -> List[Dict]:
    """
    Charge l'ensemble des fichiers JSON de la couche Bronze et les combine.

    Parcourt récursivement le répertoire Bronze pour récupérer toutes les offres
    brutes partitionnées.

    Args:
        paths (DataLakePaths): Objet contenant les chemins structurés du data lake.

    Returns:
        List[Dict]: Une liste fusionnée de tous les dictionnaires d'offres d'emploi.
    """
    log_stage("TRANSFORMATION SILVER : Chargement des fichiers Bronze")
    
    all_offers = []
    bronze_files = list(paths.bronze.rglob("offres_raw.json"))
    
    logger.info(f"Trouvé {len(bronze_files)} fichiers Bronze")
    
    for filepath in sorted(bronze_files):
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                offers = json.load(f)
            all_offers.extend(offers)
            # Utilisation de filepath.parent.parent.name et filepath.parent.name pour un meilleur logging
            logger.info(f"  Chargement de {len(offers)} offres depuis {filepath.parent.parent.name}/{filepath.parent.name}")
        except Exception as e:
            logger.error(f"  Erreur lors du chargement de {filepath} : {e}")
    
    logger.info(f"Total d'offres Bronze chargées : {len(all_offers)}")
    return all_offers


def transform_offers(offers: List[Dict]) -> pd.DataFrame:
    """
    Applique les règles de nettoyage et de normalisation sur les offres brutes.

    Cette fonction normalise les villes, les types de contrat, les salaires, les
    niveaux d'expérience et les dates. Elle convertit ensuite les données en un
    DataFrame pandas avec des types de colonnes optimisés.

    Args:
        offers (List[Dict]): Liste des dictionnaires d'offres brutes.

    Returns:
        pd.DataFrame: Un DataFrame nettoyé, normalisé et typé.
    """
    log_stage("TRANSFORMATION SILVER : Normalisation des données")
    
    records = []
    errors = {'total': 0, 'skipped': 0, 'warnings': 0}
    
    for i, offer in enumerate(offers):
        try:
            # Champs de base (préservés)
            record = {
                'id_offre': offer.get('id_offre'),
                'source': offer.get('source', '').lower(),
                'entreprise': offer.get('entreprise', '').strip(),
                'description': offer.get('description', ''),
            }
            
            # STANDARDISATION DE LA VILLE
            ville_raw = offer.get('ville')
            record['ville'] = standardize_city(ville_raw)
            if record['ville'] is None:
                logger.warning(f"  Offre {record['id_offre']} : Ville invalide '{ville_raw}'")
                errors['warnings'] += 1
            
            # TITRE (préservé mais nettoyé)
            record['titre_poste'] = offer.get('titre_poste', '').strip()
            
            # ANALYSE DU SALAIRE
            salary_raw = offer.get('salaire_brut')
            sal_min, sal_max = parse_salary(salary_raw)
            record['salaire_min'] = sal_min
            record['salaire_max'] = sal_max
            if sal_min is None:
                logger.warning(f"  Offre {record['id_offre']} : Salaire invalide '{salary_raw}'")
                errors['warnings'] += 1
            
            # STANDARDISATION DU TYPE DE CONTRAT
            contract_raw = offer.get('type_contrat')
            record['type_contrat'] = standardize_contract_type(contract_raw)
            
            # ANALYSE DE L'EXPÉRIENCE
            exp_raw = offer.get('experience_requise')
            exp_min, exp_max = parse_experience(exp_raw)
            record['experience_min'] = exp_min
            record['experience_max'] = exp_max
            if exp_min is None:
                logger.warning(f"  Offre {record['id_offre']} : Expérience invalide '{exp_raw}'")
                errors['warnings'] += 1
            
            # NIVEAU D'ÉTUDES
            record['niveau_etudes'] = offer.get('niveau_etudes', '').strip()
            
            # SECTEUR
            record['secteur'] = offer.get('secteur', 'IT / Telecom').strip()
            
            # DATES
            pub_date_raw = offer.get('date_publication')
            exp_date_raw = offer.get('date_expiration')
            
            record['date_publication'] = standardize_date_format(pub_date_raw)
            record['date_expiration'] = standardize_date_format(exp_date_raw)
            record['year_month'] = pub_date_raw.split('-')[:2] if pub_date_raw else None
            
            # Valider la cohérence des dates
            if record['date_publication'] and record['date_expiration']:
                if not validate_date_coherence(record['date_publication'], record['date_expiration']):
                    logger.warning(f"  Offre {record['id_offre']} : Incohérence des dates (pub > exp)")
                    errors['warnings'] += 1
            
            # DÉTAILS DE L'EMPLOI
            record['nb_postes'] = int(offer.get('nb_postes', 1))
            record['teletravail'] = offer.get('teletravail', 'Hybride').strip()
            
            # LANGUES
            langues = offer.get('langue_requise', [])
            if isinstance(langues, list):
                record['langue_requise'] = '|'.join(langues)
            else:
                record['langue_requise'] = str(langues)
            
            # COMPÉTENCES BRUTES (pour le traitement NLP ultérieur)
            record['competences_brut'] = offer.get('competences_brut', '').strip()
            
            records.append(record)
        
        except Exception as e:
            logger.error(f"  Erreur lors de la transformation de l'offre {i} : {e}")
            errors['errors'] = errors.get('errors', 0) + 1
    
    df = pd.DataFrame(records)
    
    # Conversion des types
    df['id_offre'] = df['id_offre'].astype('string')
    df['source'] = df['source'].astype('category')
    df['ville'] = df['ville'].astype('string')
    df['titre_poste'] = df['titre_poste'].astype('string')
    df['entreprise'] = df['entreprise'].astype('string')
    df['salaire_min'] = pd.to_numeric(df['salaire_min'], errors='coerce')
    df['salaire_max'] = pd.to_numeric(df['salaire_max'], errors='coerce')
    df['type_contrat'] = df['type_contrat'].astype('category')
    df['experience_min'] = pd.to_numeric(df['experience_min'], errors='coerce')
    df['experience_max'] = pd.to_numeric(df['experience_max'], errors='coerce')
    df['teletravail'] = df['teletravail'].astype('category')
    
    logger.info(f"Transformation de {len(df)} offres en DataFrame typé")
    logger.info(f"  Avertissements : {errors['warnings']}")
    if errors.get('errors'):
        logger.warning(f"  Erreurs (sautées) : {errors['errors']}")
    
    return df


def save_silver_clean(df: pd.DataFrame, paths: DataLakePaths) -> None:
    """
    Sauvegarde les offres nettoyées dans la couche Silver au format Parquet.

    Args:
        df (pd.DataFrame): Le DataFrame des offres nettoyées.
        paths (DataLakePaths): Objet contenant les chemins structurés du data lake.
    """
    log_stage("TRANSFORMATION SILVER : Sauvegarde des offres nettoyées")
    
    save_parquet(df, paths.silver_clean_file(), compression="snappy")
    logger.info(f" Sauvegarde de {len(df)} offres nettoyées dans SILVER")


def get_silver_statistics(df: pd.DataFrame) -> Dict[str, Any]:
    """
    Génère des statistiques de qualité et de couverture sur les données Silver.

    Args:
        df (pd.DataFrame): Le DataFrame Silver à analyser.

    Returns:
        Dict[str, Any]: Un dictionnaire contenant les indicateurs de qualité (taux de remplissage,
            répartition par source, etc.).
    """
    log_stage("SILVER : Statistiques de qualité")
    
    stats = {
        'total_records': len(df),
        'columns': len(df.columns),
        'sources': df['source'].value_counts().to_dict(),
        'cities': df['ville'].value_counts(dropna=False).head(10).to_dict(),
        'contracts': df['type_contrat'].value_counts(dropna=False).to_dict(),
        'salary_coverage': (df['salaire_min'].notna().sum() / len(df) * 100),
        'experience_coverage': (df['experience_min'].notna().sum() / len(df) * 100),
        'date_range': {
            'start': df['date_publication'].min(),
            'end': df['date_publication'].max()
        }
    }
    
    logger.info(f"Enregistrements : {stats['total_records']}")
    logger.info(f"Sources : {stats['sources']}")
    logger.info(f"Villes (top) : {list(stats['cities'].keys())}")
    logger.info(f"Couverture des salaires : {stats['salary_coverage']:.1f}%")
    logger.info(f"Couverture de l'expérience : {stats['experience_coverage']:.1f}%")
    
    return stats


def run_silver_transformation(paths: DataLakePaths = None):
    """
    Orchestre le pipeline de transformation de la couche Bronze vers Silver.

    Cette fonction gère le chargement des données brutes, leur normalisation,
    leur sauvegarde en Parquet et la génération de statistiques de qualité.

    Args:
        paths (DataLakePaths, optional): Chemins du data lake. Si None, une nouvelle instance est créée.

    Returns:
        Tuple[pd.DataFrame, Dict]: Un tuple contenant le DataFrame transformé et ses statistiques.

    Raises:
        Exception: En cas d'échec d'une étape du pipeline de transformation.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Charger les offres Bronze
        offers = load_bronze_offers(paths)
        
        # Transformer avec normalisation
        df = transform_offers(offers)
        
        # Sauvegarder dans Silver
        save_silver_clean(df, paths)
        
        # Statistiques
        stats = get_silver_statistics(df)
        
        logger.info(f"\n TRANSFORMATION SILVER TERMINÉE : {len(df)} offres nettoyées sauvegardées")
        return df, stats
    
    except Exception as e:
        logger.error(f"La transformation Silver a échoué : {e}")
        raise


if __name__ == "__main__":
    run_silver_transformation()

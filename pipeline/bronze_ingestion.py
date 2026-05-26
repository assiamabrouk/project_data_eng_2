"""
INGESTION BRONZE MEXORA
Archive les partitions de données brutes en toute sécurité dans le data lake.
"""

import json
import logging
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Any

from utils import DataLakePaths, get_year_month_from_date, log_stage

logger = logging.getLogger(__name__)


def ingest_raw_offers(source_file: str) -> Dict[tuple, List[Dict]]:
    """
    Charge les offres brutes à partir d'un fichier JSON et les partitionne par source et par période (année_mois).

    Args:
        source_file (str): Chemin vers le fichier JSON contenant les offres d'emploi brutes.

    Returns:
        Dict[tuple, List[Dict]]: Un dictionnaire dont les clés sont des tuples (source, année_mois)
            et les valeurs sont des listes d'offres d'emploi.

    Raises:
        FileNotFoundError: Si le fichier source n'est pas trouvé.
    """
    log_stage("INGESTION BRONZE : Chargement des offres brutes")
    
    if not Path(source_file).exists():
        logger.error(f"Fichier source non trouvé : {source_file}")
        raise FileNotFoundError(source_file)
    
    with open(source_file, 'r', encoding='utf-8') as f:
        offers = json.load(f)
    
    logger.info(f"Chargement de {len(offers)} offres brutes depuis {source_file}")
    
    # Partitionnement par source et par date
    partitions = defaultdict(list)
    
    for offer in offers:
        try:
            source = offer.get('source', 'unknown').lower()
            pub_date = offer.get('date_publication', '2024-01-01')
            year_month = get_year_month_from_date(pub_date)
            
            if not year_month:
                logger.warning(f"Impossible d'extraire année_mois de {pub_date}, saut de l'offre {offer.get('id_offre')}")
                continue
            
            key = (source, year_month)
            partitions[key].append(offer)
        
        except Exception as e:
            logger.error(f"Erreur lors du traitement de l'offre : {e}")
            continue
    
    logger.info(f"Partitionné en {len(partitions)} groupes")
    return partitions


def save_bronze_partitions(partitions: Dict[tuple, List[Dict]], paths: DataLakePaths) -> int:
    """
    Sauvegarde les partitions d'offres dans la couche Bronze du data lake sous format JSON.

    Args:
        partitions (Dict[tuple, List[Dict]]): Dictionnaire des offres partitionnées par (source, année_mois).
        paths (DataLakePaths): Objet contenant les chemins structurés du data lake.

    Returns:
        int: Le nombre total d'offres sauvegardées dans la couche Bronze.
    """
    log_stage("INGESTION BRONZE : Sauvegarde des partitions")
    
    total_saved = 0
    
    for (source, year_month), offers in sorted(partitions.items()):
        filepath = paths.bronze_file(source, year_month)
        filepath.parent.mkdir(parents=True, exist_ok=True)
        
        # Sauvegarde avec mise en forme (indentation)
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(offers, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Sauvegardé {len(offers):4d} offres → {filepath.name}")
        total_saved += len(offers)
    
    logger.info(f"Total d'offres sauvegardées dans BRONZE : {total_saved}")
    return total_saved


def get_bronze_statistics(paths: DataLakePaths) -> Dict[str, Any]:
    """
    Analyse la couche Bronze pour générer des statistiques sur les fichiers et les offres stockés.

    Args:
        paths (DataLakePaths): Objet contenant les chemins structurés du data lake.

    Returns:
        Dict[str, Any]: Un dictionnaire contenant des statistiques telles que le nombre total de fichiers,
            le nombre total d'offres, et la répartition par source et par mois.
    """
    import glob
    
    log_stage("INGESTION BRONZE : Statistiques")
    
    stats = {
        'total_files': 0,
        'total_offers': 0,
        'sources': defaultdict(int),
        'months': defaultdict(int),
        'files': []
    }
    
    # Analyse du répertoire bronze
    for filepath in paths.bronze.rglob("offres_raw.json"):
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                offers = json.load(f)
            
            stats['total_files'] += 1
            stats['total_offers'] += len(offers)
            
            # Extraire la source et le mois du chemin : bronze/source/year_month/offres_raw.json
            month = filepath.parent.name
            source = filepath.parent.parent.name
            
            stats['sources'][source] += len(offers)
            stats['months'][month] += len(offers)
            
            stats['files'].append({
                'filename': f"{source}/{month}/{filepath.name}",
                'count': len(offers)
            })
        
        except Exception as e:
            logger.error(f"Erreur lors de la lecture de {filepath} : {e}")
    
    logger.info(f"La couche Bronze contient :")
    logger.info(f"  - {stats['total_files']} fichiers")
    logger.info(f"  - {stats['total_offers']} offres au total")
    logger.info(f"  - Sources : {dict(stats['sources'])}")
    logger.info(f"  - Mois : {sorted(stats['months'].keys())}")
    
    return stats


def run_bronze_ingestion(source_file: str = "data/offres_emploi_it_maroc.json"):
    """
    Exécute le pipeline complet d'ingestion de la couche Bronze.

    Cette fonction orchestre le chargement, le partitionnement, la sauvegarde et la génération
    de statistiques pour les données brutes.

    Args:
        source_file (str): Chemin vers le fichier source des offres.
            Par défaut "data/offres_emploi_it_maroc.json".

    Returns:
        Dict[str, Any]: Les statistiques de la couche Bronze après l'ingestion.

    Raises:
        Exception: En cas d'erreur lors du processus d'ingestion.
    """
    try:
        paths = DataLakePaths()
        
        # Charger et partitionner les offres brutes
        partitions = ingest_raw_offers(source_file)
        
        # Sauvegarder dans la couche Bronze
        total = save_bronze_partitions(partitions, paths)
        
        # Générer les statistiques
        stats = get_bronze_statistics(paths)
        
        logger.info(f"\n INGESTION BRONZE TERMINÉE : {total} offres partitionnées et archivées")
        return stats
    
    except Exception as e:
        logger.error(f"Échec de l'ingestion Bronze : {e}")
        raise


if __name__ == "__main__":
    run_bronze_ingestion()

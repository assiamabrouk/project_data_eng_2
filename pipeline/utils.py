"""
Utilitaires partagés pour le pipeline du data lake.
"""

import logging
import json
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any, Optional, Tuple
import pandas as pd
import pyarrow.parquet as pq

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataLakePaths:
    """
    Gestionnaire des chemins structurés pour le Mexora Data Lake.

    Définit les emplacements standards pour les couches Bronze, Silver et Gold
    et assure la création des répertoires nécessaires.
    """
    
    def __init__(self, root_dir: str = "data_lake"):
        """
        Initialise les chemins racines du data lake.

        Args:
            root_dir (str): Répertoire racine du data lake. Par défaut "data_lake".
        """
        self.root = Path(root_dir)
        self.bronze = self.root / "bronze"
        self.silver = self.root / "silver"
        self.gold = self.root / "gold"
        
        # Créer les répertoires s'ils n'existent pas
        for path in [self.bronze, self.silver, self.gold]:
            path.mkdir(parents=True, exist_ok=True)
    
    def bronze_file(self, source: str, year_month: str) -> Path:
        """
        Génère le chemin pour un fichier partitionné dans la couche Bronze.

        Args:
            source (str): Source des données (ex: 'linkedin').
            year_month (str): Période au format AAAA_MM.

        Returns:
            Path: Chemin complet vers le fichier JSON brut.
        """
        return self.bronze / source / year_month / "offres_raw.json"
    
    def silver_clean_file(self) -> Path:
        """
        Retourne le chemin du fichier des offres nettoyées dans la couche Silver.

        Returns:
            Path: Chemin vers le fichier Parquet Silver.
        """
        return self.silver / "offres_clean" / "offres_clean.parquet"
    
    def silver_skills_file(self) -> Path:
        """
        Retourne le chemin du fichier des compétences extraites dans la couche Silver.

        Returns:
            Path: Chemin vers le fichier Parquet des compétences.
        """
        return self.silver / "competences_extraites" / "competences.parquet"
    
    def gold_skills_file(self) -> Path:
        """
        Retourne le chemin de la table analytique des compétences dans la couche Gold.

        Returns:
            Path: Chemin vers le fichier Parquet Gold.
        """
        return self.gold / "top_competences.parquet"
    
    def gold_salaries_file(self) -> Path:
        """
        Retourne le chemin de la table des salaires par profil dans la couche Gold.

        Returns:
            Path: Chemin vers le fichier Parquet Gold.
        """
        return self.gold / "salaires_par_profil.parquet"
    
    def gold_cities_file(self) -> Path:
        """
        Retourne le chemin de la table des offres par ville dans la couche Gold.

        Returns:
            Path: Chemin vers le fichier Parquet Gold.
        """
        return self.gold / "offres_par_ville.parquet"
    
    def gold_recruiters_file(self) -> Path:
        """
        Retourne le chemin de la table des entreprises recruteuses dans la couche Gold.

        Returns:
            Path: Chemin vers le fichier Parquet Gold.
        """
        return self.gold / "entreprises_recruteurs.parquet"
    
    def gold_trends_file(self) -> Path:
        """
        Retourne le chemin de la table des tendances mensuelles dans la couche Gold.

        Returns:
            Path: Chemin vers le fichier Parquet Gold.
        """
        return self.gold / "tendances_mensuelles.parquet"


def load_referentiel(referentiel_path: str = "data/referentiel_competences_it.json") -> Dict[str, Any]:
    """
    Charge le référentiel JSON des compétences IT.

    Args:
        referentiel_path (str): Chemin vers le fichier JSON du référentiel.

    Returns:
        Dict[str, Any]: Le référentiel sous forme de dictionnaire.

    Raises:
        FileNotFoundError: Si le fichier du référentiel n'est pas trouvé.
    """
    try:
        with open(referentiel_path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        logger.error(f"Référentiel non trouvé à l'emplacement {referentiel_path}")
        raise


def get_year_month_from_date(date_str: str) -> str:
    """
    Extrait l'année et le mois au format AAAA_MM d'une chaîne de date.

    Args:
        date_str (str): Date au format 'AAAA-MM-JJ'.

    Returns:
        str: La période au format 'AAAA_MM' ou None en cas d'échec.
    """
    try:
        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
        return date_obj.strftime("%Y_%m")
    except Exception as e:
        logger.warning(f"Échec de l'analyse de la date {date_str} : {e}")
        return None


def standardize_city(city: str) -> str:
    """
    Standardise et normalise le nom d'une ville marocaine.

    Args:
        city (str): Nom brut de la ville.

    Returns:
        str: Nom standardisé de la ville (ex: 'Casablanca') ou None si invalide.
    """
    if not city or pd.isna(city):
        return None
    
    city = str(city).strip().lower()
    
    # Correspondance des villes : incohérent → standardisé
    city_map = {
        "casa": "Casablanca",
        "casablanca": "Casablanca",
        "cassa": "Casablanca",
        "casa blanca": "Casablanca",
        
        "rabat": "Rabat",
        "rbat": "Rabat",
        
        "tanger": "Tanger",
        "tangier": "Tanger",
        "tanja": "Tanger",
        
        "marrakech": "Marrakech",
        "marrakesh": "Marrakech",
        
        "agadir": "Agadir",
        "agdir": "Agadir",
        
        "fès": "Fès",
        "fes": "Fès",
        "fez": "Fès",
        
        "kénitra": "Kénitra",
        "kenitra": "Kénitra",
        
        "meknès": "Meknès",
        "meknes": "Meknès",
    }
    
    return city_map.get(city, city.title())


def parse_salary(salary_str: str) -> Tuple[Optional[float], Optional[float]]:
    """
    Analyse une chaîne de caractères pour en extraire une plage salariale.

    Gère les formats comme 'min-max', les valeurs uniques, et les mentions 'mad'.

    Args:
        salary_str (str): Chaîne représentant le salaire brut.

    Returns:
        Tuple[Optional[float], Optional[float]]: Un tuple (salaire_min, salaire_max).
    """
    if not salary_str or pd.isna(salary_str):
        return None, None
    
    salary_str = str(salary_str).strip().lower()
    
    # Ignorer les indicateurs non numériques
    if any(x in salary_str for x in ["selon profil", "confidentiel", "negotiable", "négociable"]):
        return None, None
    
    try:
        # Supprimer 'mad', 'k', les espaces
        cleaned = salary_str.replace("mad", "").replace("k", "000").replace(" ", "")
        
        # Séparer sur le tiret
        if "-" in cleaned:
            parts = cleaned.split("-")
            if len(parts) == 2:
                min_sal = float(parts[0])
                max_sal = float(parts[1])
                return min_sal, max_sal
        
        # Valeur unique
        single = float(cleaned)
        return single, single
    
    except Exception as e:
        logger.warning(f"Échec de l'analyse du salaire '{salary_str}' : {e}")
        return None, None


def standardize_contract_type(contract: str) -> str:
    """
    Normalise le type de contrat d'emploi.

    Args:
        contract (str): Libellé brut du contrat.

    Returns:
        str: Libellé standardisé (ex: 'CDI', 'CDD', 'Freelance').
    """
    if not contract or pd.isna(contract):
        return None
    
    contract = str(contract).strip().lower()
    
    contract_map = {
        "cdi": "CDI",
        "contrat à durée indéterminée": "CDI",
        "permanent": "CDI",
        "indefinite": "CDI",
        
        "cdd": "CDD",
        "contrat à durée déterminée": "CDD",
        "fixed term": "CDD",
        "temporary": "CDD",
        
        "freelance": "Freelance",
        "independent": "Freelance",
        
        "stage": "Stage",
        "internship": "Stage",
        "apprenticeship": "Apprentissage",
    }
    
    # Vérifier d'abord les correspondances exactes
    if contract in contract_map:
        return contract_map[contract]
    
    # Vérifier les correspondances partielles
    for key, value in contract_map.items():
        if key in contract:
            return value
    
    return contract.upper()


def parse_experience(exp_str: str) -> Tuple[Optional[int], Optional[int]]:
    """
    Extrait le nombre d'années d'expérience requises d'une chaîne.

    Args:
        exp_str (str): Libellé brut de l'expérience (ex: '2-5 ans').

    Returns:
        Tuple[Optional[int], Optional[int]]: Un tuple (exp_min, exp_max).
    """
    if not exp_str or pd.isna(exp_str):
        return None, None
    
    exp_str = str(exp_str).strip().lower()
    
    # Cas spéciaux
    if "débutant" in exp_str or "junior" in exp_str or "no experience" in exp_str:
        return 0, 1
    if "senior" in exp_str:
        return 5, None
    
    try:
        import re
        # Extraire les nombres
        numbers = re.findall(r'\d+', exp_str)
        
        if len(numbers) >= 2:
            return int(numbers[0]), int(numbers[1])
        elif len(numbers) == 1:
            # Gérer "min X ans" ou juste "X ans"
            if "min" in exp_str or "minimum" in exp_str:
                return int(numbers[0]), None
            else:
                # Supposer qu'il s'agit d'une valeur centrée
                return int(numbers[0]), int(numbers[0]) + 2
    
    except Exception as e:
        logger.warning(f"Échec de l'analyse de l'expérience '{exp_str}' : {e}")
    
    return None, None


def standardize_date_format(date_str: str) -> str:
    """
    Normalise le format d'une date vers le standard ISO (AAAA-MM-JJ).

    Args:
        date_str (str): Date sous format varié.

    Returns:
        str: Date formatée en 'AAAA-MM-JJ' ou la chaîne originale si l'analyse échoue.
    """
    if not date_str or pd.isna(date_str):
        return None
    
    date_str = str(date_str).strip()
    
    # Essayer les formats courants
    formats = ["%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d"]
    
    for fmt in formats:
        try:
            date_obj = datetime.strptime(date_str, fmt)
            return date_obj.strftime("%Y-%m-%d")
        except:
            continue
    
    logger.warning(f"Impossible d'analyser la date '{date_str}'")
    return date_str


def validate_date_coherence(pub_date: str, exp_date: str) -> bool:
    """
    Vérifie la cohérence chronologique entre date de publication et d'expiration.

    Args:
        pub_date (str): Date de publication.
        exp_date (str): Date d'expiration.

    Returns:
        bool: True si la publication est antérieure ou égale à l'expiration.
    """
    try:
        pub = datetime.strptime(pub_date, "%Y-%m-%d")
        exp = datetime.strptime(exp_date, "%Y-%m-%d")
        return pub <= exp
    except:
        return True  # Accepter si on ne peut pas analyser


def save_parquet(df: pd.DataFrame, filepath: Path, compression: str = "snappy") -> None:
    """
    Sauvegarde un DataFrame pandas au format Parquet.

    Args:
        df (pd.DataFrame): DataFrame à sauvegarder.
        filepath (Path): Chemin complet de destination.
        compression (str): Algorithme de compression à utiliser. Par défaut "snappy".
    """
    filepath.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(filepath, compression=compression, index=False)
    logger.info(f"Sauvegardé {len(df)} lignes dans {filepath}")


def load_parquet(filepath: Path) -> pd.DataFrame:
    """
    Charge un fichier Parquet dans un DataFrame pandas.

    Args:
        filepath (Path): Chemin du fichier à charger.

    Returns:
        pd.DataFrame: Les données chargées.
    """
    df = pd.read_parquet(filepath)
    logger.info(f"Chargement de {len(df)} lignes depuis {filepath}")
    return df


def log_stage(stage_name: str):
    """
    Affiche un bandeau visuel dans les logs pour marquer une étape du pipeline.

    Args:
        stage_name (str): Nom de l'étape à afficher.
    """
    logger.info("\033[1;36m" + "◈" * 70 + "\033[0m")
    logger.info(f"\033[1;36m  ▶ {stage_name}\033[0m")
    logger.info("\033[1;36m" + "◈" * 70 + "\033[0m")

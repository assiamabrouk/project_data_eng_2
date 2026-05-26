"""
SILVER NLP
Extrait les compétences des descriptions de poste en utilisant des motifs regex et un référentiel.
Sortie : résultats d'extraction des compétences au format Parquet.
"""

import re
import logging
import pandas as pd
from typing import List, Dict, Set, Any
from collections import Counter

from utils import DataLakePaths, log_stage, load_parquet, load_referentiel, save_parquet

logger = logging.getLogger(__name__)


class SkillExtractor:
    """
    Extracteur de compétences utilisant des expressions régulières et un référentiel de compétences.

    Cette classe permet d'identifier des compétences techniques et méthodologiques dans des
    descriptions de postes en se basant sur un référentiel structuré d'alias et de familles.
    """
    
    def __init__(self, referentiel: Dict):
        """
        Initialise l'extracteur avec un référentiel de compétences.

        Args:
            referentiel (Dict): Dictionnaire contenant les familles de compétences et leurs alias.
        """
        self.referentiel = referentiel
        self._build_skill_mappings()
    
    def _build_skill_mappings(self):
        """
        Construit les structures de données internes pour un mapping rapide.

        Crée des dictionnaires pour mapper chaque alias vers sa compétence canonique
        et chaque compétence vers sa famille d'appartenance.
        """
        self.alias_to_skill = {}
        self.skill_to_family = {}
        
        for famille, skills in self.referentiel['familles'].items():
            for skill_key, aliases in skills.items():
                self.skill_to_family[skill_key] = famille
                
                # Mapper tous les alias à la compétence canonique
                for alias in aliases:
                    self.alias_to_skill[alias.lower()] = skill_key
    
    def extract_skills(self, text: str) -> List[str]:
        """
        Extrait les compétences canoniques présentes dans un texte donné.

        Args:
            text (str): Le texte (description de poste) à analyser.

        Returns:
            List[str]: Une liste triée des noms de compétences canoniques trouvées.
        """
        if not text or pd.isna(text):
            return []
        
        text = str(text).lower()
        found_skills = set()
        
        # Recherche de chaque alias dans le référentiel
        for alias, skill_key in self.alias_to_skill.items():
            # Utiliser des limites de mots pour une correspondance plus précise
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text):
                found_skills.add(skill_key)
        
        return sorted(list(found_skills))
    
    def extract_from_offer(self, offer_row: pd.Series) -> Dict[str, Any]:
        """
        Extrait les compétences d'une offre d'emploi complète.

        Combine la description et les compétences brutes pour une analyse exhaustive.

        Args:
            offer_row (pd.Series): Une ligne de DataFrame représentant une offre d'emploi.

        Returns:
            Dict[str, Any]: Un dictionnaire contenant l'ID de l'offre, les compétences extraites,
                leur nombre, les familles associées et la longueur du texte analysé.
        """
        # Combiner la description et les compétences brutes
        combined_text = f"{offer_row.get('description', '')} {offer_row.get('competences_brut', '')}"
        
        # Extraire les compétences
        skills = self.extract_skills(combined_text)
        
        # Mapper vers les familles
        families = set(self.skill_to_family.get(skill) for skill in skills)
        
        return {
            'id_offre': offer_row['id_offre'],
            'competences_extraites': '|'.join(skills),
            'nb_competences': len(skills),
            'familles': '|'.join(sorted([f for f in families if f])),
            'text_length': len(combined_text)
        }


def extract_all_skills(df: pd.DataFrame, referentiel: Dict) -> pd.DataFrame:
    """
    Extrait les compétences pour l'ensemble des offres d'un DataFrame.

    Args:
        df (pd.DataFrame): DataFrame contenant les offres d'emploi.
        referentiel (Dict): Référentiel de compétences à utiliser.

    Returns:
        Tuple[pd.DataFrame, Dict]: Un tuple contenant le DataFrame des compétences extraites
            et un dictionnaire de statistiques sur l'extraction.
    """
    log_stage("SILVER NLP : Extraction des compétences")
    
    extractor = SkillExtractor(referentiel)
    
    results = []
    extraction_stats = {
        'total': len(df),
        'with_skills': 0,
        'without_skills': 0,
        'avg_skills_per_offer': 0
    }
    
    for idx, row in df.iterrows():
        try:
            result = extractor.extract_from_offer(row)
            results.append(result)
            
            if result['nb_competences'] > 0:
                extraction_stats['with_skills'] += 1
            else:
                extraction_stats['without_skills'] += 1
            
            if (idx + 1) % 500 == 0:
                logger.info(f"  Traitement de {idx + 1}/{len(df)} offres...")
        
        except Exception as e:
            logger.warning(f"  Erreur lors de l'extraction des compétences pour l'offre {row.get('id_offre')} : {e}")
    
    df_skills = pd.DataFrame(results)
    
    if len(df_skills) > 0:
        extraction_stats['avg_skills_per_offer'] = (
            df_skills['nb_competences'].sum() / len(df_skills)
        )
    
    logger.info(f"Compétences extraites :")
    logger.info(f"  Offres avec compétences : {extraction_stats['with_skills']}")
    logger.info(f"  Offres sans compétences : {extraction_stats['without_skills']}")
    logger.info(f"  Nb moyen de compétences par offre : {extraction_stats['avg_skills_per_offer']:.1f}")
    
    return df_skills, extraction_stats


def enrich_with_skills(df_clean: pd.DataFrame, df_skills: pd.DataFrame) -> pd.DataFrame:
    """
    Enrichit le DataFrame des offres nettoyées avec les colonnes de compétences extraites.

    Args:
        df_clean (pd.DataFrame): DataFrame des offres nettoyées.
        df_skills (pd.DataFrame): DataFrame des compétences extraites.

    Returns:
        pd.DataFrame: Le DataFrame enrichi.
    """
    log_stage("SILVER NLP : Enrichissement des offres avec les compétences")
    
    df_enriched = df_clean.copy()
    
    # Fusionner les compétences
    df_enriched = df_enriched.merge(
        df_skills[['id_offre', 'competences_extraites', 'nb_competences', 'familles']],
        on='id_offre',
        how='left'
    )
    
    logger.info(f"Enrichissement de {len(df_enriched)} offres avec les résultats d'extraction des compétences")
    
    return df_enriched


def get_frequently_extracted_skills(df_skills: pd.DataFrame, top_n: int = 30) -> Dict[str, int]:
    """
    Identifie les compétences les plus fréquemment extraites.

    Args:
        df_skills (pd.DataFrame): DataFrame des compétences extraites.
        top_n (int): Nombre de compétences principales à retourner. Par défaut 30.

    Returns:
        Dict[str, int]: Un dictionnaire (compétence -> fréquence).
    """
    log_stage("SILVER NLP : Top des compétences extraites")
    
    all_skills = []
    for skills_str in df_skills['competences_extraites']:
        if pd.notna(skills_str) and skills_str:
            skills = skills_str.split('|')
            all_skills.extend(skills)
    
    skill_counts = Counter(all_skills)
    top_skills = dict(skill_counts.most_common(top_n))
    
    logger.info(f"Top {len(top_skills)} compétences extraites :")
    for skill, count in list(top_skills.items())[:10]:
        logger.info(f"  - {skill} : {count} offres")
    
    return top_skills


def run_silver_nlp(paths: DataLakePaths = None):
    """
    Orchestre le pipeline Silver NLP.

    Charge les données SILVER de base, le référentiel, effectue l'extraction de compétences
    et sauvegarde les résultats.

    Args:
        paths (DataLakePaths, optional): Chemins du data lake. Si None, une nouvelle instance est créée.

    Returns:
        Tuple: Un tuple (df_skills, stats, top_skills).

    Raises:
        Exception: En cas d'échec du traitement NLP.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Charger les offres nettoyées depuis Silver
        df_clean = load_parquet(paths.silver_clean_file())
        logger.info(f"Chargement de {len(df_clean)} offres nettoyées depuis SILVER")
        
        # Charger le référentiel
        referentiel = load_referentiel()
        logger.info(f"Chargement du référentiel avec {len(referentiel['familles'])} familles")
        
        # Extraire les compétences
        df_skills, stats = extract_all_skills(df_clean, referentiel)
        
        # Sauvegarder les résultats d'extraction des compétences
        log_stage("SILVER NLP : Sauvegarde de l'extraction des compétences")
        save_parquet(df_skills, paths.silver_skills_file(), compression="snappy")
        logger.info(f" Sauvegarde de l'extraction des compétences dans SILVER")
        
        # Obtenir les compétences principales
        top_skills = get_frequently_extracted_skills(df_skills)
        
        logger.info(f"\n SILVER NLP TERMINÉ : Compétences extraites de {len(df_skills)} offres")
        return df_skills, stats, top_skills
    
    except Exception as e:
        logger.error(f"Le traitement Silver NLP a échoué : {e}")
        raise


if __name__ == "__main__":
    run_silver_nlp()

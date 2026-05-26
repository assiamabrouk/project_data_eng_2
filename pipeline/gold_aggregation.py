"""
AGRÉGATION GOLD
Crée des tables analytiques et des KPIs à partir de la couche Silver.
Sortie : 5 fichiers Parquet avec des informations agrégées.
"""

import logging
import pandas as pd
import numpy as np
import re
from typing import Dict, Any
from collections import Counter

from utils import DataLakePaths, log_stage, load_parquet, save_parquet

logger = logging.getLogger(__name__)


def aggregate_top_competences(df_skills: pd.DataFrame, df_clean: pd.DataFrame, top_n: int = 50) -> pd.DataFrame:
    """
    Crée une table des compétences les plus demandées avec des statistiques associées.

    Calcule la fréquence de chaque compétence, le nombre d'offres liées, et les statistiques
    salariales (moyenne, minimum, maximum) pour les offres mentionnant ces compétences.

    Args:
        df_skills (pd.DataFrame): DataFrame contenant les compétences extraites par offre.
        df_clean (pd.DataFrame): DataFrame contenant les offres d'emploi nettoyées (avec salaires).
        top_n (int): Le nombre de compétences principales à inclure. Par défaut 50.

    Returns:
        pd.DataFrame: Un DataFrame agrégé contenant les statistiques par compétence.
    """
    log_stage("GOLD : Agrégation des compétences principales")
    
    # Extraire toutes les compétences avec leurs fréquences
    all_skills = []
    for skills_str in df_skills['competences_extraites']:
        if pd.notna(skills_str) and skills_str:
            skills = skills_str.split('|')
            all_skills.extend(skills)
    
    skill_counter = Counter(all_skills)
    
    # Créer l'agrégation
    records = []
    for skill, count in skill_counter.most_common(top_n):
        # Trouver les offres avec cette compétence
        offers_with_skill = df_skills[
            df_skills['competences_extraites'].str.contains(f'(?:^|\\|){re.escape(skill)}(?:\\||$)', regex=True, na=False)
        ]['id_offre'].tolist()
        
        # Obtenir les statistiques de salaire pour les offres avec cette compétence
        offers_with_skill_data = df_clean[df_clean['id_offre'].isin(offers_with_skill)]
        
        salaries = offers_with_skill_data[
            (offers_with_skill_data['salaire_min'].notna()) & 
            (offers_with_skill_data['salaire_max'].notna())
        ]
        
        avg_salary = None
        min_salary = None
        max_salary = None
        if len(salaries) > 0:
            avg_salary = salaries[['salaire_min', 'salaire_max']].mean(axis=1).mean()
            min_salary = salaries['salaire_min'].min()
            max_salary = salaries['salaire_max'].max()
        
        records.append({
            'competence': skill,
            'frequency': count,
            'nb_offers': len(offers_with_skill),
            'avg_salary': avg_salary,
            'min_salary': min_salary,
            'max_salary': max_salary,
            'salary_count': len(salaries),
            'rank': len(records) + 1
        })
    
    df_skills_gold = pd.DataFrame(records)
    df_skills_gold = df_skills_gold.sort_values('frequency', ascending=False)
    
    logger.info(f"Top {len(df_skills_gold)} compétences agrégées")
    logger.info(f"  La plus commune : {df_skills_gold.iloc[0]['competence']} ({df_skills_gold.iloc[0]['frequency']} offres)")
    
    return df_skills_gold


def aggregate_salaries_by_profile(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Agrège les salaires par titre de poste ou profil.

    Calcule les statistiques salariales (min, moyenne, médiane, max) et l'expérience moyenne
    requise pour chaque titre de poste normalisé.

    Args:
        df_clean (pd.DataFrame): DataFrame contenant les offres d'emploi nettoyées.

    Returns:
        pd.DataFrame: Un DataFrame contenant les statistiques salariales par profil.
    """
    log_stage("GOLD : Agrégation des salaires par profil")
    
    # Grouper par titre normalisé
    grouped = df_clean[
        (df_clean['salaire_min'].notna()) & 
        (df_clean['salaire_max'].notna())
    ].groupby('titre_poste').agg({
        'salaire_min': ['min', 'mean', 'median', 'max', 'count'],
        'salaire_max': ['min', 'mean', 'median', 'max'],
        'id_offre': 'count'
    }).reset_index()
    
    # Aplatir les noms de colonnes
    grouped.columns = [
        'titre_poste', 'sal_min_min', 'sal_min_mean', 'sal_min_median', 'sal_min_max', 'sal_count',
        'sal_max_min', 'sal_max_mean', 'sal_max_median', 'sal_max_max', 'total_offers'
    ]
    
    # Ajouter le nombre d'expériences attendues
    grouped = grouped.merge(
        df_clean[df_clean['experience_min'].notna()].groupby('titre_poste').agg({
            'experience_min': 'mean'
        }).rename(columns={'experience_min': 'avg_exp_required'}),
        on='titre_poste',
        how='left'
    )
    
    # Trier par fréquence
    grouped = grouped.sort_values('sal_count', ascending=False)
    
    logger.info(f"Agrégation de {len(grouped)} titres de poste par salaire")
    logger.info(f"  Salaire médian des titres : {grouped['sal_min_median'].median():.0f} MAD")
    
    return grouped


def aggregate_offers_by_city(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Agrège les offres d'emploi par ville avec des indicateurs clés.

    Calcule le nombre d'offres, le nombre d'entreprises, le salaire moyen,
    l'expérience moyenne et le taux de télétravail pour chaque ville.

    Args:
        df_clean (pd.DataFrame): DataFrame contenant les offres d'emploi nettoyées.

    Returns:
        pd.DataFrame: Un DataFrame contenant les statistiques par ville.
    """
    log_stage("GOLD : Agrégation des offres par ville")
    
    grouped = df_clean.groupby('ville').agg({
        'id_offre': 'count',
        'entreprise': 'nunique',
        'salaire_min': 'mean',
        'salaire_max': 'mean',
        'experience_min': 'mean',
        'teletravail': lambda x: (x == 'Télétravail total').sum()
    }).reset_index()
    
    grouped.columns = [
        'ville', 'nb_offers', 'nb_companies', 'avg_salary_min', 'avg_salary_max', 
        'avg_experience', 'nb_remote_offers'
    ]
    
    # Calculer le pourcentage de télétravail
    grouped['remote_percentage'] = (grouped['nb_remote_offers'] / grouped['nb_offers'] * 100).round(1)
    
    # Trier par nombre d'offres
    grouped = grouped.sort_values('nb_offers', ascending=False)
    
    logger.info(f"Agrégation de {len(grouped)} villes")
    logger.info(f"  Ville principale : {grouped.iloc[0]['ville']} ({grouped.iloc[0]['nb_offers']} offres)")
    
    return grouped


def aggregate_recruiters(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Identifie et agrège les entreprises les plus actives sur le marché.

    Pour chaque entreprise, calcule le nombre d'offres publiées, les salaires moyens proposés,
    les sources de recrutement utilisées et la période d'activité.

    Args:
        df_clean (pd.DataFrame): DataFrame contenant les offres d'emploi nettoyées.

    Returns:
        pd.DataFrame: Un DataFrame contenant les statistiques par recruteur.
    """
    log_stage("GOLD : Agrégation des entreprises recruteuses")
    
    grouped = df_clean.groupby('entreprise').agg({
        'id_offre': 'count',
        'ville': 'first',
        'salaire_min': 'mean',
        'salaire_max': 'mean',
        'source': lambda x: '|'.join(x.unique()),
        'date_publication': ['min', 'max']
    }).reset_index()
    
    # Aplatir les colonnes
    grouped.columns = [
        'entreprise', 'nb_offers', 'ville', 'avg_salary_min', 'avg_salary_max',
        'sources', 'first_offer', 'last_offer'
    ]
    
    # Trier par activité
    grouped = grouped.sort_values('nb_offers', ascending=False)
    
    logger.info(f"Agrégation de {len(grouped)} entreprises")
    logger.info(f"  Recruteur principal : {grouped.iloc[0]['entreprise']} ({grouped.iloc[0]['nb_offers']} offres)")
    
    return grouped


def aggregate_monthly_trends(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Analyse et agrège les tendances mensuelles du marché de l'emploi.

    Suit l'évolution du nombre de nouvelles offres, du nombre d'entreprises actives,
    du salaire moyen et identifie la source de données dominante pour chaque mois.

    Args:
        df_clean (pd.DataFrame): DataFrame contenant les offres d'emploi nettoyées.

    Returns:
        pd.DataFrame: Un DataFrame contenant l'évolution mensuelle des indicateurs du marché.
    """
    log_stage("GOLD : Agrégation des tendances mensuelles")
    
    # Extraire année_mois de date_publication
    df_clean['year_month'] = pd.to_datetime(df_clean['date_publication']).dt.to_period('M')
    
    grouped = df_clean.groupby('year_month').agg({
        'id_offre': 'count',
        'entreprise': 'nunique',
        'salaire_min': 'mean',
        'experience_min': 'mean',
        'source': lambda x: x.value_counts().index[0] if len(x) > 0 else None
    }).reset_index()
    
    grouped.columns = [
        'year_month', 'nb_new_offers', 'nb_companies', 'avg_salary', 'avg_experience', 'dominant_source'
    ]
    
    # Convertir la période en chaîne de caractères pour le stockage
    grouped['year_month'] = grouped['year_month'].astype(str)
    
    # Calculer l'évolution mensuelle
    grouped['offers_mom_change'] = grouped['nb_new_offers'].pct_change() * 100
    
    logger.info(f"Agrégation de {len(grouped)} mois")
    logger.info(f"  Plage de dates : {grouped['year_month'].min()} à {grouped['year_month'].max()}")
    
    return grouped


def save_gold_tables(
    df_skills: pd.DataFrame,
    df_salaries: pd.DataFrame,
    df_cities: pd.DataFrame,
    df_recruiters: pd.DataFrame,
    df_trends: pd.DataFrame,
    paths: DataLakePaths
) -> None:
    """
    Sauvegarde toutes les tables agrégées dans la couche GOLD au format Parquet.

    Args:
        df_skills (pd.DataFrame): Table des compétences principales.
        df_salaries (pd.DataFrame): Table des salaires par profil.
        df_cities (pd.DataFrame): Table des offres par ville.
        df_recruiters (pd.DataFrame): Table des entreprises recruteuses.
        df_trends (pd.DataFrame): Table des tendances mensuelles.
        paths (DataLakePaths): Objet contenant les chemins structurés du data lake.
    """
    log_stage("GOLD : Sauvegarde des agrégations")
    
    tables = [
        ('top_competences', df_skills, paths.gold_skills_file()),
        ('salaires_par_profil', df_salaries, paths.gold_salaries_file()),
        ('offres_par_ville', df_cities, paths.gold_cities_file()),
        ('entreprises_recruteurs', df_recruiters, paths.gold_recruiters_file()),
        ('tendances_mensuelles', df_trends, paths.gold_trends_file()),
    ]
    
    for name, df, filepath in tables:
        save_parquet(df, filepath, compression="snappy")
        logger.info(f"  {name} : {len(df)} lignes")


def get_gold_summary(
    df_skills: pd.DataFrame,
    df_salaries: pd.DataFrame,
    df_cities: pd.DataFrame,
    df_recruiters: pd.DataFrame,
    df_trends: pd.DataFrame
) -> Dict[str, Any]:
    """
    Génère un résumé statistique global de la couche GOLD pour le rapport.

    Args:
        df_skills (pd.DataFrame): Table des compétences.
        df_salaries (pd.DataFrame): Table des salaires.
        df_cities (pd.DataFrame): Table des villes.
        df_recruiters (pd.DataFrame): Table des recruteurs.
        df_trends (pd.DataFrame): Table des tendances.

    Returns:
        Dict[str, Any]: Un dictionnaire contenant les indicateurs clés (KPIs) de la couche GOLD.
    """
    log_stage("GOLD : Statistiques de résumé")
    
    summary = {
        'top_skills': df_skills.head(10)[['competence', 'frequency']].to_dict('records'),
        'top_salaries': df_salaries.head(5)[['titre_poste', 'sal_min_median', 'sal_count']].to_dict('records'),
        'top_cities': df_cities.head(5)[['ville', 'nb_offers', 'avg_salary_min']].to_dict('records'),
        'top_recruiters': df_recruiters.head(5)[['entreprise', 'nb_offers', 'ville']].to_dict('records'),
        'total_unique_skills': len(df_skills),
        'total_profiles': len(df_salaries),
        'total_cities': len(df_cities),
        'total_recruiters': len(df_recruiters),
        'period_months': len(df_trends)
    }
    
    logger.info(f"Résumé :")
    logger.info(f"  - Compétences clés sur le marché : {', '.join([s['competence'] for s in summary['top_skills'][:3]])}")
    logger.info(f"  - Profils d'emploi uniques : {summary['total_profiles']}")
    logger.info(f"  - Villes actives : {summary['total_cities']}")
    logger.info(f"  - Recruteur principal : {summary['top_recruiters'][0]['entreprise']}")
    
    return summary


def run_gold_aggregation(paths: DataLakePaths = None):
    """
    Orchestre le pipeline complet d'agrégation vers la couche GOLD.

    Charge les données SILVER, exécute les différentes agrégations analytiques,
    sauvegarde les résultats et génère un résumé final.

    Args:
        paths (DataLakePaths, optional): Chemins du data lake. Si None, une nouvelle instance est créée.

    Returns:
        Dict[str, Any]: Le résumé statistique de la couche GOLD.

    Raises:
        Exception: En cas d'échec de l'une des étapes de l'agrégation.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Charger les données Silver
        df_clean = load_parquet(paths.silver_clean_file())
        df_skills = load_parquet(paths.silver_skills_file())
        
        logger.info(f"Chargement de {len(df_clean)} offres nettoyées et {len(df_skills)} extractions de compétences")
        
        # Créer les agrégations
        df_top_skills = aggregate_top_competences(df_skills, df_clean, top_n=50)
        df_salaries = aggregate_salaries_by_profile(df_clean)
        df_cities = aggregate_offers_by_city(df_clean)
        df_recruiters = aggregate_recruiters(df_clean)
        df_trends = aggregate_monthly_trends(df_clean)
        
        # Sauvegarder dans GOLD
        save_gold_tables(df_top_skills, df_salaries, df_cities, df_recruiters, df_trends, paths)
        
        # Générer le résumé
        summary = get_gold_summary(df_top_skills, df_salaries, df_cities, df_recruiters, df_trends)
        
        logger.info(f"\n AGRÉGATION GOLD TERMINÉE : 5 tables analytiques créées")
        return summary
    
    except Exception as e:
        logger.error(f"L'agrégation Gold a échoué : {e}")
        raise


if __name__ == "__main__":
    import re  # Nécessaire pour aggregate_top_competences
    run_gold_aggregation()

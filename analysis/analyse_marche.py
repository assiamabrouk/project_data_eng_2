"""
ANALYSE DU MARCHÉ
Requêtes analytiques basées sur DuckDB sur les données de la couche GOLD.
Fournit des informations, des rapports et de l'intelligence économique.
"""

import logging
import duckdb
from pathlib import Path
from typing import List, Dict, Any
import pandas as pd

from pipeline.utils import DataLakePaths, log_stage

logger = logging.getLogger(__name__)


class MarketAnalysis:
    """Moteur d'analyse basé sur DuckDB pour le data lake."""
    
    def __init__(self, paths: DataLakePaths = None):
        self.paths = paths or DataLakePaths()
        self.conn = duckdb.connect(':memory:')
        self._load_tables()
    
    def _load_tables(self) -> None:
        """Charge les tables de la couche GOLD dans DuckDB."""
        log_stage("ANALYSE : Chargement des tables GOLD dans DuckDB")
        
        tables = {
            'top_competences': self.paths.gold_skills_file(),
            'salaires_par_profil': self.paths.gold_salaries_file(),
            'offres_par_ville': self.paths.gold_cities_file(),
            'entreprises_recruteurs': self.paths.gold_recruiters_file(),
            'tendances_mensuelles': self.paths.gold_trends_file(),
        }
        
        for table_name, filepath in tables.items():
            try:
                df = pd.read_parquet(filepath)
                self.conn.register(table_name, df)
                logger.info(f"  Chargement de {table_name} : {len(df)} lignes")
            except FileNotFoundError:
                logger.warning(f"  Table non trouvée : {filepath}")
    
    def query(self, sql: str, description: str = "") -> pd.DataFrame:
        """Exécute une requête DuckDB et retourne les résultats."""
        try:
            result = self.conn.execute(sql).fetchdf()
            if description:
                logger.info(f" {description} : {len(result)} résultats")
            return result
        except Exception as e:
            logger.error(f"La requête a échoué : {e}")
            logger.error(f"SQL : {sql}")
            raise
    
    # ========== ANALYSE DES COMPÉTENCES ==========
    
    def top_skills_by_demand(self, limit: int = 20) -> pd.DataFrame:
        """Top des compétences les plus demandées."""
        sql = f"""
            SELECT 
                competence,
                frequency as demand_count,
                nb_offers,
                ROUND(avg_salary, 0) as avg_salary_mad,
                rank
            FROM top_competences
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} des compétences les plus demandées")
    
    def skills_salary_premium(self) -> pd.DataFrame:
        """Compétences avec les primes salariales les plus élevées."""
        sql = """
            SELECT 
                competence,
                ROUND(avg_salary, 0) as avg_salary_mad,
                frequency,
                ROUND(avg_salary / 
                    (SELECT AVG(avg_salary) FROM top_competences WHERE avg_salary IS NOT NULL), 2) 
                    as salary_premium_ratio
            FROM top_competences
            WHERE avg_salary IS NOT NULL AND frequency > 10
            ORDER BY avg_salary DESC
            LIMIT 20
        """
        return self.query(sql, "Top 20 des compétences à haut salaire")
    
    # ========== ANALYSE DES SALAIRES ==========
    
    def salary_by_profile(self, limit: int = 20) -> pd.DataFrame:
        """Profils de poste les mieux rémunérés."""
        sql = f"""
            SELECT 
                titre_poste,
                ROUND(sal_min_median, 0) as median_salary_mad,
                ROUND(sal_min_mean, 0) as avg_salary_mad,
                sal_count as salary_samples,
                ROUND(avg_exp_required, 1) as avg_exp_years,
                total_offers
            FROM salaires_par_profil
            WHERE sal_count >= 3
            ORDER BY sal_min_median DESC
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} des profils par salaire")
    
    def salary_range_analysis(self) -> pd.DataFrame:
        """Résumé statistique des salaires par profil."""
        sql = """
            SELECT 
                'Analyse de la plage salariale' as metric,
                ROUND(MIN(sal_min_median), 0) as min_median_salary,
                ROUND(AVG(sal_min_median), 0) as avg_median_salary,
                ROUND(MAX(sal_min_median), 0) as max_median_salary,
                ROUND(STDDEV_POP(sal_min_median), 0) as stddev_salary,
                COUNT(*) as total_profiles
            FROM salaires_par_profil
            WHERE sal_count >= 3 AND sal_min_median IS NOT NULL
        """
        return self.query(sql, "Statistiques salariales")
    
    # ========== ANALYSE GÉOGRAPHIQUE ==========
    
    def offers_by_city(self) -> pd.DataFrame:
        """Marché de l'emploi par ville."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_companies,
                ROUND(avg_salary_min, 0) as avg_salary_min_mad,
                ROUND(avg_salary_max, 0) as avg_salary_max_mad,
                ROUND(remote_percentage, 1) as remote_percentage,
                ROUND(avg_salary_min / 
                    (SELECT AVG(avg_salary_min) FROM offres_par_ville WHERE avg_salary_min IS NOT NULL), 2) 
                    as salary_index
            FROM offres_par_ville
            ORDER BY nb_offers DESC
        """
        return self.query(sql, f"Marché par ville")
    
    def remote_vs_onsite(self) -> pd.DataFrame:
        """Prévalence du télétravail."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_remote_offers,
                ROUND(remote_percentage, 1) as remote_percentage,
                ROUND(100 - remote_percentage, 1) as onsite_percentage
            FROM offres_par_ville
            WHERE nb_offers > 0
            ORDER BY remote_percentage DESC
        """
        return self.query(sql, "Prévalence du télétravail par ville")
    
    # ========== ANALYSE DES RECRUTEURS ==========
    
    def top_recruiters(self, limit: int = 30) -> pd.DataFrame:
        """Entreprises recruteuses les plus actives."""
        sql = f"""
            SELECT 
                entreprise,
                nb_offers,
                ville,
                ROUND(avg_salary_min, 0) as avg_salary_min_mad,
                ROUND(avg_salary_max, 0) as avg_salary_max_mad,
                sources
            FROM entreprises_recruteurs
            ORDER BY nb_offers DESC
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} des entreprises recruteuses")
    
    def recruiter_concentration(self) -> pd.DataFrame:
        """Métriques de concentration du marché."""
        sql = """
            WITH recruiter_stats AS (
                SELECT 
                    COUNT(*) as total_recruiters,
                    SUM(nb_offers) as total_offers,
                    ROUND(AVG(nb_offers), 2) as avg_offers,
                    ROUND(SUM(CASE WHEN nb_offers >= 10 THEN nb_offers ELSE 0 END) * 100.0 / SUM(nb_offers), 1) as pct_by_top10
                FROM entreprises_recruteurs
            )
            SELECT 
                total_recruiters,
                total_offers,
                avg_offers,
                pct_by_top10 as pct_offers_from_top10
            FROM recruiter_stats
        """
        return self.query(sql, "Analyse de la concentration du marché")
    
    # ========== ANALYSE DES TENDANCES ==========
    
    def market_evolution(self) -> pd.DataFrame:
        """Tendances mensuelles du marché."""
        sql = """
            SELECT 
                year_month,
                nb_new_offers,
                nb_companies,
                ROUND(avg_salary, 0) as avg_salary_mad,
                ROUND(offers_mom_change, 1) as mom_percentage_change,
                dominant_source
            FROM tendances_mensuelles
            ORDER BY year_month
        """
        return self.query(sql, "Évolution du marché au fil du temps")
    
    def growth_metrics(self) -> pd.DataFrame:
        """Croissance globale du marché."""
        sql = """
            WITH first_month AS (
                SELECT nb_new_offers as first_month_offers 
                FROM tendances_mensuelles 
                ORDER BY year_month 
                LIMIT 1
            ),
            last_month AS (
                SELECT nb_new_offers as last_month_offers 
                FROM tendances_mensuelles 
                ORDER BY year_month DESC 
                LIMIT 1
            )
            SELECT 
                (SELECT COUNT(*) FROM tendances_mensuelles) as total_months,
                (SELECT SUM(nb_new_offers) FROM tendances_mensuelles) as total_offers,
                (SELECT AVG(nb_new_offers) FROM tendances_mensuelles) as avg_monthly_offers,
                (SELECT first_month_offers FROM first_month) as first_month_offers,
                (SELECT last_month_offers FROM last_month) as last_month_offers,
                ROUND(
                    ((SELECT last_month_offers FROM last_month) - 
                     (SELECT first_month_offers FROM first_month)) * 100.0 / 
                    (SELECT first_month_offers FROM first_month), 
                    1
                ) as overall_growth_percentage
        """
        return self.query(sql, "Croissance globale du marché")
    
    # ========== INFORMATIONS COMPOSITES ==========
    
    def market_demand_supply_mismatch(self) -> pd.DataFrame:
        """Identifie les compétences avec une forte demande mais une faible offre."""
        sql = """
            SELECT 
                competence,
                frequency as demand,
                ROUND(avg_salary, 0) as avg_salary_mad,
                CASE 
                    WHEN frequency > 100 THEN 'Demande très forte'
                    WHEN frequency > 50 THEN 'Demande forte'
                    WHEN frequency > 20 THEN 'Demande moyenne'
                    ELSE 'Demande faible'
                END as demand_category,
                CASE 
                    WHEN avg_salary > 20000 THEN 'Haute valeur'
                    WHEN avg_salary > 15000 THEN 'Valeur moyenne'
                    ELSE 'Valeur plus faible'
                END as value_category
            FROM top_competences
            WHERE frequency > 10 AND avg_salary IS NOT NULL
            ORDER BY (frequency * COALESCE(avg_salary, 15000)) DESC
            LIMIT 30
        """
        return self.query(sql, "Compétences de grande valeur et forte demande")
    
    def city_skill_profiles(self) -> pd.DataFrame:
        """Composition des compétences par ville (à partir de offres_par_ville)."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_companies,
                ROUND(avg_salary_min, 0) as avg_salary_mad,
                CASE 
                    WHEN nb_offers > 500 THEN 'Pôle majeur'
                    WHEN nb_offers > 100 THEN 'Pôle en croissance'
                    ELSE 'Émergent'
                END as city_category
            FROM offres_par_ville
            ORDER BY nb_offers DESC
        """
        return self.query(sql, "Classification du marché par ville")
    
    # ========== REPORTING ==========
    
    def generate_report(self) -> Dict[str, Any]:
        """Génère un rapport de marché complet."""
        log_stage("ANALYSE : Génération du rapport complet")
        
        report = {
            'timestamp': pd.Timestamp.now().isoformat(),
            'top_skills': self.top_skills_by_demand(20),
            'high_salary_skills': self.skills_salary_premium(),
            'top_profiles': self.salary_by_profile(20),
            'salary_stats': self.salary_range_analysis(),
            'cities': self.offers_by_city(),
            'remote_work': self.remote_vs_onsite(),
            'top_recruiters': self.top_recruiters(30),
            'market_concentration': self.recruiter_concentration(),
            'evolution': self.market_evolution(),
            'growth': self.growth_metrics(),
            'high_value_skills': self.market_demand_supply_mismatch(),
            'city_profiles': self.city_skill_profiles(),
        }
        
        logger.info(f"Rapport généré avec {len(report)} sections")
        return report
    
    def export_report_to_files(self, report: Dict[str, Any], output_dir: str = "reports") -> None:
        """Exporte les sections du rapport vers des fichiers CSV."""
        log_stage("ANALYSE : Exportation du rapport")
        
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        
        for section_name, data in report.items():
            if isinstance(data, pd.DataFrame):
                filepath = output_path / f"{section_name}.csv"
                data.to_csv(filepath, index=False, encoding='utf-8')
                logger.info(f"  Exportation de {section_name} : {filepath}")


def run_market_analysis(generate_report: bool = True) -> Dict[str, Any]:
    """
    Point d'entrée principal pour l'analyse du marché.
    """
    try:
        paths = DataLakePaths()
        engine = MarketAnalysis(paths)
        
        if generate_report:
            report = engine.generate_report()
            engine.export_report_to_files(report)
            logger.info(f"\n ANALYSE DU MARCHÉ TERMINÉE : Rapport généré dans le dossier 'reports/'")
            return report
        else:
            logger.info(" Moteur d'analyse initialisé")
            return {'engine': engine}
    
    except Exception as e:
        logger.error(f"L'analyse du marché a échoué : {e}")
        raise


if __name__ == "__main__":
    run_market_analysis()

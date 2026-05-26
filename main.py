"""
MEXORA DATA LAKE - ORCHESTRATEUR
Pipeline automatisé pour le traitement des données d'offres d'emploi IT au Maroc.
Couches : Bronze (Brut) -> Silver (Nettoyé) -> Gold (Agrégé)
"""

import sys
import logging
import argparse
from pathlib import Path
from datetime import datetime
from contextlib import contextmanager
from typing import Callable, Dict, Any, List, Optional

# Injecter les modules du pipeline dans le chemin de recherche
sys.path.append(str(Path(__file__).resolve().parent / 'pipeline'))

from pipeline.utils import DataLakePaths, log_stage
from pipeline.bronze_ingestion import run_bronze_ingestion
from pipeline.silver_transform import run_silver_transformation
from pipeline.silver_nlp import run_silver_nlp
from pipeline.gold_aggregation import run_gold_aggregation
from analysis.analyse_marche import run_market_analysis

# Configuration du logging avec un format personnalisé
def _init_logger(name: str) -> logging.Logger:
    fmt = "%(levelname)s | %(name)s | %(message)s"
    logging.basicConfig(level=logging.INFO, format=fmt)
    return logging.getLogger(name)

_log = _init_logger("MoteurMexora")

class DataLakePipeline:
    """
    Orchestrateur central pour l'écosystème Mexora Data Lake.
    Gère l'état et le flux d'exécution des transformations de données.
    """
    
    def __init__(self, source_file: str = "data/raw_sources/offres_emploi_it_maroc.json"):
        self.source_file = source_file
        self._meta = {
            'init_at': datetime.now(),
            'steps': {}
        }
    
    def print_header(self) -> None:
        """Afficher la bannière d'initialisation du système."""
        banner = [
            "#" * 60,
            "# " + "PLATEFORME DE DONNÉES MEXORA".center(56) + " #",
            "# " + "Orchestrateur V2.0 - Cycle Complet".center(56) + " #",
            "#" * 60
        ]
        print("\n\033[94m" + "\n".join(banner) + "\033[0m\n")
        _log.info("Système prêt. Démarrage des modules du pipeline...")

    def print_footer(self) -> None:
        """Afficher le rapport de résumé d'exécution."""
        elapsed = (datetime.now() - self._meta['init_at']).total_seconds()
        
        print("\n\033[92m" + "═" * 60)
        print(" " * 15 + "EXÉCUTION DU PIPELINE TERMINÉE")
        print("═" * 60 + "\033[0m")
        
        print(f" Temps d'exécution total : {elapsed:.2f}s")
        print("\n Résumé du processus :")
        
        for name, data in self._meta['steps'].items():
            status = "SUCCÈS" if data.get('ok') else "ÉCHEC"
            color = "\033[92m" if data.get('ok') else "\033[91m"
            print(f" [{color}{status}\033[0m] {name:<30} {data.get('ts', '')}")
            
        print(f"\n Artefacts : \033[36m{Path('analysis/reports/').absolute()}\033[0m\n")

    @contextmanager
    def _stage_context(self, name: str):
        """Gestionnaire de contexte pour envelopper l'exécution d'une étape avec logging et métriques."""
        print(f"\n\033[1m>>> INITIALISATION : {name}\033[0m")
        print("-" * 60)
        try:
            yield
            self._meta['steps'][name] = {'ok': True, 'ts': datetime.now().strftime("%H:%M:%S")}
            _log.info(f"Étape '{name}' finalisée avec succès.")
        except Exception as err:
            self._meta['steps'][name] = {'ok': False, 'ts': datetime.now().strftime("%H:%M:%S")}
            _log.error(f"L'étape '{name}' a rencontré une erreur critique : {err}")
            raise
        finally:
            print("-" * 60)

    def run_stage(self, stage_name: str, stage_func: Callable, *args, **kwargs) -> Any:
        """Exécuter une unité du pipeline dans le contexte de suivi."""
        with self._stage_context(stage_name):
            return stage_func(*args, **kwargs)

    def run_full_pipeline(self, skip_gold: bool = False, skip_analysis: bool = False) -> None:
        """Déclenche le flux de données de bout en bout."""
        self.print_header()
        
        try:
            # Cartographie des étapes pour l'exécution dynamique
            pipeline_manifest = [
                ("Ingestion Bronze", run_bronze_ingestion, (self.source_file,), {}),
                ("Transformation Silver", run_silver_transformation, (), {}),
                ("NLP Silver (Extraction de compétences)", run_silver_nlp, (), {}),
            ]
            
            # Exécuter les étapes de base
            outputs = []
            for name, func, args, kwargs in pipeline_manifest:
                print(f"\n[COUCHE] {name.split()[0].upper()}")
                res = self.run_stage(name, func, *args, **kwargs)
                outputs.append(res)
            
            # Extraire les sorties spécifiques si nécessaire pour l'aval
            
            if not skip_gold:
                print("\n[COUCHE] GOLD")
                self.run_stage("Agrégation Gold", run_gold_aggregation)
            
            if not skip_analysis:
                print("\n[COUCHE] ANALYSE")
                self.run_stage("Analyse du Marché & Reporting", run_market_analysis, generate_report=True)
                
            self.print_footer()
            _log.info("Traitement par lots terminé.")
            
        except Exception as fatal:
            print("\n\033[91m" + "!" * 60)
            print(" PIPELINE INTERROMPU ".center(60, "!"))
            print("!" * 60 + "\033[0m")
            _log.critical(f"Échec fatal du pipeline : {fatal}")
            raise

    def run_bronze_only(self) -> None:
        """Isoler le traitement de la couche Bronze."""
        self.print_header()
        try:
            self.run_stage("Ingestion Bronze", run_bronze_ingestion, self.source_file)
            print("\n>> Segment d'ingestion Bronze terminé.")
        except Exception:
            raise

    def run_silver_only(self) -> None:
        """Exécuter les couches de Bronze à Silver."""
        self.print_header()
        try:
            # Séquence fonctionnelle
            sequence = [
                ("Ingestion Bronze", run_bronze_ingestion, (self.source_file,)),
                ("Transformation Silver", run_silver_transformation, ()),
                ("NLP Silver", run_silver_nlp, ())
            ]
            for name, func, args in sequence:
                self.run_stage(name, func, *args)
            print("\n>> Segment de la couche Silver terminé.")
        except Exception:
            raise

def main() -> None:
    """Gestionnaire CLI pour l'orchestrateur."""
    p = argparse.ArgumentParser(description='Centre de commande Mexora Data Lake')
    
    p.add_argument('--mode', choices=['full', 'bronze', 'silver', 'gold', 'analysis'], default='full')
    p.add_argument('--source', default='data/offres_emploi_it_maroc.json')
    p.add_argument('--skip-gold', action='store_true')
    p.add_argument('--skip-analysis', action='store_true')
    
    a = p.parse_args()
    engine = DataLakePipeline(source_file=a.source)
    
    # Répartiteur d'actions
    dispatch = {
        'full': lambda: engine.run_full_pipeline(skip_gold=a.skip_gold, skip_analysis=a.skip_analysis),
        'bronze': engine.run_bronze_only,
        'silver': engine.run_silver_only,
        'gold': lambda: engine.run_stage("Agrégation Gold", run_gold_aggregation),
        'analysis': lambda: engine.run_stage("Analyse du Marché", run_market_analysis, generate_report=True)
    }
    
    if a.mode == 'gold' and not Path(a.source).exists():
        _log.warning("Mode Gold déclenché mais la source pourrait manquer pour les prérequis.")
        
    action = dispatch.get(a.mode)
    if action:
        action()

if __name__ == "__main__":
    main()

import yaml
from pyspark.sql.functions import col, when, lit
import src.registry as reg

# Imports pour déclencher les @register
import src.lib_std, src.lib_check, src.lib_remed , src.lib_ingest

class PipelineEngine:
    def __init__(self, std_path, check_path, remed_path,io_path, ingest_path):
        self.std_config = self._load_yaml(std_path)
        self.check_config = self._load_yaml(check_path)
        self.remed_config = self._load_yaml(remed_path)
        self.io_config = self._load_yaml(io_path)
        self.ingest_config = self._load_yaml(ingest_path)

    def _load_yaml(self, path):
        with open(path, 'r') as f:
            return yaml.safe_load(f)
    
    # --- INGESTION ---
    
    def ingest_source(self, source_key):
        # 1. On récupère la config
        conf = self.ingest_config["SOURCES"].get(source_key)
        if not conf:
            raise ValueError(f"Source '{source_key}' non définie dans ingest.yaml")

        # 2. On récupère la fonction Python associée
        func_name = conf["func"]
        path = conf["path"]
        
        # Note : On peut toujours passer des params depuis le YAML si on veut
        # garder un peu de flexibilité (ex: changer une année), sinon {}
        params = conf.get("params", {}) 

        ingest_func = reg.get_func(func_name)

        # 3. On exécute
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
        
        return ingest_func(spark, path, params)
    
    # --- STANDARDISATION ---
    def apply_std(self, df, partner_key):
        rules = self.std_config.get(partner_key, [])
        current_df = df
        final_cols = []
        for r in rules:
            func = reg.get_func(r["func"])
            current_df = func(current_df, r["target"], r["input"], r.get("params", {}))
            final_cols.append(r["target"])
        return current_df.withColumn("_tech_src", lit(partner_key)).select(*final_cols, "_tech_src")

    # --- CHECKS (Appliqué 3 fois : v1, v2, final) ---
    def compute_checks(self, df, suffix):
        """
        Lit checks.yaml et applique les contrôles sur TOUTES les colonnes définies.
        Crée les colonnes _dq_{col}_{suffix} (OK/KO).
        """
        current_df = df
        
        for col_name, rules in self.check_config["COLUMNS"].items():
            check_func = reg.get_func(rules["func"])
            dq_col = f"_dq_{col_name}_{suffix}"
            
            # Application du Check (True/False)
            is_valid = check_func(col_name, rules.get("params", {}))
            
            # Transformation en Status (OK/KO)
            current_df = current_df.withColumn(dq_col, when(is_valid, "OK").otherwise("KO"))
            
        return current_df

    # --- REMEDIATION (Phase 1 ou 2) ---
    def apply_fixes(self, df, check_suffix, phase_num):
        """
        Lit remediation.yaml.
        Si la colonne a une règle pour cette phase ET que le check précédent (check_suffix) est KO,
        alors on applique la correction.
        """
        current_df = df
        remed_key = f"remed_{phase_num}"
        remed_p_key = f"remed_{phase_num}_params"
        
        for col_name, rules in self.remed_config["COLUMNS"].items():
            # On vérifie si une remédiation existe pour cette colonne et cette phase
            remed_name = rules.get(remed_key)
            
            # On récupère le résultat du check précédent (ex: _dq_email_v1)
            dq_col = f"_dq_{col_name}_{check_suffix}"
            
            if remed_name:
                remed_func = reg.get_func(remed_name)
                fixed_expr = remed_func(col_name, rules.get(remed_p_key, {}))
                
                # LOGIQUE : SI Check précédent == KO ALORS Corrigé SINON Original
                current_df = current_df.withColumn(col_name,
                    when(col(dq_col) == "KO", fixed_expr).otherwise(col(col_name))
                )
                
        return current_df

    # --- FILTRE FINAL (Quarantaine) ---
    def get_final_filter_condition(self, check_suffix):
        """
        Vérifie que TOUS les checks de la version 'check_suffix' sont OK.
        Retourne une expression booléenne globale.
        """
        from functools import reduce
        
        conditions = []
        for col_name in self.check_config["COLUMNS"].keys():
            # On regarde la colonne _dq_{col}_{check_suffix} calculée précédemment
            dq_col = f"_dq_{col_name}_{check_suffix}"
            conditions.append(col(dq_col) == "OK")
            
        # Combine avec AND (Tous doivent être OK)
        if not conditions: return lit(True)
        return reduce(lambda a, b: a & b, conditions)
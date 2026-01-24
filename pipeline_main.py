import dlt
import sys, os

# 1. Définition du chemin racine absolu
root_path = "/Workspace/Users/nassim.bellache@openvalue.fr/Delta-Live-tables-training"

# 2. Ajout au path système (CRUCIAL pour que Python trouve le dossier 'src' qui est sur le disque)
if root_path not in sys.path:
    sys.path.append(root_path)


from src.engine import PipelineEngine

# Init Engine avec les 3 fichiers
ENGINE = PipelineEngine(
    std_path=root_path + "/config/std.yaml",
    check_path=root_path + "/config/checks.yaml", 
    remed_path=root_path + "/config/remediation.yaml"
)

# =============================================================================
# 1. BRONZE & STD
# =============================================================================
@dlt.table(name="bronze_a")
def get_bronze_a():
    return spark.createDataFrame([
        {"Raw_ID": "ID-100-FR", "Contact_Mail": "  TOTO@GMAIL.COM  ", "Date_Naissance": "01/01/1990", "Mnt_Risque": "-500"},
        {"Raw_ID": "ERR-ID",    "Contact_Mail": "bad_email",        "Date_Naissance": "01/01/1800", "Mnt_Risque": "100"}
    ])

@dlt.table(name="std_a")
def get_std_a():
    return ENGINE.apply_std(dlt.read("bronze_a"), "PARTNER_A")

@dlt.table(name="bronze_b")
def get_bronze_b():
    return spark.createDataFrame([
        {"ClientID": "200", "Email_Addr": "ok@b.com", "Age_Client": "30", "Risk_Value": "20"}
    ])

@dlt.table(name="std_b")
def get_std_b():
    return ENGINE.apply_std(dlt.read("bronze_b"), "PARTNER_B")

# =============================================================================
# 2. PIVOT
# =============================================================================
@dlt.table(name="table_pivot")
def get_pivot():
    return dlt.read("std_a").unionByName(dlt.read("std_b"), allowMissingColumns=True)

# =============================================================================
# 3. PHASE 1 : CHECK INITIAL & REMEDIATION SOFT
# =============================================================================

@dlt.table(name="check_v1", comment="Contrôle Initial (Post-Std)")
def run_check_v1():
    df = dlt.read("table_pivot")
    # Applique checks.yaml -> Crée _dq_..._v1
    return ENGINE.compute_checks(df, suffix="v1")

@dlt.table(name="remed_v1", comment="Application Corrections Phase 1")
def run_remed_v1():
    df = dlt.read("check_v1")
    # Applique remediation.yaml (remed_1) si _dq_..._v1 est KO
    return ENGINE.apply_fixes(df, check_suffix="v1", phase_num=1)

# =============================================================================
# 4. PHASE 2 : CHECK INTERMEDIAIRE & REMEDIATION HARD
# =============================================================================

@dlt.table(name="check_v2", comment="Contrôle Intermédiaire (Post-Remed 1)")
def run_check_v2():
    df = dlt.read("remed_v1")
    # Applique checks.yaml -> Crée _dq_..._v2
    # Cela permet de voir si la Remed 1 a suffi
    return ENGINE.compute_checks(df, suffix="v2")

@dlt.table(name="remed_v2", comment="Application Corrections Phase 2 (Fallback)")
def run_remed_v2():
    df = dlt.read("check_v2")
    # Applique remediation.yaml (remed_2) si _dq_..._v2 est KO
    return ENGINE.apply_fixes(df, check_suffix="v2", phase_num=2)

# =============================================================================
# 5. PHASE FINALE : CHECK FINAL & ROUTAGE
# =============================================================================

@dlt.table(name="check_final", comment="Contrôle Final (Post-Remed 2)")
def run_check_final():
    df = dlt.read("remed_v2")
    # Applique checks.yaml une dernière fois -> Crée _dq_..._final
    # C'est ce résultat qui décide de la quarantaine
    return ENGINE.compute_checks(df, suffix="final")

@dlt.table(name="silver_clean")
def get_silver():
    df = dlt.read("check_final")
    # On filtre : Tout doit être OK dans la version 'final'
    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    return df.filter(condition)

@dlt.table(name="quarantaine")
def get_quarantine():
    df = dlt.read("check_final")
    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    # Inverse (~)
    return df.filter(~condition)
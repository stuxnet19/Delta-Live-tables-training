import dlt
import sys, os

# 1. Récupération de la conf depuis DLT Settings
root_path - ""
try:
    root_path = spark.conf.get("my_project.root_path")

# 2. Ajout au path système
if root_path not in sys.path:
    sys.path.append(root_path)

from src.engine import PipelineEngine

# Init Engine
ENGINE = PipelineEngine(
    std_path=root_path + "/config/std.yaml",
    check_path=root_path + "/config/checks.yaml", 
    remed_path=root_path + "/config/remediation.yaml"
    io_path = root_path + "/config/io.yaml",
)

# =============================================================================
# 1. BRONZE & STD
# =============================================================================

@dlt.table(name=IO["BRONZE"]["PARTNER_A"]["TABLE"])
def get_bronze_a():
    return spark.createDataFrame([
        {"Raw_ID": "ID-100-FR", "Contact_Mail": "  TOTO@GMAIL.COM  ", "Date_Naissance": "01/01/1990", "Mnt_Risque": "-500"},
        {"Raw_ID": "ERR-ID",    "Contact_Mail": "bad_email",        "Date_Naissance": "01/01/1800", "Mnt_Risque": "100"}
    ])

@dlt.table(name=IO["SILVER_PREP"]["STD_A"]["TABLE"])
def get_std_a():
    return ENGINE.apply_std(dlt.read("bronze_a"), "PARTNER_A")

@dlt.table(name=IO["BRONZE"]["PARTNER_B"]["TABLE"])
def get_bronze_b():
    return spark.createDataFrame([
        {"ClientID": "200", "Email_Addr": "ok@b.com", "Age_Client": "30", "Risk_Value": "20"}
    ])

@dlt.table(name=IO["SILVER_PREP"]["STD_B"]["TABLE"])
def get_std_b():
    return ENGINE.apply_std(dlt.read("bronze_b"), "PARTNER_B")

# =============================================================================
# 2. PIVOT
# =============================================================================
@dlt.table(name=IO["SILVER_PREP"]["PIVOT"]["TABLE"])
def get_pivot():
    return dlt.read("std_a").unionByName(dlt.read("std_b"), allowMissingColumns=True)

# =============================================================================
# 3. PHASE 1 : CHECK INITIAL & REMEDIATION SOFT
# =============================================================================

@dlt.table(name=IO["QUALITY_FLOW"]["CHECK_1"]["TABLE"])
def run_check_v1():
    df = dlt.read("table_pivot")
    return ENGINE.compute_checks(df, suffix="v1")

@dlt.table(name=IO["QUALITY_FLOW"]["REMED_1"]["TABLE"])
def run_remed_v1():
    df = dlt.read("check_v1")
    return ENGINE.apply_fixes(df, check_suffix="v1", phase_num=1)

# =============================================================================
# 4. PHASE 2 : CHECK INTERMEDIAIRE & REMEDIATION HARD
# =============================================================================

@dlt.table(name=IO["QUALITY_FLOW"]["CHECK_2"]["TABLE"])
def run_check_v2():
    df = dlt.read("remed_v1")
    return ENGINE.compute_checks(df, suffix="v2")

@dlt.table(name=IO["QUALITY_FLOW"]["REMED_2"]["TABLE"])
def run_remed_v2():
    df = dlt.read("check_v2")
    return ENGINE.apply_fixes(df, check_suffix="v2", phase_num=2)

# =============================================================================
# 5. PHASE FINALE : CHECK FINAL & ROUTAGE
# =============================================================================

@dlt.table(name=IO["QUALITY_FLOW"]["CHECK_FINAL"]["TABLE"])
def run_check_final():
    df = dlt.read("remed_v2")
    return ENGINE.compute_checks(df, suffix="final")

@dlt.table(name=IO["OUTPUTS"]["VALID"]["TABLE"])
def get_silver():
    df = dlt.read("check_final")
    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    return df.filter(condition)

@dlt.table(name=IO["OUTPUTS"]["QUARANTINE"]["TABLE"])
def get_quarantine():
    df = dlt.read("check_final")
    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    return df.filter(~condition)
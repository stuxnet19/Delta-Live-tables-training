from pyspark import pipelines as dp
import sys, os
import yaml

# =============================================================================
# 1. SETUP & CONFIGURATION
# =============================================================================
root_path = ""
try:
    root_path = spark.conf.get("my_project.root_path")
except:
    # Fallback pour le développement local si la conf n'est pas settée
    root_path = "/Workspace/Users/nassim.bellache@openvalue.fr/Delta-Live-tables-training"

# Ajout au path système
if root_path not in sys.path:
    sys.path.append(root_path)

from src.engine import PipelineEngine

# Init Engine
ENGINE = PipelineEngine(
    std_path=root_path + "/config/std.yaml",
    check_path=root_path + "/config/checks.yaml", 
    remed_path=root_path + "/config/remediation.yaml",
    io_path = root_path + "/config/io.yaml",
    ingest_path = root_path + "/config/ingest.yaml"
)
IO = ENGINE.io_config # Raccourci pour les décors

# Helper pour nommage schema.table
def get_full_name(c): return f"{c['schema']}.{c['table']}"

# =============================================================================
# 2. BRONZE & STD
# =============================================================================

# --- PARTNER A ---
CONF_BRONZE_A = IO["BRONZE"]["PARTNER_A"]
@dp.materialized_view(name=get_full_name(CONF_BRONZE_A))
def get_bronze_a():
    return ENGINE.ingest_source("PARTNER_A")

CONF_STD_A = IO["SILVER_PREP"]["STD_A"]
@dp.materialized_view(name=get_full_name(CONF_STD_A))
def get_std_a():
    source_name = get_full_name(IO["BRONZE"]["PARTNER_A"])
    return ENGINE.apply_std(spark.read.table(source_name), "PARTNER_A")

# --- PARTNER B ---
CONF_BRONZE_B = IO["BRONZE"]["PARTNER_B"]
@dp.materialized_view(name=get_full_name(CONF_BRONZE_B))
def get_bronze_b():
    return ENGINE.ingest_source("PARTNER_B")

CONF_STD_B = IO["SILVER_PREP"]["STD_B"]
@dp.materialized_view(name=get_full_name(CONF_STD_B))
def get_std_b():
    source_name = get_full_name(IO["BRONZE"]["PARTNER_B"])
    return ENGINE.apply_std(spark.read.table(source_name), "PARTNER_B")

# --- PARTNER C ---
CONF_BRONZE_C = IO["BRONZE"]["PARTNER_C"]
@dp.materialized_view(name=get_full_name(CONF_BRONZE_C))
def get_bronze_C():
    return ENGINE.ingest_source("PARTNER_C")

CONF_STD_C = IO["SILVER_PREP"]["STD_C"]
@dp.materialized_view(name=get_full_name(CONF_STD_C))
def get_std_c():
    source_name = get_full_name(IO["BRONZE"]["PARTNER_C"])
    return ENGINE.apply_std(spark.read.table(source_name), "PARTNER_C")

# =============================================================================
# 3. PIVOT
# =============================================================================
CONF_PIVOT = IO["SILVER_PREP"]["PIVOT"]
@dp.materialized_view(name=get_full_name(CONF_PIVOT))
def get_pivot():
    src_a = get_full_name(IO["SILVER_PREP"]["STD_A"])
    src_b = get_full_name(IO["SILVER_PREP"]["STD_B"])
    src_c = get_full_name(IO["SILVER_PREP"]["STD_C"])
    tmp = spark.read.table(src_a).unionByName(spark.read.table(src_b), allowMissingColumns=True)
    return tmp.unionByName(spark.read.table(src_c), allowMissingColumns=True)

# =============================================================================
# 4. PHASE 1 : CHECK INITIAL & REMEDIATION SOFT
# =============================================================================

CONF_C1 = IO["QUALITY_FLOW"]["CHECK_1"]
@dp.materialized_view(name=get_full_name(CONF_C1))
def run_check_v1():
    source_name = get_full_name(IO["SILVER_PREP"]["PIVOT"])
    df = spark.read.table(source_name)
    return ENGINE.compute_checks(df, suffix="v1")

CONF_R1 = IO["QUALITY_FLOW"]["REMED_1"]
@dp.materialized_view(name=get_full_name(CONF_R1))
def run_remed_v1():
    source_name = get_full_name(IO["QUALITY_FLOW"]["CHECK_1"])
    df = spark.read.table(source_name)
    return ENGINE.apply_fixes(df, check_suffix="v1", phase_num=1)

# =============================================================================
# 5. PHASE 2 : CHECK INTERMEDIAIRE & REMEDIATION HARD
# =============================================================================

CONF_C2 = IO["QUALITY_FLOW"]["CHECK_2"]
@dp.materialized_view(name=get_full_name(CONF_C2))
def run_check_v2():
    source_name = get_full_name(IO["QUALITY_FLOW"]["REMED_1"])
    df = spark.read.table(source_name)
    return ENGINE.compute_checks(df, suffix="v2")

CONF_R2 = IO["QUALITY_FLOW"]["REMED_2"]
@dp.materialized_view(name=get_full_name(CONF_R2))
def run_remed_v2():
    source_name = get_full_name(IO["QUALITY_FLOW"]["CHECK_2"])
    df = spark.read.table(source_name)
    return ENGINE.apply_fixes(df, check_suffix="v2", phase_num=2)

# =============================================================================
# 6. PHASE FINALE : CHECK FINAL & ROUTAGE
# =============================================================================

CONF_CF = IO["QUALITY_FLOW"]["CHECK_FINAL"]
@dp.materialized_view(name=get_full_name(CONF_CF))
def run_check_final():
    source_name = get_full_name(IO["QUALITY_FLOW"]["REMED_2"])
    df = spark.read.table(source_name)
    return ENGINE.compute_checks(df, suffix="final")

@dp.materialized_view(name=get_full_name(IO["OUTPUTS"]["VALID"]))
def get_silver():
    source_name = get_full_name(IO["QUALITY_FLOW"]["CHECK_FINAL"])
    df = spark.read.table(source_name)

    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    return df.filter(condition)

@dp.materialized_view(name=get_full_name(IO["OUTPUTS"]["QUARANTINE"]))
def get_quarantine():
    source_name = get_full_name(IO["QUALITY_FLOW"]["CHECK_FINAL"])
    df = spark.read.table(source_name)

    condition = ENGINE.get_final_filter_condition(check_suffix="final")
    return df.filter(~condition)

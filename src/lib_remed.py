from pyspark.sql.functions import col, lit, when, abs, concat, greatest, least, regexp_replace, expr
from src.registry import register

@register("remed_str_clean")
def fix_clean(col_name, p):
    return regexp_replace(col(col_name), "\\s+", "")

@register("remed_email_force_domain")
def fix_domain(col_name, p):
    dom = p["domain"]
    return when(col(col_name).contains("@"), col(col_name)).otherwise(concat(col(col_name), lit(dom)))

@register("remed_clip_value")
def fix_clip(col_name, p):
    c = col(col_name)
    return greatest(lit(p["min"]), least(c, lit(p["max"])))

@register("remed_absolute")
def fix_abs(col_name, p):
    return abs(col(col_name))

@register("remed_set_default")
def fix_default(col_name, p):
    return lit(p["val"])

@register("remed_generate_uuid")
def fix_uuid(col_name, p):
    # CORRECTION ICI : On utilise expr("uuid()") au lieu de uuid() direct
    return expr("uuid()")
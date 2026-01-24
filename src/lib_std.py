from pyspark.sql.functions import col, regexp_extract, lower, trim, datediff, current_date, to_date
from src.registry import register

@register("std_simple_copy")
def std_copy(df, target, inp, p):
    return df.withColumn(target, col(inp))

@register("std_regex_extract")
def std_regex(df, target, inp, p):
    return df.withColumn(target, regexp_extract(col(inp), p["pattern"], p["idx"]))

@register("std_normalize_text")
def std_norm(df, target, inp, p):
    c = trim(col(inp))
    if p.get("case") == "lower": c = lower(c)
    return df.withColumn(target, c)

@register("std_calc_age")
def std_age(df, target, inp, p):
    fmt = p.get("fmt", "yyyy-MM-dd")
    return df.withColumn(target, (datediff(current_date(), to_date(col(inp), fmt)) / 365.25).cast("int"))

@register("std_cast_double")
def std_double(df, target, inp, p):
    return df.withColumn(target, col(inp).cast("double"))

# --- AJOUT ICI ---
@register("std_cast_int")
def std_int(df, target, inp, p):
    return df.withColumn(target, col(inp).cast("int"))
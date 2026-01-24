from pyspark.sql.functions import col
from src.registry import register

@register("dq_regex_valid")
def check_regex(col_name, p):
    return col(col_name).rlike(p["pattern"])

@register("dq_range")
def check_range(col_name, p):
    return (col(col_name) >= p["min"]) & (col(col_name) <= p["max"])

@register("dq_is_positive")
def check_pos(col_name, p):
    return col(col_name) >= 0

@register("dq_not_null")
def check_not_null(col_name, p):
    return col(col_name).isNotNull() & (col(col_name) != "")
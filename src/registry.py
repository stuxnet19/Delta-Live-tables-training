FUNC_REGISTRY = {}

def register(name):
    """Décorateur pour enregistrer une fonction"""
    def decorator(func):
        FUNC_REGISTRY[name] = func
        return func
    return decorator

def get_func(name):
    """Récupère une fonction via son nom YAML"""
    if name not in FUNC_REGISTRY:
        raise ValueError(f"ERREUR CONFIG: Fonction '{name}' introuvable.")
    return FUNC_REGISTRY[name]
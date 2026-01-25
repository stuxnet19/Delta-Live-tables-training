from src.registry import register

# =============================================================================
# SOURCE A : MOCK (Partner A - Sales)
# Remplace : CSV avec header ligne 3, encodage ISO-8859-1
# =============================================================================
@register("ingest_partner_a_sales")
def ingest_specific_partner_a(spark, path, params):
    """
    Simulation des données Partner A.
    Les arguments 'path' et 'params' sont ignorés ici pour le mock.
    """
    print(f"--- MOCK INGESTION: PARTNER A (Path ignoré: {path}) ---")
    
    return spark.createDataFrame([
        # Donnée avec espaces et montant négatif (Test du nettoyage)
        {"Raw_ID": "ID-100-FR", "Contact_Mail": "  TOTO@GMAIL.COM  ", "Date_Naissance": "01/01/1990", "Mnt_Risque": "-500"},
        # Donnée en erreur (Test du rejet/correction)
        {"Raw_ID": "ERR-ID",    "Contact_Mail": "bad_email",        "Date_Naissance": "01/01/1800", "Mnt_Risque": "100"}
    ])

# =============================================================================
# SOURCE B : MOCK (Partner B - CRM)
# Remplace : AutoLoader JSON
# =============================================================================
@register("ingest_partner_b_crm")
def ingest_specific_partner_b(spark, path, params):
    """
    Simulation des données Partner B.
    """
    print(f"--- MOCK INGESTION: PARTNER B (Path ignoré: {path}) ---")
    
    return spark.createDataFrame([
        # Cas nominal
        {"ClientID": "200", "Email_Addr": "ok@b.com", "Age_Client": "30", "Risk_Value": "20"},
        # On peut ajouter un cas limite pour tester les règles si besoin
        {"ClientID": "201", "Email_Addr": "TEST@B.COM", "Age_Client": "150", "Risk_Value": "0"}
    ])

# =============================================================================
# SOURCE C : MOCK (Partner C - Finance)
# Remplace : Excel Complexe
# =============================================================================
@register("ingest_partner_c_finance")
def ingest_specific_partner_c(spark, path, params):
    """
    Simulation des données Partner C (Excel).
    """
    print(f"--- MOCK INGESTION: PARTNER C (Path ignoré: {path}) ---")
    
    return spark.createDataFrame([
        {"AccountID": "ACC-001", "Amount": "1000.50", "Currency": "EUR"},
        {"AccountID": "ACC-002", "Amount": "-50.00",  "Currency": "USD"}
    ])
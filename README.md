# Industrial Finance Analytics

Projet de **Finance Analytics industrielle** : un entrepôt de données Snowflake et une application Streamlit pour suivre la performance financière et opérationnelle de trois sites industriels fictifs : **Opar**, **Suvad** et **Rodip**.

## Objectifs

- Suivre la production (tonnes), le chiffre d'affaires et les coûts (réels et budgétaires)
- Calculer la marge brute et le coût de production par tonne
- Analyser les écarts budgétaires et la performance énergétique
- Fournir des vues métier prêtes pour le reporting (Streamlit, Power BI)

## Technologies

Snowflake SQL · Snowpark · Python · Streamlit · Pandas

## Architecture

```
CSV  →  Stage Snowflake  →  Couche RAW  →  Couche ANALYTICS (vues)  →  Streamlit
```

| Couche | Contenu |
|---|---|
| **RAW** | Tables sources : `DIM_SITE`, `DIM_PRODUCT`, `DIM_COSTCENTER`, `DIM_DATE`, `FACT_FINANCE` |
| **ANALYTICS** | Vues métier pour l'analyse et le reporting |

Environnement : base `FINANCE_ANALYTICS`, warehouse `FINANCE_WH` (XSMALL, suspension auto après 60 s).

## Vues métier

| Vue | Description |
|---|---|
| `V_SITE_PERFORMANCE` | Production, CA, coûts, marge et coût par tonne, par site |
| `V_MONTHLY_PERFORMANCE` | Performance mensuelle et écart budgétaire par site |
| `V_COST_CENTER_PERFORMANCE` | Coûts réels vs budget par centre de coûts |
| `V_ENERGY_PERFORMANCE` | Consommation et coût énergétiques par tonne produite |

## Démarrage rapide

### 1. Construire la base de données

Exécuter les scripts SQL dans l'ordre :

1. Créer la base, le schéma `RAW` et le warehouse
2. Créer les tables RAW
3. Charger les fichiers CSV (`Dim_Site.csv`, `Dim_Product.csv`, `Dim_CostCenter.csv`, `Dim_Date.csv`, `Fact_Finance.csv`) avec `COPY INTO`
4. Lancer les contrôles qualité (comptage des lignes, doublons, valeurs manquantes, coûts négatifs)
5. Créer le schéma `ANALYTICS` et les 4 vues métier

### 2. Lancer l'application Streamlit

- **Dans Snowsight** : créer une app Streamlit et coller le script. La session Snowflake est détectée automatiquement.
- **En local** : renseigner `.streamlit/secrets.toml` :

```toml
[snowflake]
account   = "..."
user      = "..."
password  = "..."
warehouse = "FINANCE_WH"
database  = "FINANCE_ANALYTICS"
schema    = "ANALYTICS"
role      = "..."   # optionnel
```

```bash
pip install streamlit pandas numpy snowflake-connector-python snowflake-snowpark-python
streamlit run app.py
```

## Modules de l'application

1. **Executive Cockpit** : KPI consolidés et signaux de pilotage
2. **Site Benchmarking** : comparaison des sites
3. **Cost Intelligence** : structure et leviers de coûts
4. **Operational Intelligence** : intensités énergie, matière et main-d'œuvre
5. **Variance & Root Cause** : écarts budgétaires
6. **Risk & Alerts Center** : registre des alertes
7. **Decision Simulator** : scénarios de réduction de coûts
8. **Data Governance** : profilage de la qualité des données

## Indicateurs clés

- **Marge brute** = Chiffre d'affaires − Coûts réels
- **Écart budgétaire** = Coûts réels − Coûts budgétés
- **Coût par tonne** = Coûts réels / Production
- **Intensité énergétique** = MWh / tonne produite

## Limites

- Les données sont **fictives** (projet de démonstration).
- Le simulateur est **indicatif** : il ne tient pas compte des coûts de mise en œuvre.
- Les contrôles qualité sont du profilage, pas des tests de réconciliation comptable.

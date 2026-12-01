# Répartition des accidents corporels de la route — BAAC 2025

## Objectif
Comment les accidents corporels enregistrés en France en 2025 se répartissent-ils par heure, conditions atmosphériques déclarées et département ? Cette analyse décrit les accidents recensés ; elle ne mesure pas un risque relatif au trafic et ne permet pas d'établir une causalité.

## Données
Source : [Bases annuelles des accidents corporels de la circulation routière (BAAC), 2005–2025](https://www.data.gouv.fr/datasets/bases-de-donnees-annuelles-des-accidents-corporels-de-la-circulation-routiere-annees-de-2005-a-2025), fichier « Caractéristiques 2025 », Licence Ouverte / Open Licence. Le fichier réduit `caract-2025_reduit.csv` conserve 11 champs utiles (`Num_Acc`, date, heure, luminosité, département, commune, agglomération, atmosphère et collision) : 55 093 accidents, environ 2,58 Mo. La variable `atm` représente la condition atmosphérique enregistrée dans BAAC, pas une mesure météorologique externe.

## Traitement et résultat
Le pipeline `src/process_accidents.py` lit le CSV local avec PySpark, contrôle les identifiants et les heures, puis agrège les accidents par département, heure et code atmosphérique. Le fichier brut est conservé dans S3 ; dans l'environnement Onyxia utilisé, l'AWS CLI le télécharge dans `/tmp`, Spark traite ce fichier localement, puis l'AWS CLI envoie le résultat vers S3.

Résultat vérifié le 1 décembre 2026 : **55 093 accidents conservés**, **7 451 groupes agrégés**, somme de `nb_accidents` = **55 093**. Contrôles : 0 identifiant dupliqué, 0 heure invalide, 1 condition atmosphérique inconnue (`atm=-1`). Sortie CSV séparée par `;`, avec les colonnes `dep;heure;atm;nb_accidents`.

## Reproduction sur Onyxia
Le bucket est fourni par la variable d'environnement `$LAB_BUCKET_NAME`. Ne jamais versionner de clés ou jetons AWS.

```bash
aws s3 --profile default cp \
  "s3://$LAB_BUCKET_NAME/accidents/raw/caract-2025_reduit.csv" \
  /tmp/s3_check.csv

python src/process_accidents.py

aws s3 --profile default cp \
  /tmp/accidents_heure_atm_departement/ \
  "s3://$LAB_BUCKET_NAME/accidents/processed/accidents_heure_atm_departement_v2/" \
  --recursive

aws s3 --profile default cp \
  "s3://$LAB_BUCKET_NAME/accidents/processed/accidents_heure_atm_departement_v2/" \
  /tmp/accidents_resultat_v2/ --recursive

awk -F';' 'NR>1 {s += $4} END {print "Total agrégé :", s}' \
  /tmp/accidents_resultat_v2/part-*.csv
```

Le contrôle final doit afficher `55093`. Les captures de l'exécution, du contenu S3 et de ce contrôle sont dans [`evidence/`](evidence/). L'identité du bucket et les identifiants des auteurs sont volontairement laissés hors de ce README générique ; renseigner les noms des deux membres du groupe avant la remise.


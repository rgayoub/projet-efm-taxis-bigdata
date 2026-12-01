
import json
from pathlib import Path
from datetime import datetime, timezone

DOSSIER = Path(__file__).resolve().parent.parent / "resultats"

with (DOSSIER / "09_avant.json").open(encoding="utf-8") as f:
    avant = json.load(f)

with (DOSSIER / "09_apres.json").open(encoding="utf-8") as f:
    apres = json.load(f)

comparaisons = []


def comparer(nom, valeur_avant, valeur_apres):
    succes = valeur_avant == valeur_apres

    comparaisons.append({
        "indicateur": nom,
        "avant": valeur_avant,
        "apres": valeur_apres,
        "statut": "PASS" if succes else "FAIL"
    })

    statut = "PASS" if succes else "FAIL"

    print(f"[{statut}] {nom}")
    print(f"  Avant : {valeur_avant}")
    print(f"  Apres : {valeur_apres}")


print("\n===== TEST D'IDEMPOTENCE =====\n")

# Comparaison des indicateurs principaux

indicateurs = [
    "trajets_propres",
    "cases_demande_zero",
    "nombre_predictions",
    "documents_mongodb",
    "mae_predictions_stockees",
    "nombre_controles",
    "controles_reussis",
    "controles_echoues"
]

for indicateur in indicateurs:
    comparer(
        indicateur,
        avant[indicateur],
        apres[indicateur]
    )

# Comparaison des controles individuels

controles_avant = {
    c["controle"]: c
    for c in avant["controles"]
}

controles_apres = {
    c["controle"]: c
    for c in apres["controles"]
}

comparer(
    "Liste des controles",
    sorted(controles_avant),
    sorted(controles_apres)
)

for nom in sorted(controles_avant.keys() | controles_apres.keys()):

    comparer(
        nom,
        controles_avant.get(nom),
        controles_apres.get(nom)
    )

# Verification absolue : aucun echec

comparer(
    "Absence d'echecs avant reexecution",
    0,
    avant["controles_echoues"]
)

comparer(
    "Absence d'echecs apres reexecution",
    0,
    apres["controles_echoues"]
)

reussis = sum(
    c["statut"] == "PASS"
    for c in comparaisons
)

echoues = len(comparaisons) - reussis

rapport = {
    "date_execution_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "test": "Idempotence HDFS et MongoDB",
    "perimetre": [
        "02_nettoyage_grille.py",
        "05_vers_mongodb_et_tests.py"
    ],
    "comparaisons_effectuees": len(comparaisons),
    "comparaisons_reussies": reussis,
    "comparaisons_echouees": echoues,
    "statut": "PASS" if echoues == 0 else "FAIL",
    "comparaisons": comparaisons
}

sortie = DOSSIER / "09_idempotence.json"

with sortie.open("w", encoding="utf-8") as f:
    json.dump(
        rapport,
        f,
        indent=4,
        ensure_ascii=False
    )

print("\n===== BILAN FINAL =====")
print(f"Comparaisons : {len(comparaisons)}")
print(f"PASS : {reussis}")
print(f"FAIL : {echoues}")

if echoues == 0:
    print("[SUCCESS] Indicateurs stables apres reexecution")
else:
    print("[FAIL] Differences detectees")

print(f"Rapport : {sortie}")

raise SystemExit(1 if echoues else 0)

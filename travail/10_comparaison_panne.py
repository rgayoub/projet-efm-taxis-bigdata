
import json
import re
from pathlib import Path
from datetime import datetime, timezone

DOSSIER = Path(__file__).resolve().parent.parent / "resultats"

def charger(nom):
    with (DOSSIER / nom).open(encoding="utf-8") as f:
        return json.load(f)

normal = charger("10_normal.json")
panne = charger("10_panne.json")

def lire_texte(nom):
    contenu = (DOSSIER / nom).read_bytes()
    if contenu.startswith((b"\xff\xfe", b"\xfe\xff")):
        return contenu.decode("utf-16")
    return contenu.decode("utf-8-sig", errors="replace")

injection = lire_texte("10_injection_panne.log")
evenements = lire_texte("10_evenements_panne.txt")

def date_iso(valeur):
    return datetime.fromisoformat(valeur.replace("Z", "+00:00"))

def extraire_date(marqueur):
    resultat = re.search(
        rf"{marqueur}\s*:\s*(\S+)", injection
    )
    if not resultat:
        raise ValueError(f"Horodatage absent : {marqueur}")
    return date_iso(resultat.group(1))

debut = date_iso(panne["debut_fit_utc"])
fin = date_iso(panne["fin_fit_utc"])
injection_debut = extraire_date("PANNE_DEBUT_UTC")
injection_fin = extraire_date("PANNE_FIN_COMMANDE_UTC")

controles = {
    "execution_normale_reussie":
        normal["statut"] == "SUCCESS",

    "execution_avec_panne_reussie":
        panne["statut"] == "SUCCESS",

    "injection_pendant_entrainement":
        debut < injection_debut <= injection_fin < fin,

    "arret_brutal_confirme":
        "Exited (137)" in injection,

    "perte_executor_detectee":
        "lost executor" in evenements.lower(),

    "memes_volumes":
        all(normal[k] == panne[k]
            for k in ["train", "validation", "test"]),

    "memes_hyperparametres":
        normal["hyperparametres"] == panne["hyperparametres"],

    "memes_features":
        normal["features"] == panne["features"],

    "meme_nombre_predictions":
        normal["nombre_predictions"] == panne["nombre_predictions"],

    "mae_validation_stable":
        abs(normal["mae_validation"] -
            panne["mae_validation"]) <= 1e-6,

    "mae_test_stable":
        abs(normal["mae_test_rf"] -
            panne["mae_test_rf"]) <= 1e-6
}

variation_mae = (
    (panne["mae_test_rf"] - normal["mae_test_rf"])
    / normal["mae_test_rf"] * 100
)

variation_duree = (
    (panne["duree_fit_s"] - normal["duree_fit_s"])
    / normal["duree_fit_s"] * 100
)

rapport = {
    "experience": "Tolerance aux pannes Spark",
    "date_execution_utc": datetime.now(timezone.utc).isoformat(),
    "statut": "PASS" if all(controles.values()) else "FAIL",
    "controles": controles,
    "nombre_controles": len(controles),
    "controles_reussis": sum(controles.values()),
    "injection_apres_debut_fit_s": round(
        (injection_debut - debut).total_seconds(), 3
    ),
    "fit_apres_arret_confirme_s": round(
        (fin - injection_fin).total_seconds(), 3
    ),
    "variation_mae_pct": round(variation_mae, 6),
    "variation_duree_fit_pct": round(variation_duree, 4),
    "execution_normale": normal,
    "execution_avec_panne": panne,
    "limites": [
        "Une seule execution valide par scenario",
        "Cluster conteneurise sur une seule machine physique",
        "Nombre exact de taches recalculees non mesure",
        "Egalite des metriques a la precision enregistree"
    ]
}

sortie = DOSSIER / "10_comparaison_panne.json"

with sortie.open("w", encoding="utf-8") as f:
    json.dump(rapport, f, indent=4, ensure_ascii=False)

print("\n===== VALIDATION TOLERANCE AUX PANNES =====\n")

for nom, resultat in controles.items():
    print(f"[{'PASS' if resultat else 'FAIL'}] {nom}")

print("\n===== BILAN =====")
print(f"Controles : {len(controles)}")
print(f"PASS : {sum(controles.values())}")
print(f"FAIL : {len(controles) - sum(controles.values())}")
print(f"Variation MAE : {variation_mae:.6f} %")
print(f"Variation duree fit : {variation_duree:.4f} %")
print(f"Statut final : {rapport['statut']}")
print(f"Rapport : {sortie}")

raise SystemExit(0 if all(controles.values()) else 1)

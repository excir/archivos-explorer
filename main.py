import asyncio
import csv
import re
import sys

import aiohttp


def extract_first_name(title):
    """Tente d'extraire le prénom à partir du titre 'Registo de batismo de ...'"""
    if not title:
        return ""
    match = re.search(r"Registo de batismo de\s+(.+)", title, re.IGNORECASE)
    if match:
        return match.group(1).strip()
    return title


async def fetch_child_data(session, base_url, child_id):
    """Récupère en parallèle les détails, acteurs et lieux pour un enfant donné."""
    # 1. Requête Détails
    url_details = f"{base_url}/docs/details/{child_id}"
    # 2. Requête Acteurs
    url_actors = f"{base_url}/entity/association/{child_id}"
    actor_params = {
        "max": 10,
        "startClass": "E22_HumanMadeObject",
        "endClass": "E39_Actor",
        "exclude_relationTypes": "RESTORED,CONCERNED",
    }
    # 3. Requête Lieux
    url_places = f"{base_url}/entity/association/{child_id}"
    place_params = {
        "max": 10,
        "startClass": "E22_HumanMadeObject",
        "endClass": "E53_Place",
        "exclude_relationTypes": "RESTORED,CONCERNED",
    }

    # On lance les 3 requêtes de cet enfant en simultané
    try:
        res_det_task = session.get(url_details, timeout=10)
        res_act_task = session.get(url_actors, params=actor_params, timeout=10)
        res_plc_task = session.get(url_places, params=place_params, timeout=10)

        res_det, res_act, res_plc = await asyncio.gather(
            res_det_task, res_act_task, res_plc_task, return_exceptions=True
        )
    except Exception:
        return "", "", "", "", ""

    # Extraction Détails
    prenom, ref_code, description = "", "", ""
    if not isinstance(res_det, Exception) and res_det.status == 200:
        try:
            det = await res_det.json()
            titles = det.get("titles", [])
            if titles:
                prenom = extract_first_name(titles[0].get("value", ""))
            ref_obj = det.get("referenceCode", {})
            ref_code = ref_obj.get("value", "")
            desc_obj = det.get("description", {})
            description = desc_obj.get("value", "") if desc_obj else ""
        except Exception:
            pass

    # Extraction Acteurs
    actors_str = ""
    if not isinstance(res_act, Exception) and res_act.status == 200:
        try:
            actors_data = await res_act.json()
            results = (
                actors_data.get("results", [])
                if isinstance(actors_data, dict)
                else actors_data
            )
            actors_str = ", ".join(
                [act.get("value") for act in results if act.get("value")]
            )
        except Exception:
            pass

    # Extraction Lieux
    places_str = ""
    if not isinstance(res_plc, Exception) and res_plc.status == 200:
        try:
            places_data = await res_plc.json()
            results = (
                places_data.get("results", [])
                if isinstance(places_data, dict)
                else places_data
            )
            places_str = ", ".join(
                [plc.get("value") for plc in results if plc.get("value")]
            )
        except Exception:
            pass

    return prenom, ref_code, description, actors_str, places_str


async def explore_and_export_csv_async(parent_id, batch_size=10):
    base_url = "https://digitarq.arquivos.pt/api"
    filename = f"{parent_id}.csv"

    from_index = 0
    total_processed = 0
    has_more = True

    print(f"Initialisation de l'exportation asynchrone vers {filename}...")

    # Création de la session HTTP asynchrone
    async with aiohttp.ClientSession() as session:
        with open(filename, mode="w", encoding="utf-8", newline="") as csv_file:
            fieldnames = ["Prenom", "Code_Reference", "Description", "Acteurs", "Lieux"]
            writer = csv.DictWriter(
                csv_file,
                fieldnames=fieldnames,
                delimiter=";",
                quoting=csv.QUOTE_MINIMAL,
            )
            writer.writeheader()

            while has_more:
                print(f" -> Chargement synchrone du lot d'index {from_index}...")

                parent_url = f"{base_url}/docs/details/{parent_id}"
                params = {
                    "down": "1",
                    "childrens": parent_id,
                    "fromIndex": str(from_index),
                    "max": str(batch_size),
                }

                try:
                    async with session.get(
                        parent_url, params=params, timeout=15
                    ) as response:
                        if response.status != 200:
                            print(
                                f"Erreur HTTP {response.status} pour le lot {from_index}",
                                file=sys.stderr,
                            )
                            from_index += batch_size
                            continue
                        parent_data = await response.json()
                except Exception as e:
                    print(
                        f"Erreur réseau pour le lot {from_index}: {e}", file=sys.stderr
                    )
                    from_index += batch_size
                    continue

                children_info = parent_data.get("children", {})
                children_results = children_info.get("results", [])
                total_children = children_info.get("total", 0)

                if from_index == 0:
                    print(f"Nombre total de documents à récupérer : {total_children}")

                if not children_results:
                    print("Fin de la pagination.")
                    break

                # --- MAGIE ASYNC : Traitement de tous les enfants du lot en parallèle ---
                tasks = []
                for child in children_results:
                    child_id = child.get("id")
                    if child_id:
                        tasks.append(fetch_child_data(session, base_url, child_id))

                # Attente de la complétion de toutes les requêtes du lot (environ 30 requêtes simultanées)
                batch_results = await asyncio.gather(*tasks)

                # Écriture des résultats du lot dans le CSV
                for res in batch_results:
                    prenom, ref_code, description, actors_str, places_str = res
                    if ref_code:  # Évite d'écrire les lignes complètement ratées
                        writer.writerow(
                            {
                                "Prenom": prenom,
                                "Code_Reference": ref_code,
                                "Description": description,
                                "Acteurs": actors_str,
                                "Lieux": places_str,
                            }
                        )
                        total_processed += 1

                print(
                    f"Statut : {total_processed} / {total_children} documents exportés."
                )

                from_index += batch_size
                if from_index >= total_children or len(children_results) < batch_size:
                    has_more = False

    print(f"\nTerminé ! Fichier généré : '{filename}' ({total_processed} lignes).")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        TARGET_ID = sys.argv[1]
    else:
        print("Aucun ID cible spécifié. Utilisation de l'ID par défaut.")
        sys.exit(1)

    # Lancement de la boucle d'événements asynchrones
    asyncio.run(explore_and_export_csv_async(TARGET_ID, batch_size=10))

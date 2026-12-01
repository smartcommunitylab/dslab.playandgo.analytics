import logging
import argparse

from import_tracks_data import get_territories
from graph.graphmap import GraphMap

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s - %(name)s: %(message)s')

# modalità per cui non viene usato il grafo OSM (vedi import_nearest_edges_by_trace)
SKIPPED_TRACK_MODES = ["train"]


def get_track_modes(territory):
    if territory.get('territoryData') is not None and 'means' in territory['territoryData']:
        return territory['territoryData']['means']
    return []


def update_graphs_for_territory(territory, graph_map: GraphMap):
    """
    Aggiorna gli indici dei nodi (.npz) del territorio per ogni modalità di trasporto,
    ricostruendoli dal file .osm.pbf se mancanti o più vecchi del PBF.
    """
    territory_id = str(territory['_id'])
    track_modes = get_track_modes(territory)
    logging.info(f"Aggiorna grafi per il territorio '{territory_id}' - modalità: {track_modes}")

    for track_mode in track_modes:
        if track_mode in SKIPPED_TRACK_MODES:
            logging.info(f"Skipping mode '{track_mode}' per il territorio '{territory_id}'")
            continue
        try:
            graph_map.load_graph_from_mode(territory_id, track_mode)
        except Exception as e:
            logging.error(f"Errore aggiornamento grafo - territorio '{territory_id}', modalità '{track_mode}': {e}")


if __name__ == "__main__":
    # legge da linea di comando i territori da processare, se non specificati processa tutti i territori
    parser = argparse.ArgumentParser()
    parser.add_argument("--territories", nargs="*", help="Lista dei territori da processare")
    args = parser.parse_args()

    all_territories = list(get_territories())
    territories_db = []
    if args.territories:
        for territory_id in args.territories:
            territory = next((t for t in all_territories if str(t['_id']) == territory_id), None)
            if territory:
                territories_db.append(territory)
            else:
                logging.warning(f"Territorio '{territory_id}' non trovato")
    else:
        territories_db = all_territories

    graph_map = GraphMap()
    for territory in territories_db:
        update_graphs_for_territory(territory, graph_map)

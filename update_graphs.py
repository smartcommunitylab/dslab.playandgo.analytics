import os
import time
import logging
import argparse

from import_tracks_data import get_territories
from graph.graphmap import GraphMap

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s - %(name)s: %(message)s')

# modalità per cui non viene usato il grafo OSM (vedi import_nearest_edges_by_trace)
SKIPPED_TRACK_MODES = ["train"]

# pausa minima (in secondi) tra due download del grafo, per i limiti delle API OSM
DOWNLOAD_PAUSE_SECONDS = int(os.getenv("GRAPH_DOWNLOAD_PAUSE_SECONDS", 60 * 60))

# istante (time.monotonic) dell'ultimo download, None se non ce ne sono stati
_last_download_time = None


def wait_before_download():
    """
    Attende finché non sono passati DOWNLOAD_PAUSE_SECONDS dall'ultimo download,
    poi registra l'istante del download che sta per partire.
    """
    global _last_download_time
    if _last_download_time is not None:
        remaining = DOWNLOAD_PAUSE_SECONDS - (time.monotonic() - _last_download_time)
        if remaining > 0:
            logging.info(f"Pausa di {int(remaining)} secondi prima del prossimo download")
            time.sleep(remaining)
    _last_download_time = time.monotonic()


def get_track_modes(territory):
    if territory.get('territoryData') is not None and 'means' in territory['territoryData']:
        return territory['territoryData']['means']
    return []


def update_graphs_for_territory(territory, graph_map: GraphMap):
    """
    Aggiorna i file .graphml del territorio per ogni modalità di trasporto.
    """
    territory_id = str(territory['_id'])
    track_modes = get_track_modes(territory)
    logging.info(f"Aggiorna grafi per il territorio '{territory_id}' - modalità: {track_modes}")

    for track_mode in track_modes:
        if track_mode in SKIPPED_TRACK_MODES:
            logging.info(f"Skipping mode '{track_mode}' per il territorio '{territory_id}'")
            continue
        try:
            # se il file è ancora valido non serve scaricare, quindi niente pausa
            network_type = graph_map.get_osmnx_network_type(track_mode)
            graph_file = graph_map.get_graph_full_path(territory_id, network_type)
            if graph_file is None or graph_map.get_bbox(territory_id) is None:
                logging.warning(f"Bbox o file mancante - territorio '{territory_id}', modalità '{track_mode}'")
                continue
            if graph_map.is_graph_file_valid(graph_file):
                logging.info(f"Grafo aggiornato {graph_file} - territorio '{territory_id}', modalità '{track_mode}'")
                continue
            wait_before_download()
            graph_map.update_graph_from_bbox(territory_id, track_mode)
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

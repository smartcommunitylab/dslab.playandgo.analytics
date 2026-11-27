import os
import pytz
import logging
import argparse 
from datetime import datetime, timedelta

from import_tracks_data import import_campaign_tracks_data, import_campaign_groups_data, import_nearest_edges_by_trace 
from import_tracks_data import merge_campaign_tracks_groups, import_campaigns_data
from import_tracks_data import get_territories, get_campaigns, get_utc_datetime
from import_duckdb_data import import_duckdb_data
from config_manager import get_time_range_for_territory, add_or_update_time_range

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s - %(name)s: %(message)s')

DEFAULT_START_TIME = os.getenv("START_TIME", "2026-05-01T00:00:00+00:00")
DEFAULT_END_TIME = os.getenv("END_TIME", "2026-05-31T23:59:59+00:00")


def split_time_range_by_year(start_time: str, end_time: str):
    """
    Suddivide l'intervallo [start_time, end_time] in sotto-intervalli contenuti
    ciascuno in un singolo anno solare (UTC).
    Restituisce una lista di tuple (year, start_iso, end_iso).
    Se l'intervallo è contenuto in un solo anno restituisce un solo elemento
    con le date originali.
    """
    start_dt = datetime.fromisoformat(start_time).astimezone(pytz.utc)
    end_dt = datetime.fromisoformat(end_time).astimezone(pytz.utc)

    if start_dt.year == end_dt.year:
        return [(start_dt.strftime("%Y"), start_time, end_time)]

    ranges = []
    current_start = start_dt
    while current_start.year < end_dt.year:
        next_year_start = datetime(current_start.year + 1, 1, 1, tzinfo=pytz.utc)
        ranges.append((str(current_start.year), current_start.isoformat(), next_year_start.isoformat()))
        current_start = next_year_start
    ranges.append((str(end_dt.year), current_start.isoformat(), end_dt.isoformat()))
    return ranges


def import_campaign_data_for_territory(territory, period: int):
    territory_id = str(territory['_id'])

    track_modes = []
    if territory['territoryData'] is not None and 'means' in territory['territoryData']:
        track_modes = territory['territoryData']['means']

    """
    Importa i dati delle campagne per un territorio.
    Usa i range temporali dal file di configurazione se disponibili.
    """
    # Ottieni i range temporali per il territorio
    time_range = get_time_range_for_territory(territory_id)
    if time_range:
        start_time = time_range['start_time']
        end_time = time_range['end_time']
    else:
        # Usa i valori di default se non trovati
        start_time = DEFAULT_START_TIME
        end_time = DEFAULT_END_TIME
        logging.warning(f"Range temporale non trovato per il territorio '{territory_id}'. Uso valori di default.")
    
    logging.info(f"Importa dati per il territorio '{territory_id}' dal {start_time} al {end_time}")

    end_time_df = datetime.fromisoformat(end_time)

    # suddivide l'intervallo in sotto-intervalli che non attraversano il cambio d'anno
    year_ranges = split_time_range_by_year(start_time, end_time)
    if len(year_ranges) > 1:
        logging.info(f"Intervallo suddiviso per anno: {year_ranges}")

    # Importa i dati delle campagne (indipendenti dalle date)
    import_campaigns_data(territory_id, save_csv=False)

    import_campaign_groups_data(territory_id, save_csv=False)

    # Importa i dati dipendenti dalle date, un sotto-intervallo (anno) alla volta
    for year, range_start, range_end in year_ranges:
        logging.info(f"Importa tracce per l'anno {year} dal {range_start} al {range_end}")
        import_campaign_tracks_data(territory_id, start_time=range_start, end_time=range_end, save_csv=False)
        import_nearest_edges_by_trace(territory_id, start_time=range_start, end_time=range_end, track_modes=track_modes, save_csv=False)

    for campaign in get_campaigns(territory_id):
        campaign_id = str(campaign['_id'])

        if campaign["type"] == "personal":
            logging.info(f"Skipping personal campaign '{campaign_id}'")
            continue

        # if campaign is not personal, check if start_time is between the campaign date
        end_campaign = get_utc_datetime(campaign['dateTo']) + timedelta(days=7) # add 7 days to campaign end date to consider also the tracks of the campaign

        # check campaign type
        set_group_id = False
        if (campaign["type"] == "company")  or (campaign["type"] == "school") or (campaign["type"] == "group"):
            set_group_id = True

        merged = False
        for year, range_start, range_end in year_ranges:
            if datetime.fromisoformat(range_start) > end_campaign:
                logging.info(f"Campaign '{campaign_id}' is outside the time range for year {year}.")
                continue
            merge_campaign_tracks_groups(territory_id, year, campaign_id, set_group_id=set_group_id, set_campaign_info=False)
            merged = True

        if not merged:
            logging.info(f"Campaign '{campaign_id}' is outside the time range.")
            continue

        import_duckdb_data(territory_id, campaign_id)

    # incrementa il time range del territorio con il periodo
    new_start_time = end_time_df.astimezone(pytz.utc).isoformat()
    # add period in seconds to ned_time_df
    new_end_time = (end_time_df + timedelta(seconds=period)).astimezone(pytz.utc).isoformat()
    add_or_update_time_range(territory_id, new_start_time, new_end_time)
     

if __name__ == "__main__":
    # legge da linea di comando il periodo di scheduling in secondi, se non specificato usa 30 giorni
    parser = argparse.ArgumentParser()
    parser.add_argument("--period", type=int, default=60 * 60 * 24 * 30, help="Periodo di scheduling in secondi")
    # legge da linea di comando i territori da processare, se non specificati processa tutti i territori
    parser.add_argument("--territories", nargs="*", help="Lista dei territori da processare")
    args = parser.parse_args()
    period = args.period
    territories_db =[]
    if args.territories:
        for territory_id in args.territories:
            territory = next((t for t in get_territories() if str(t['_id']) == territory_id), None)
            if territory:
                territories_db.append(territory)
    else: 
        territories_db = get_territories()
    for territory in territories_db:
        import_campaign_data_for_territory(territory, period)

import logging
import pandas as pd
import h3

from duck.duck_engine import DuckEngine

logger = logging.getLogger(__name__)

h3_base_level = 10

def get_duck_avg_duration(campaign_id:str, time_slot:str, group_id:str, h3_cell:str, target_resolution:int, 
                              is_departure:bool, duck_engine: DuckEngine) -> pd.DataFrame:
    query = f"""
        SELECT player_id, multimodal_id, duration, h3_start, h3_end FROM trip_info
        WHERE trip_info.campaign_id='{campaign_id}'""" 
    if time_slot is not None:
        query = query + f" AND trip_info.time_slot='{time_slot}'"
    if group_id is not None:
        query = query + f" AND trip_info.group_id='{group_id}'"        
        
    results = duck_engine.execute_query(query)
    # Crea un DataFrame dai risultati
    df_h3 = pd.DataFrame(results, columns=['player_id', 'multimodal_id', 'duration', 'h3_start', 'h3_end'])

    # Elimina le righe con valori nulli in h3_start o h3_end
    df_h3 = df_h3.dropna(subset=['h3_start', 'h3_end'])
    # Riporta i valori h3 alla risoluzione target usando il parent H3
    df_h3['h3_start_parent'] = df_h3['h3_start'].apply(lambda x: h3.cell_to_parent(x, target_resolution))
    df_h3['h3_end_parent'] = df_h3['h3_end'].apply(lambda x: h3.cell_to_parent(x, target_resolution))

    if is_departure:
        df_filtered = df_h3[df_h3['h3_start_parent'] == h3_cell]
        # Raggruppa per cella h3 e conta gli utenti unici
        df_agg = df_filtered.groupby('h3_end_parent', as_index=False).agg(
            tracks=('multimodal_id', 'nunique'),
            avg_duration=('duration', 'mean'),
            unique_users=('player_id', 'nunique')
        )
    else:
        df_filtered = df_h3[df_h3['h3_end_parent'] == h3_cell]
        # Raggruppa per cella h3 e conta gli utenti unici
        df_agg = df_filtered.groupby('h3_start_parent', as_index=False).agg(
            tracks=('multimodal_id', 'nunique'),
            avg_duration=('duration', 'mean'),
            unique_users=('player_id', 'nunique')
        )
    return df_agg


def get_duck_trips(campaign_id:str, mode:str, time_slot:str, group_id:str, target_resolution:int, 
                       duck_engine: DuckEngine) -> pd.DataFrame:
    query = f"""
        SELECT nearest_edges.h3, count(distinct nearest_edges.track_id) as tracks, 
        track_info.player_id 
        FROM nearest_edges JOIN track_info
        ON nearest_edges.track_id=track_info.track_id
        WHERE track_info.campaign_id='{campaign_id}'""" 
    if mode is not None:    
        query = query + f" AND track_info.mode='{mode}'"
    if time_slot is not None:
        query = query + f" AND track_info.time_slot='{time_slot}'"
    if group_id is not None:
        query = query + f" AND track_info.group_id='{group_id}'"
    query = query + f" GROUP BY nearest_edges.h3, track_info.player_id"
    
    results = duck_engine.execute_query(query)
    # Crea un DataFrame dai risultati
    df_h3 = pd.DataFrame(results, columns=['h3', 'tracks', 'player_id'])
    # Raggruppa i valori h3 alla risoluzione target usando il parent H3
    df_h3['h3_parent'] = df_h3['h3'].apply(lambda x: h3.cell_to_parent(x, target_resolution))
    # Calcola la somma delle tracce per ogni parent
    df_agg = df_h3.groupby('h3_parent', as_index=False).agg(
        tracks=('tracks', 'sum'),
        unique_users=('player_id', 'nunique')
    )
    return df_agg


def get_duck_user_departure(campaign_id:str, time_slot:str, group_id:str, h3_cell:str,
                             target_resolution:int, is_departure:bool, duck_engine: DuckEngine) -> pd.DataFrame:
    query = f"""
        SELECT player_id, multimodal_id, h3_start, h3_end FROM trip_info
        WHERE trip_info.campaign_id='{campaign_id}'""" 
    if time_slot is not None:
        query = query + f" AND trip_info.time_slot='{time_slot}'"
    if group_id is not None:
        query = query + f" AND trip_info.group_id='{group_id}'"
    results = duck_engine.execute_query(query)
    # Crea un DataFrame dai risultati
    df_h3 = pd.DataFrame(results, columns=['player_id', 'multimodal_id', 'h3_start', 'h3_end'])
    # Elimina le righe con valori nulli in h3_start o h3_end
    df_h3 = df_h3.dropna(subset=['h3_start', 'h3_end'])
    # Riporta i valori h3 alla risoluzione target usando il parent H3
    df_h3['h3_start_parent'] = df_h3['h3_start'].apply(lambda x: h3.cell_to_parent(x, target_resolution))
    df_h3['h3_end_parent'] = df_h3['h3_end'].apply(lambda x: h3.cell_to_parent(x, target_resolution))
    # Filtra per cella di arrivo o partenza
    if is_departure:
        df_filtered = df_h3[df_h3['h3_start_parent'] == h3_cell]
        # Raggruppa per cella h3 e conta gli utenti unici
        df_departure_counts = df_filtered.groupby('h3_end_parent', as_index=False).agg(
            unique_users=('player_id', 'nunique'))
    else:
        df_filtered = df_h3[df_h3['h3_end_parent'] == h3_cell]
        # Raggruppa per cella h3 e conta gli utenti unici
        df_departure_counts = df_filtered.groupby('h3_start_parent', as_index=False).agg(
            unique_users=('player_id', 'nunique'))
    return df_departure_counts


def get_duck_track(track_id:str, duck_engine: DuckEngine) -> pd.DataFrame:
    query = f"""
        SELECT h3, ordinal, timestamp
        FROM nearest_edges
        WHERE track_id='{track_id}'""" 
    query = query + f" ORDER BY ordinal"
    
    results = duck_engine.execute_query(query)
    # Crea un DataFrame dai risultati
    df_h3 = pd.DataFrame(results, columns=["h3", "ordinal", "timestamp"])
    return df_h3
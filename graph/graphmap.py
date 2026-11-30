import osmnx as ox

import json
import os
import logging

from datetime import datetime, timedelta

from config_manager import get_storage_path

logger = logging.getLogger(__name__)

# max age (in days) of a cached graph file before it is downloaded again
GRAPH_FILE_MAX_AGE_DAYS = 90

class GraphMap:
    def __init__(self):
        self.net_walking = 'walking'
        self.net_cycling = 'cycling'
        self.net_driving = 'driving'     
        self.net_service = 'driving+service' 
        self.net_all = 'all'
        self.G = None
    

    def get_osm_file(self, territory_id: str):
        file_path = get_storage_path() + "/territory_map.json"
        if os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as file:
                territory_map = json.load(file)
                territory = territory_map.get(territory_id.upper())
                if territory is not None:
                    return territory.get("file", None)
        return None


    def get_bbox(self, territory_id: str):
        file_path = get_storage_path() + "/territory_map.json"
        if os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as file:
                territory_map = json.load(file)
                if territory_id.upper() in territory_map:  
                    return territory_map.get(territory_id.upper(), None).get("bbox", None)
        return None            


    def get_network_type(self, mode_type: str):
        """
        Get the network type based on the mode type.
        """
        match mode_type:
            case "walk":
                return self.net_walking
            case "bike":
                return self.net_cycling
            case "bus":
                return self.net_service
            case "train":
                return self.net_service
            case "car":
                return self.net_driving
            case _:
                raise ValueError(f"Unknown mode type: {mode_type}")
            

    def get_osmnx_network_type(self, mode_type: str):
        """
        Get the OSMnx network type based on the mode type.
        """
        match mode_type:
            case "walk":
                return "walk"
            case "bike":
                return "bike"
            case "bus":
                return "drive_service"
            case "train":
                return "drive_service"
            case "car":
                return "drive"
            case _:
                raise ValueError(f"Unknown mode type: {mode_type}")


    def load_graph_from_bbox(self, territory_id: str, mode_type: str):
        network_type = self.get_osmnx_network_type(mode_type)
        #ox.settings.bidirectional_network_types += network_type
        logger.info(f"Start loading Graph BBOX - Territory ID: {territory_id}, Mode: {mode_type}")
        start = datetime.now()
        bbox = self.get_bbox(territory_id)
        if bbox is None:
            raise ValueError(f"Missing bbox for territory '{territory_id}', Mode: {mode_type}")
        graph_file = self.get_graph_full_path(territory_id, network_type)
        if graph_file is not None and self.is_graph_file_valid(graph_file):
            self.G = ox.io.load_graphml(graph_file)
            source = f"file {graph_file}"
        else:
            raise ValueError(f"Missing or invalid graph file for territory '{territory_id}', Mode: {mode_type}")
        stop = datetime.now()
        logger.info(f"Graph loaded from {source} - Territory ID: {territory_id}, Mode: {mode_type}, Time:{(stop - start).total_seconds()} seconds")


    def update_graph_from_bbox(self, territory_id: str, mode_type: str) -> bool:
        """
        Download and save the graph for the territory and mode if the cached
        .graphml file is missing or older than GRAPH_FILE_MAX_AGE_DAYS.
        Does not change self.G. Returns True if the graph was downloaded.
        """
        network_type = self.get_osmnx_network_type(mode_type)
        bbox = self.get_bbox(territory_id)
        graph_file = self.get_graph_full_path(territory_id, network_type)
        if bbox is None or graph_file is None:
            logger.warning(f"Cannot update graph - missing bbox or file - Territory ID: {territory_id}, Mode: {mode_type}")
            return False
        if self.is_graph_file_valid(graph_file):
            logger.info(f"Graph file up to date {graph_file} - Territory ID: {territory_id}, Mode: {mode_type}")
            return False
        start = datetime.now()
        self.download_graph(bbox, network_type, graph_file)
        stop = datetime.now()
        logger.info(f"Graph updated - Territory ID: {territory_id}, Mode: {mode_type}, Time:{(stop - start).total_seconds()} seconds")
        return True


    def download_graph(self, bbox, network_type: str, graph_file: str = None):
        """
        Download the graph from the bbox and save it to graph_file (if given).
        """
        ox.settings.use_cache = False
        G = ox.graph.graph_from_bbox(bbox, network_type=network_type)
        if graph_file is not None:
            os.makedirs(os.path.dirname(graph_file) or ".", exist_ok=True)
            ox.io.save_graphml(G, graph_file)
            logger.info(f"Graph saved to file {graph_file}")
        return G


    def get_graph_full_path(self, territory_id: str, network_type: str):
        """
        Full path of the cached graph (storage path + graph file), or None.
        """
        graph_file = self.get_graph_file(territory_id, network_type)
        if graph_file is None:
            return None
        return get_storage_path() + graph_file


    def get_graph_file(self, territory_id: str, network_type: str):
        """
        Path of the cached graph for a territory and network type,
        derived from the OSM file name (e.g. data/osm/trento_walk.graphml).
        """
        osm_file = self.get_osm_file(territory_id)
        if osm_file is None:
            return None
        base = osm_file
        for ext in (".osm.pbf", ".pbf", ".osm", ".graphml"):
            if base.endswith(ext):
                base = base[:-len(ext)]
                break
        return f"{base}_{network_type}.graphml"


    def is_graph_file_valid(self, graph_file: str) -> bool:
        """
        True if the cached graph file exists and is younger than GRAPH_FILE_MAX_AGE_DAYS.
        """
        if not os.path.exists(graph_file):
            return False
        modified = datetime.fromtimestamp(os.path.getmtime(graph_file))
        return datetime.now() - modified < timedelta(days=GRAPH_FILE_MAX_AGE_DAYS)


    def find_nearest_nodes(self, lon_array, lat_array, track_id):
        """
        Find the nearest edges in the graph for the given points.
        """
        start = datetime.now()
        nearest_nodes = ox.distance.nearest_nodes(self.G, lon_array, lat_array, return_dist=False)
        stop = datetime.now()
        logger.info(f"Track ID: {track_id}, Nodes: {len(nearest_nodes)}, Time:{(stop - start).total_seconds()} seconds")
        return nearest_nodes
    

    def find_nearest_node(self, lon, lat):
        return ox.distance.nearest_nodes(self.G, lon, lat, return_dist=False)


    def is_point_in_bbox(self, lon: float, lat: float, bbox: list[float]) -> bool:
        min_lon, min_lat, max_lon, max_lat = bbox
        return (min_lat <= lat <= max_lat) and (min_lon <= lon <= max_lon)


    def are_points_in_bbox(self, lons: list[float], lats: list[float], bbox: list[float]) -> bool:
        """
        Verifica se tutti i punti (lons, lats) sono contenuti nel bbox.
        bbox: [min_lon, min_lat, max_lon, max_lat]
        """
        min_lon, min_lat, max_lon, max_lat = bbox
        lons = list(lons)
        lats = list(lats)
        return all((min_lat <= lat <= max_lat) and (min_lon <= lon <= max_lon) for lon, lat in zip(lons, lats))

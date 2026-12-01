import osmnx as ox
import osmium
import numpy as np

import json
import os
import re
import logging

from datetime import datetime, timedelta
from sklearn.neighbors import BallTree

from config_manager import get_storage_path

logger = logging.getLogger(__name__)

# max age (in days) of a cached graph file before it is downloaded again
GRAPH_FILE_MAX_AGE_DAYS = 90

# mean Earth radius (meters), same value used by OSMnx
EARTH_RADIUS_M = 6_371_009

# Way filters equivalent to the OSMnx 2.0.4 network types (Overpass semantics):
# the way must have a "highway" tag and, for every (key, regex) pair, the tag
# must be missing or its value must NOT match the regex (unanchored search).
_COMMON_EXCLUDE = [("area", "yes"), ("access", "private")]
_NETWORK_FILTERS = {
    "drive": _COMMON_EXCLUDE + [
        ("highway", "abandoned|bridleway|bus_guideway|construction|corridor|cycleway|elevator|escalator|footway|no|path|pedestrian|planned|platform|proposed|raceway|razed|service|steps|track"),
        ("motor_vehicle", "no"), ("motorcar", "no"),
        ("service", "alley|driveway|emergency_access|parking|parking_aisle|private"),
    ],
    "drive_service": _COMMON_EXCLUDE + [
        ("highway", "abandoned|bridleway|bus_guideway|construction|corridor|cycleway|elevator|escalator|footway|no|path|pedestrian|planned|platform|proposed|raceway|razed|steps|track"),
        ("motor_vehicle", "no"), ("motorcar", "no"),
        ("service", "emergency_access|parking|parking_aisle|private"),
    ],
    "walk": _COMMON_EXCLUDE + [
        ("highway", "abandoned|bus_guideway|construction|cycleway|motor|no|planned|platform|proposed|raceway|razed"),
        ("foot", "no"), ("service", "private"),
        ("sidewalk", "separate"), ("sidewalk:both", "separate"),
        ("sidewalk:left", "separate"), ("sidewalk:right", "separate"),
    ],
    "bike": _COMMON_EXCLUDE + [
        ("highway", "abandoned|bus_guideway|construction|corridor|elevator|escalator|footway|motor|no|planned|platform|proposed|raceway|razed|steps"),
        ("bicycle", "no"), ("service", "private"),
    ],
}
NETWORK_FILTERS = {nt: [(k, re.compile(rx)) for k, rx in rules] for nt, rules in _NETWORK_FILTERS.items()}


class _NetworkNodesHandler(osmium.SimpleHandler):
    """
    Collects, for the ways matching a network filter, the coordinates of their
    nodes and the set of distinct neighbors of each node (graph topology).
    """
    def __init__(self, rules):
        super().__init__()
        self.rules = rules
        self.coords = {}      # node_id -> (lat, lon)
        self.neighbors = {}   # node_id -> set of adjacent node ids
        self.self_loops = set()

    def _accept(self, tags) -> bool:
        if "highway" not in tags:
            return False
        for key, rx in self.rules:
            value = tags.get(key)
            if value is not None and rx.search(value):
                return False
        return True

    def way(self, w):
        if not self._accept(w.tags):
            return
        prev = None
        for n in w.nodes:
            if not n.location.valid():
                prev = None
                continue
            ref = n.ref
            self.coords[ref] = (n.location.lat, n.location.lon)
            self.neighbors.setdefault(ref, set())
            if prev is not None:
                if prev == ref:
                    self.self_loops.add(ref)
                else:
                    self.neighbors[prev].add(ref)
                    self.neighbors[ref].add(prev)
            prev = ref

class GraphMap:
    def __init__(self):
        self.net_walking = 'walking'
        self.net_cycling = 'cycling'
        self.net_driving = 'driving'     
        self.net_service = 'driving+service' 
        self.net_all = 'all'
        # nearest-node index: OSM node ids + BallTree on (lat, lon) in radians
        self.node_ids = None
        self.node_tree = None
    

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


    def load_graph_from_mode(self, territory_id: str, mode_type: str):
        """
        Load the nearest-node index for the territory and mode.
        Sources, in order of preference:
        1. cached index file (<base>_<network>_nodes.npz), if not older than the PBF file
        2. OSM PBF file (<base>.osm.pbf): the index is built and saved to file
        3. cached .graphml file (legacy)
        """
        network_type = self.get_osmnx_network_type(mode_type)
        logger.info(f"Start loading graph nodes - Territory ID: {territory_id}, Mode: {mode_type}")
        start = datetime.now()
        pbf_file = self.get_pbf_full_path(territory_id)
        index_file = self.get_index_full_path(territory_id, network_type)
        graph_file = self.get_graph_full_path(territory_id, network_type)
        if index_file is not None and self.is_index_file_valid(index_file, pbf_file):
            node_ids, lats, lons = self.load_node_index(index_file)
            source = f"index file {index_file}"
        elif pbf_file is not None and os.path.exists(pbf_file):
            bbox = self.get_bbox(territory_id)
            node_ids, lats, lons = self.build_node_index_from_pbf(pbf_file, network_type, bbox)
            self.save_node_index(index_file, node_ids, lats, lons)
            source = f"PBF file {pbf_file}"
        elif graph_file is not None and self.is_graph_file_valid(graph_file):
            G = ox.io.load_graphml(graph_file)
            node_ids = np.fromiter(G.nodes, dtype=np.int64, count=len(G))
            lats = np.array([G.nodes[n]["y"] for n in G.nodes], dtype=np.float64)
            lons = np.array([G.nodes[n]["x"] for n in G.nodes], dtype=np.float64)
            source = f"graph file {graph_file}"
        else:
            raise ValueError(f"Missing PBF or graph file for territory '{territory_id}', Mode: {mode_type}")
        if len(node_ids) == 0:
            raise ValueError(f"No graph nodes found for territory '{territory_id}', Mode: {mode_type}")
        self.set_node_index(node_ids, lats, lons)
        stop = datetime.now()
        logger.info(f"Graph nodes loaded from {source} - Territory ID: {territory_id}, Mode: {mode_type}, "
                    f"Nodes: {len(node_ids)}, Time:{(stop - start).total_seconds()} seconds")


    def is_loaded(self) -> bool:
        return self.node_tree is not None


    def set_node_index(self, node_ids, lats, lons):
        self.node_ids = np.asarray(node_ids, dtype=np.int64)
        latlon = np.radians(np.column_stack([lats, lons]))
        self.node_tree = BallTree(latlon, metric="haversine")


    def build_node_index_from_pbf(self, pbf_file: str, network_type: str, bbox=None):
        """
        Read the PBF file and return (node_ids, lats, lons) of the nodes of the
        simplified network graph, as OSMnx would build it: intersections, dead ends
        and self-loop nodes of the ways matching the network type. If bbox
        [min_lon, min_lat, max_lon, max_lat] is given, only nodes inside it are kept.
        """
        rules = NETWORK_FILTERS.get(network_type)
        if rules is None:
            raise ValueError(f"Unsupported network type: {network_type}")
        handler = _NetworkNodesHandler(rules)
        handler.apply_file(pbf_file, locations=True)
        keep = [n for n, nbrs in handler.neighbors.items() if len(nbrs) != 2 or n in handler.self_loops]
        node_ids = np.array(keep, dtype=np.int64)
        coords = np.array([handler.coords[n] for n in keep], dtype=np.float64).reshape(-1, 2)
        lats, lons = coords[:, 0], coords[:, 1]
        if bbox is not None:
            min_lon, min_lat, max_lon, max_lat = bbox
            mask = (lats >= min_lat) & (lats <= max_lat) & (lons >= min_lon) & (lons <= max_lon)
            node_ids, lats, lons = node_ids[mask], lats[mask], lons[mask]
        return node_ids, lats, lons


    def save_node_index(self, index_file: str, node_ids, lats, lons):
        if index_file is None:
            return
        os.makedirs(os.path.dirname(index_file) or ".", exist_ok=True)
        with open(index_file, "wb") as f:
            np.savez(f, node_ids=node_ids, lats=lats, lons=lons)
        logger.info(f"Graph nodes index saved to file {index_file}")


    def load_node_index(self, index_file: str):
        with np.load(index_file) as data:
            return data["node_ids"], data["lats"], data["lons"]


    def is_index_file_valid(self, index_file: str, pbf_file: str = None) -> bool:
        """
        True if the index file exists and is not older than the PBF file (if any).
        """
        if not os.path.exists(index_file):
            return False
        if pbf_file is not None and os.path.exists(pbf_file):
            return os.path.getmtime(index_file) >= os.path.getmtime(pbf_file)
        return True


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
        base = self.get_osm_base(territory_id)
        if base is None:
            return None
        return f"{base}_{network_type}.graphml"


    def get_osm_base(self, territory_id: str):
        """
        OSM file name of the territory without extension (e.g. /osm/trento), or None.
        """
        osm_file = self.get_osm_file(territory_id)
        if osm_file is None:
            return None
        for ext in (".osm.pbf", ".pbf", ".osm", ".graphml"):
            if osm_file.endswith(ext):
                return osm_file[:-len(ext)]
        return osm_file


    def get_pbf_full_path(self, territory_id: str):
        """
        Full path of the territory OSM PBF file (e.g. data/osm/trento.osm.pbf), or None.
        """
        base = self.get_osm_base(territory_id)
        if base is None:
            return None
        return get_storage_path() + base + ".osm.pbf"


    def get_index_full_path(self, territory_id: str, network_type: str):
        """
        Full path of the cached nearest-node index (e.g. data/osm/trento_walk_nodes.npz), or None.
        """
        base = self.get_osm_base(territory_id)
        if base is None:
            return None
        return get_storage_path() + f"{base}_{network_type}_nodes.npz"


    def is_graph_file_valid(self, graph_file: str) -> bool:
        """
        True if the cached graph file exists and is younger than GRAPH_FILE_MAX_AGE_DAYS.
        """
        if not os.path.exists(graph_file):
            return False
        modified = datetime.fromtimestamp(os.path.getmtime(graph_file))
        return datetime.now() - modified < timedelta(days=GRAPH_FILE_MAX_AGE_DAYS)


    def find_nearest_nodes(self, lon_array, lat_array, track_id, return_dist=False):
        """
        Find the nearest graph nodes (OSM node ids) for the given points.
        If return_dist is True, also return the distances in meters.
        """
        if not self.is_loaded():
            raise ValueError("Graph nodes not loaded")
        start = datetime.now()
        query = np.radians(np.column_stack([np.asarray(lat_array, dtype=np.float64),
                                            np.asarray(lon_array, dtype=np.float64)]))
        dist, idx = self.node_tree.query(query, k=1)
        nearest_nodes = self.node_ids[idx[:, 0]]
        stop = datetime.now()
        logger.info(f"Track ID: {track_id}, Nodes: {len(nearest_nodes)}, Time:{(stop - start).total_seconds()} seconds")
        if return_dist:
            return nearest_nodes, dist[:, 0] * EARTH_RADIUS_M
        return nearest_nodes


    def find_nearest_node(self, lon, lat):
        return self.find_nearest_nodes([lon], [lat], None)[0]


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

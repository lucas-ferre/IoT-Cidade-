"""Gêmeo digital 2.5D de 'Nova Fortaleza' — cidade fictícia inspirada em Fortaleza.

Este módulo é independente da sessão Streamlit: gera a cartografia costeira
procedural (oceano, faixa de praia, espigões, lagoas, riacho, parques, malha
viária e edifícios extrudados em 2.5D), posiciona deterministicamente qualquer
frota de sensores por bairro/família e constrói o objeto ``pydeck.Deck`` sem
depender de chaves externas (``map_style=None``).
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import messages_pb2 as pb
import pydeck as pdk

# Centro operacional municipal ("Paço Digital" — Centro Histórico)
CENTRAL_HUB_LON = -38.5255
CENTRAL_HUB_LAT = -3.7268

# Pontos de controle da linha de costa (Oeste -> Leste: Barra -> Iracema -> Enseada Leste)
COASTLINE_CONTROL_POINTS: tuple[tuple[float, float], ...] = (
    (-38.590, -3.7095),
    (-38.568, -3.7135),
    (-38.546, -3.7178),
    (-38.528, -3.7202),
    (-38.513, -3.7218),
    (-38.496, -3.7165),
)


@dataclass(frozen=True)
class DistrictSpec:
    slug: str
    name: str
    subtitle: str
    lon_min: float
    lon_max: float
    lat_min: float
    lat_max: float
    center_lon: float
    center_lat: float
    base_height_m: int
    max_height_m: int
    grid_rows: int
    grid_cols: int
    zone_rgb: tuple[int, int, int]


DISTRICTS: dict[str, DistrictSpec] = {
    "centro": DistrictSpec(
        slug="centro",
        name="Centro & Orla Atlântica",
        subtitle="Malha histórica de Herbster, Dragão das Artes e Beira-Mar",
        lon_min=-38.5355,
        lon_max=-38.5135,
        lat_min=-3.7338,
        lat_max=-3.7230,
        center_lon=-38.5245,
        center_lat=-3.7282,
        base_height_m=28,
        max_height_m=118,
        grid_rows=5,
        grid_cols=7,
        zone_rgb=(56, 189, 248),
    ),
    "benfica": DistrictSpec(
        slug="benfica",
        name="Benfica Cultural",
        subtitle="Corredor da Universidade, praças boêmias e Arena Urbana",
        lon_min=-38.5495,
        lon_max=-38.5325,
        lat_min=-3.7448,
        lat_max=-3.7348,
        center_lon=-38.5410,
        center_lat=-3.7398,
        base_height_m=14,
        max_height_m=42,
        grid_rows=4,
        grid_cols=5,
        zone_rgb=(250, 204, 21),
    ),
    "pici": DistrictSpec(
        slug="pici",
        name="Pici Acadêmico",
        subtitle="Eixo Mister Hull, blocos de engenharia e margem norte do Açude",
        lon_min=-38.5755,
        lon_max=-38.5545,
        lat_min=-3.7435,
        lat_max=-3.7315,
        center_lon=-38.5650,
        center_lat=-3.7375,
        base_height_m=12,
        max_height_m=34,
        grid_rows=4,
        grid_cols=6,
        zone_rgb=(168, 85, 247),
    ),
    "campus": DistrictSpec(
        slug="campus",
        name="Cidade Universitária (Campus)",
        subtitle="Parque Tecnológico Sul, bolsões solares e estação hídrica",
        lon_min=-38.5755,
        lon_max=-38.5545,
        lat_min=-3.7585,
        lat_max=-3.7482,
        center_lon=-38.5650,
        center_lat=-3.7533,
        base_height_m=16,
        max_height_m=48,
        grid_rows=4,
        grid_cols=5,
        zone_rgb=(59, 130, 246),
    ),
    "porangabussu": DistrictSpec(
        slug="porangabussu",
        name="Porangabussu",
        subtitle="Entorno da Lagoa de Porangabussu e corredores viários",
        lon_min=-38.5520,
        lon_max=-38.5340,
        lat_min=-3.7575,
        lat_max=-3.7465,
        center_lon=-38.5430,
        center_lat=-3.7520,
        base_height_m=15,
        max_height_m=38,
        grid_rows=4,
        grid_cols=5,
        zone_rgb=(34, 197, 94),
    ),
    "hospital": DistrictSpec(
        slug="hospital",
        name="Distrito Hospitalar",
        subtitle="Complexo médico de alta complexidade, heliponto e rede sanitária",
        lon_min=-38.5320,
        lon_max=-38.5130,
        lat_min=-3.7560,
        lat_max=-3.7405,
        center_lon=-38.5225,
        center_lat=-3.7482,
        base_height_m=24,
        max_height_m=78,
        grid_rows=4,
        grid_cols=5,
        zone_rgb=(20, 184, 166),
    ),
}

EXPANSION_DISTRICT = DistrictSpec(
    slug="expansao",
    name="Eixo Sul Metropolitano",
    subtitle="Zona de expansão urbana inteligente",
    lon_min=-38.5500,
    lon_max=-38.5250,
    lat_min=-3.7660,
    lat_max=-3.7590,
    center_lon=-38.5375,
    center_lat=-3.7625,
    base_height_m=12,
    max_height_m=30,
    grid_rows=2,
    grid_cols=4,
    zone_rgb=(148, 163, 184),
)

CAMERA_PRESETS: dict[str, dict[str, float]] = {
    "🏙️ Visão Geral (Nova Fortaleza)": {
        "longitude": -38.5435,
        "latitude": -3.7395,
        "zoom": 13.35,
        "pitch": 52.0,
        "bearing": -18.0,
    },
    "🌊 Orla Beira-Mar & Centro": {
        "longitude": -38.5235,
        "latitude": -3.7255,
        "zoom": 14.55,
        "pitch": 58.0,
        "bearing": 22.0,
    },
    "🎓 Eixo Benfica · Pici · Campus": {
        "longitude": -38.5585,
        "latitude": -3.7445,
        "zoom": 14.05,
        "pitch": 50.0,
        "bearing": -32.0,
    },
    "🏥 Lagoa de Porangabussu & Hospital": {
        "longitude": -38.5335,
        "latitude": -3.7495,
        "zoom": 14.25,
        "pitch": 52.0,
        "bearing": 14.0,
    },
    "🛰️ Planta Ortogonal 2D (Topo)": {
        "longitude": -38.5435,
        "latitude": -3.7395,
        "zoom": 13.25,
        "pitch": 0.0,
        "bearing": 0.0,
    },
}

FAMILY_META: dict[int, dict[str, Any]] = {
    pb.DEVICE_TYPE_WEATHER_STATION: {
        "label": "Estação Ambiental",
        "language": "C",
        "icon": "🌦️",
        "color": [56, 189, 248],
        "base_elevation": 95,
        "default_metric": "temperature",
    },
    pb.DEVICE_TYPE_LAMP_POST: {
        "label": "Poste Inteligente",
        "language": "Lua",
        "icon": "💡",
        "color": [250, 204, 21],
        "base_elevation": 78,
        "default_metric": "luminosity",
    },
    pb.DEVICE_TYPE_TRAFFIC_LIGHT: {
        "label": "Semáforo Inteligente",
        "language": "Java",
        "icon": "🚦",
        "color": [34, 197, 94],
        "base_elevation": 84,
        "default_metric": "queue_length",
    },
    pb.DEVICE_TYPE_CAMERA: {
        "label": "Câmera de Tráfego",
        "language": "Python",
        "icon": "📹",
        "color": [168, 85, 247],
        "base_elevation": 90,
        "default_metric": "vehicles_count",
    },
    pb.DEVICE_TYPE_PARKING_SENSOR: {
        "label": "Estacionamento Inteligente",
        "language": "Go",
        "icon": "🅿️",
        "color": [59, 130, 246],
        "base_elevation": 88,
        "default_metric": "occupancy_rate",
    },
    pb.DEVICE_TYPE_WATER_SENSOR: {
        "label": "Rede de Água e Saneamento",
        "language": "Rust",
        "icon": "🚰",
        "color": [20, 184, 166],
        "base_elevation": 92,
        "default_metric": "water_level",
    },
    pb.DEVICE_TYPE_WASTE_SENSOR: {
        "label": "Lixeira Inteligente",
        "language": "TypeScript",
        "icon": "🗑️",
        "color": [249, 115, 22],
        "base_elevation": 74,
        "default_metric": "waste_fill_level",
    },
    pb.DEVICE_TYPE_AIR_QUALITY: {
        "label": "Qualidade do Ar",
        "language": "C",
        "icon": "💨",
        "color": [14, 165, 233],
        "base_elevation": 95,
        "default_metric": "aqi",
    },
}


def coastline_lat(lon: float) -> float:
    """Interpola a latitude da linha de costa Atlântica para uma longitude."""
    if lon <= COASTLINE_CONTROL_POINTS[0][0]:
        return COASTLINE_CONTROL_POINTS[0][1]
    if lon >= COASTLINE_CONTROL_POINTS[-1][0]:
        return COASTLINE_CONTROL_POINTS[-1][1]
    for idx in range(len(COASTLINE_CONTROL_POINTS) - 1):
        lon_a, lat_a = COASTLINE_CONTROL_POINTS[idx]
        lon_b, lat_b = COASTLINE_CONTROL_POINTS[idx + 1]
        if lon_a <= lon <= lon_b:
            ratio = (lon - lon_a) / (lon_b - lon_a)
            return lat_a + ratio * (lat_b - lat_a)
    return COASTLINE_CONTROL_POINTS[-1][1]


def _stable_unit_float(seed_text: str) -> float:
    digest = hashlib.sha256(seed_text.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") / 0xFFFFFFFF


def _rect_polygon(lon_min: float, lat_min: float, lon_max: float, lat_max: float) -> list[list[float]]:
    return [
        [lon_min, lat_min],
        [lon_max, lat_min],
        [lon_max, lat_max],
        [lon_min, lat_max],
    ]


def _oval_polygon(
    center_lon: float,
    center_lat: float,
    radius_lon: float,
    radius_lat: float,
    points: int = 20,
    tilt_rad: float = 0.0,
) -> list[list[float]]:
    coords: list[list[float]] = []
    cos_t = math.cos(tilt_rad)
    sin_t = math.sin(tilt_rad)
    for idx in range(points):
        angle = (2.0 * math.pi * idx) / points
        dx = radius_lon * math.cos(angle)
        dy = radius_lat * math.sin(angle)
        rx = dx * cos_t - dy * sin_t
        ry = dx * sin_t + dy * cos_t
        coords.append([round(center_lon + rx, 6), round(center_lat + ry, 6)])
    return coords


def resolve_district_slug(device_id: str) -> str:
    lowered = device_id.lower()
    for slug in DISTRICTS:
        if slug in lowered:
            return slug
    return EXPANSION_DISTRICT.slug


def get_district(slug: str) -> DistrictSpec:
    return DISTRICTS.get(slug, EXPANSION_DISTRICT)


def build_reference_fleet() -> list[dict[str, Any]]:
    """Gera a maquete canônica dos 66 dispositivos padrão quando o Gateway ainda não sincronizou."""
    specs = (
        ("estacao", ("pici", "benfica", "porangabussu"), 12, pb.DEVICE_TYPE_WEATHER_STATION, False, 0),
        ("poste", ("pici", "benfica", "porangabussu"), 9, pb.DEVICE_TYPE_LAMP_POST, True, 5010),
        ("semaforo", ("pici", "benfica", "porangabussu"), 9, pb.DEVICE_TYPE_TRAFFIC_LIGHT, True, 5010),
        ("camera", ("pici", "benfica", "porangabussu"), 9, pb.DEVICE_TYPE_CAMERA, True, 5010),
        ("parking", ("centro", "campus", "hospital"), 9, pb.DEVICE_TYPE_PARKING_SENSOR, True, 5010),
        ("water", ("centro", "campus", "hospital"), 9, pb.DEVICE_TYPE_WATER_SENSOR, True, 5010),
        ("waste", ("centro", "campus", "hospital"), 9, pb.DEVICE_TYPE_WASTE_SENSOR, False, 0),
    )
    devices: list[dict[str, Any]] = []
    for prefix, sectors, count, dtype, controllable, port in specs:
        for idx in range(count):
            sector_slug = sectors[idx % len(sectors)]
            ordinal = (idx // len(sectors)) + 1
            devices.append({
                "device_id": f"{prefix}_{sector_slug}_{ordinal:02d}",
                "type": dtype,
                "status": pb.STATUS_ON,
                "ip_address": "maquete.local",
                "control_port": port,
                "is_controllable": controllable,
                "last_seen_timestamp": 0,
            })
    return devices


def build_base_geography(dark_mode: bool = True) -> dict[str, list[dict[str, Any]]]:
    """Constrói polígonos costeiros, hidrografia, parques, vias e prédios 2.5D."""
    land_color = [20, 27, 38, 255] if dark_mode else [236, 233, 224, 255]
    deep_ocean = [8, 28, 49, 255] if dark_mode else [24, 104, 158, 255]
    coastal_reef = [14, 54, 86, 235] if dark_mode else [56, 152, 206, 235]
    sand_color = [194, 172, 124, 235] if dark_mode else [238, 216, 168, 255]
    water_inland = [16, 78, 118, 240] if dark_mode else [45, 142, 198, 240]
    park_color = [22, 62, 46, 220] if dark_mode else [146, 198, 148, 235]
    pier_color = [96, 108, 124, 255] if dark_mode else [132, 140, 152, 255]

    sample_lons = [round(-38.590 + i * 0.003, 5) for i in range(32)]
    coast_pts = [[lon, coastline_lat(lon)] for lon in sample_lons]
    beach_south_pts = [[lon, coastline_lat(lon) - 0.0014] for lon in reversed(sample_lons)]
    reef_north_pts = [[lon, coastline_lat(lon) + 0.0045] for lon in reversed(sample_lons)]

    surfaces: list[dict[str, Any]] = [
        # Continente base
        {
            "name": "Território Urbano de Nova Fortaleza",
            "polygon": coast_pts + [[-38.496, -3.770], [-38.590, -3.770]],
            "fill_color": land_color,
        },
        # Oceano Atlântico profundo
        {
            "name": "Oceano Atlântico",
            "polygon": [[-38.590, -3.698], [-38.496, -3.698]] + list(reversed(coast_pts)),
            "fill_color": deep_ocean,
        },
        # Plataforma costeira rasa / arrebentação
        {
            "name": "Recifes Costeiros da Orla",
            "polygon": coast_pts + reef_north_pts,
            "fill_color": coastal_reef,
        },
        # Faixa de areia da Beira-Mar e Praia de Iracema
        {
            "name": "Faixa de Praia & Calçadão",
            "polygon": coast_pts + beach_south_pts,
            "fill_color": sand_color,
        },
        # Parque Ecológico Leste (inspirado no Parque do Cocó)
        {
            "name": "Parque Ecológico do Rio Leste",
            "polygon": [
                [-38.5115, -3.7240],
                [-38.5020, -3.7240],
                [-38.5005, -3.7600],
                [-38.5105, -3.7600],
            ],
            "fill_color": park_color,
        },
        # Reserva Verde do Açude Santo Anastácio (entre Pici e Campus)
        {
            "name": "Bosque Santo Anastácio",
            "polygon": _oval_polygon(-38.5650, -3.7458, 0.0110, 0.0034, tilt_rad=-0.08),
            "fill_color": park_color,
        },
        # Açude Santo Anastácio
        {
            "name": "Açude Santo Anastácio",
            "polygon": _oval_polygon(-38.5650, -3.7458, 0.0085, 0.0020, tilt_rad=-0.08),
            "fill_color": water_inland,
        },
        # Parque e Lagoa de Porangabussu
        {
            "name": "Parque da Lagoa de Porangabussu",
            "polygon": _oval_polygon(-38.5430, -3.7498, 0.0052, 0.0028, tilt_rad=0.18),
            "fill_color": park_color,
        },
        {
            "name": "Lagoa de Porangabussu",
            "polygon": _oval_polygon(-38.5430, -3.7498, 0.0038, 0.0018, tilt_rad=0.18),
            "fill_color": water_inland,
        },
        # Passeio Público & Praça Central
        {
            "name": "Passeio Atlântico & Praça do Relógio",
            "polygon": _rect_polygon(-38.5285, -3.7288, -38.5235, -3.7242),
            "fill_color": park_color,
        },
    ]

    # Espigões da Beira-Mar e Ponte dos Navegantes (Ponte dos Ingleses)
    for pier_name, pier_lon, length_lat in (
        ("Ponte dos Navegantes (Iracema)", -38.5295, 0.0032),
        ("Espigão Oeste (Rui Barbosa)", -38.5210, 0.0040),
        ("Espigão Central (Náutico)", -38.5125, 0.0044),
        ("Molhe da Ponta Leste", -38.5015, 0.0050),
    ):
        base_lat = coastline_lat(pier_lon) - 0.0002
        surfaces.append({
            "name": pier_name,
            "polygon": _rect_polygon(pier_lon - 0.00035, base_lat, pier_lon + 0.00035, base_lat + length_lat),
            "fill_color": pier_color,
        })

    # Contornos sutis de cada distrito operacional
    zones: list[dict[str, Any]] = []
    for district in DISTRICTS.values():
        r, g, b = district.zone_rgb
        zones.append({
            "slug": district.slug,
            "name": district.name,
            "subtitle": district.subtitle,
            "polygon": _rect_polygon(
                district.lon_min, district.lat_min, district.lon_max, district.lat_max
            ),
            "fill_color": [r, g, b, 22 if dark_mode else 34],
            "line_color": [r, g, b, 135],
        })

    # Malha viária arterial + Riacho Pajeú
    road_main = [78, 95, 122, 220] if dark_mode else [120, 130, 145, 220]
    road_avenue = [245, 190, 66, 200] if dark_mode else [217, 119, 6, 210]
    stream_color = [38, 148, 212, 220]

    roads: list[dict[str, Any]] = [
        {
            "name": "Av. Beira-Mar Costa do Sol",
            "path": [[lon, coastline_lat(lon) - 0.0012] for lon in sample_lons[3:-2]],
            "color": road_avenue,
            "width": 26,
        },
        {
            "name": "Av. Mister Hull (Eixo Oeste)",
            "path": [[-38.578, -3.7355], [-38.555, -3.7365], [-38.536, -3.7320], [-38.525, -3.7275]],
            "color": road_avenue,
            "width": 24,
        },
        {
            "name": "Av. da Universidade (Corredor Cultural)",
            "path": [[-38.525, -3.7275], [-38.538, -3.7375], [-38.546, -3.7485], [-38.562, -3.7540]],
            "color": road_avenue,
            "width": 22,
        },
        {
            "name": "Av. Aguanambi (Eixo Médico-Hospitalar)",
            "path": [[-38.524, -3.7265], [-38.523, -3.7380], [-38.522, -3.7555]],
            "color": road_avenue,
            "width": 22,
        },
        {
            "name": "Anel Interbairros Sul",
            "path": [[-38.574, -3.7535], [-38.552, -3.7530], [-38.534, -3.7515], [-38.512, -3.7490]],
            "color": road_main,
            "width": 20,
        },
        {
            "name": "Corredor Perimetral Oeste",
            "path": [[-38.566, -3.7160], [-38.566, -3.7340], [-38.566, -3.7580]],
            "color": road_main,
            "width": 18,
        },
        {
            "name": "Riacho Pajeú Revitalizado",
            "path": [[-38.5295, -3.7395], [-38.5272, -3.7330], [-38.5250, -3.7260], [-38.5238, coastline_lat(-38.5238)]],
            "color": stream_color,
            "width": 16,
        },
    ]

    # Edifícios 2.5D procedurais determinísticos por quadra de cada distrito
    buildings: list[dict[str, Any]] = []
    for district in DISTRICTS.values():
        lon_span = district.lon_max - district.lon_min
        lat_span = district.lat_max - district.lat_min
        cell_w = lon_span / district.grid_cols
        cell_h = lat_span / district.grid_rows

        for row in range(district.grid_rows):
            for col in range(district.grid_cols):
                key = f"bldg:{district.slug}:{row}:{col}"
                roll = _stable_unit_float(key)
                if roll < 0.16:
                    # Preserva praças e respiros urbanos entre quadras
                    continue

                c_lon = district.lon_min + (col + 0.5) * cell_w
                c_lat = district.lat_min + (row + 0.5) * cell_h

                # Evita construir sobre a Lagoa de Porangabussu ou fora da linha de costa
                if math.hypot(c_lon - (-38.5430), c_lat - (-3.7498)) < 0.0044:
                    continue
                if c_lat >= coastline_lat(c_lon) - 0.0018:
                    continue

                half_w = cell_w * (0.24 + 0.12 * _stable_unit_float(key + ":w"))
                half_h = cell_h * (0.24 + 0.12 * _stable_unit_float(key + ":h"))

                # Gradiente vertical: prédios mais altos próximos à orla no Centro
                coastal_bonus = 1.0
                if district.slug == "centro":
                    coastal_bonus = 0.55 + 0.75 * ((row + 1) / district.grid_rows)

                height = int(
                    (district.base_height_m + (district.max_height_m - district.base_height_m) * _stable_unit_float(key + ":z"))
                    * coastal_bonus
                )
                r, g, b = district.zone_rgb
                if dark_mode:
                    fill = [
                        min(255, int(28 + r * 0.24)),
                        min(255, int(38 + g * 0.24)),
                        min(255, int(56 + b * 0.26)),
                        225,
                    ]
                else:
                    fill = [
                        min(255, int(188 + r * 0.18)),
                        min(255, int(194 + g * 0.16)),
                        min(255, int(204 + b * 0.16)),
                        235,
                    ]

                buildings.append({
                    "name": f"Quadra {district.name} ({row + 1}-{col + 1})",
                    "district": district.name,
                    "height": height,
                    "polygon": _rect_polygon(c_lon - half_w, c_lat - half_h, c_lon + half_w, c_lat + half_h),
                    "fill_color": fill,
                })

    # Marcos arquitetônicos icônicos de Nova Fortaleza
    landmarks_3d = (
        ("Paço Digital (Hub Central & Gateway)", "Centro", CENTRAL_HUB_LON, CENTRAL_HUB_LAT, 0.0009, 0.0008, 132, [56, 189, 248, 245]),
        ("Centro Cultural Dragão das Artes", "Centro", -38.5288, -3.7228, 0.0011, 0.0007, 36, [239, 68, 68, 235]),
        ("Arena Benfica (Estádio Urbano)", "Benfica", -38.5365, -3.7422, 0.0013, 0.0010, 30, [250, 204, 21, 225]),
        ("Torre Solar do Parque Tecnológico", "Campus", -38.5645, -3.7525, 0.0009, 0.0009, 68, [59, 130, 246, 235]),
        ("Hospital Metropolitano Central", "Hospital", -38.5225, -3.7475, 0.0014, 0.0010, 86, [20, 184, 166, 240]),
    )
    for lm_name, lm_dist, lon, lat, hw, hh, height, color in landmarks_3d:
        buildings.append({
            "name": lm_name,
            "district": lm_dist,
            "height": height,
            "polygon": _rect_polygon(lon - hw, lat - hh, lon + hw, lat + hh),
            "fill_color": color,
        })

    labels: list[dict[str, Any]] = [
        {
            "text": d.name.upper(),
            "coordinates": [d.center_lon, d.center_lat],
            "size": 13,
            "color": [226, 232, 240, 235] if dark_mode else [15, 23, 42, 235],
        }
        for d in DISTRICTS.values()
    ] + [
        {
            "text": "OCEANO ATLÂNTICO · ORLA COSTA DO SOL",
            "coordinates": [-38.5380, -3.7110],
            "size": 12,
            "color": [125, 211, 252, 210] if dark_mode else [3, 105, 161, 220],
        },
        {
            "text": "AÇUDE SANTO ANASTÁCIO",
            "coordinates": [-38.5650, -3.7458],
            "size": 10,
            "color": [186, 230, 253, 215] if dark_mode else [12, 74, 110, 225],
        },
        {
            "text": "LAGOA DE PORANGABUSSU",
            "coordinates": [-38.5430, -3.7498],
            "size": 10,
            "color": [186, 230, 253, 215] if dark_mode else [12, 74, 110, 225],
        },
    ]

    return {
        "surfaces": surfaces,
        "zones": zones,
        "roads": roads,
        "buildings": buildings,
        "labels": labels,
    }


def locate_sensor(device_id: str, device_type: int, index_in_group: int, group_size: int) -> tuple[float, float]:
    """Calcula coordenadas (lon, lat) determinísticas, em terra firme e sem colisão."""
    slug = resolve_district_slug(device_id)
    district = get_district(slug)

    # Offset angular por família evita que um poste, câmera e semáforo de mesmo
    # ordinal caiam exatamente no mesmo pixel dentro do bairro.
    family_slot = int(device_type) % 8
    margin_lon = (district.lon_max - district.lon_min) * 0.11
    margin_lat = (district.lat_max - district.lat_min) * 0.12
    usable_lon = (district.lon_max - district.lon_min) - 2.0 * margin_lon
    usable_lat = (district.lat_max - district.lat_min) - 2.0 * margin_lat

    cols = max(2, math.ceil(math.sqrt(max(1, group_size) * 1.4)))
    rows = max(1, math.ceil(max(1, group_size) / cols))
    col = index_in_group % cols
    row = index_in_group // cols

    u_base = (col + 0.5) / cols
    v_base = (row + 0.5) / rows

    # Deslocamento determinístico suave por família + hash do device_id
    family_angle = (2.0 * math.pi * family_slot) / 7.0
    jitter_u = 0.055 * math.cos(family_angle) + (_stable_unit_float(device_id + ":lon") - 0.5) * 0.045
    jitter_v = 0.055 * math.sin(family_angle) + (_stable_unit_float(device_id + ":lat") - 0.5) * 0.045

    u = min(0.96, max(0.04, u_base + jitter_u))
    v = min(0.96, max(0.04, v_base + jitter_v))

    lon = district.lon_min + margin_lon + u * usable_lon
    lat = district.lat_min + margin_lat + v * usable_lat

    # Se cair dentro da Lagoa de Porangabussu, desloca para a margem urbanizada
    dlon = lon - (-38.5430)
    dlat = lat - (-3.7498)
    if (dlon / 0.0042) ** 2 + (dlat / 0.0021) ** 2 < 1.0:
        angle = math.atan2(dlat, dlon)
        lon = -38.5430 + math.cos(angle) * 0.0046
        lat = -3.7498 + math.sin(angle) * 0.0024

    # Garantia estrita de permanecer em terra firme ao sul da linha de costa
    max_safe_lat = coastline_lat(lon) - 0.0016
    lat = min(lat, max_safe_lat)

    return round(lon, 6), round(lat, 6)


def enrich_devices_for_map(
    devices: Iterable[Mapping[str, Any]],
    *,
    selected_device_id: str | None = None,
    metric_overlay: Mapping[str, float] | None = None,
    metric_unit: str = "",
    metric_label: str = "",
) -> list[dict[str, Any]]:
    """Enriquece a lista de dispositivos com coordenadas, cores 2.5D, elevação e textos de tooltip."""
    grouped: dict[tuple[str, int], list[Mapping[str, Any]]] = {}
    ordered_devices = sorted(devices, key=lambda item: str(item.get("device_id", "")))
    for dev in ordered_devices:
        slug = resolve_district_slug(str(dev["device_id"]))
        dtype = int(dev.get("type", 0))
        grouped.setdefault((slug, dtype), []).append(dev)

    overlay_values = [
        float(v) for v in (metric_overlay or {}).values() if math.isfinite(float(v))
    ]
    min_val = min(overlay_values) if overlay_values else 0.0
    max_val = max(overlay_values) if overlay_values else 1.0
    val_span = max(1e-6, max_val - min_val)

    rows: list[dict[str, Any]] = []
    for (slug, dtype), members in grouped.items():
        district = get_district(slug)
        meta = FAMILY_META.get(dtype, {
            "label": "Dispositivo Urbano",
            "language": "N/A",
            "icon": "📡",
            "color": [148, 163, 184],
            "base_elevation": 80,
            "default_metric": "state",
        })

        for idx, dev in enumerate(members):
            device_id = str(dev["device_id"])
            status = int(dev.get("status", pb.STATUS_UNKNOWN))
            lon, lat = locate_sensor(device_id, dtype, idx, len(members))
            is_selected = device_id == selected_device_id

            if status == pb.STATUS_ON:
                base_rgb = list(meta["color"])
                status_text = "ONLINE"
                elevation = int(meta["base_elevation"])
            elif status == pb.STATUS_OFF:
                base_rgb = [115, 125, 140]
                status_text = "OFFLINE"
                elevation = 28
            else:
                base_rgb = [239, 68, 68]
                status_text = "FALHA"
                elevation = 115

            metric_display = "Sem métrica projetada"
            raw_metric_value: float | None = None
            if metric_overlay is not None and device_id in metric_overlay:
                candidate = float(metric_overlay[device_id])
                if math.isfinite(candidate):
                    raw_metric_value = candidate
                    normalized = (candidate - min_val) / val_span if len(overlay_values) > 1 else 0.65
                    elevation = int(45 + normalized * 185)
                    unit_suffix = f" {metric_unit}" if metric_unit else ""
                    prefix = f"{metric_label}: " if metric_label else ""
                    metric_display = f"{prefix}{candidate:.2f}{unit_suffix}"

            if is_selected:
                elevation = max(elevation + 45, 145)

            alpha = 255 if (status == pb.STATUS_ON or is_selected) else 185
            controllable = bool(dev.get("is_controllable", False))
            endpoint = (
                f"{dev.get('ip_address', 'N/A')}:{dev.get('control_port', 0)}"
                if controllable
                else f"{dev.get('ip_address', 'N/A')} (Somente UDP)"
            )

            rows.append({
                "device_id": device_id,
                "type": dtype,
                "status": status,
                "status_text": status_text,
                "district_slug": slug,
                "district_name": district.name,
                "family_label": f"{meta['icon']} {meta['label']}",
                "language": meta["language"],
                "default_metric": meta["default_metric"],
                "is_controllable": controllable,
                "control_text": "Controlável via TCP" if controllable else "Contínuo (UDP)",
                "endpoint": endpoint,
                "lon": lon,
                "lat": lat,
                "coordinates": [lon, lat],
                "hub_coordinates": [CENTRAL_HUB_LON, CENTRAL_HUB_LAT],
                "fill_color": [*base_rgb, alpha],
                "halo_color": [255, 255, 255, 240] if is_selected else [*base_rgb, 75],
                "halo_radius": 92 if is_selected else (54 if status == pb.STATUS_ON else 26),
                "elevation": elevation,
                "is_selected": is_selected,
                "metric_value": raw_metric_value,
                "metric_display": metric_display,
            })

    rows.sort(key=lambda r: r["device_id"])
    return rows


def extract_selected_device_id(selection_state: Any) -> str | None:
    """Extrai o ``device_id`` clicado a partir do retorno de ``st.pydeck_chart``."""
    if selection_state is None:
        return None
    selection = getattr(selection_state, "selection", selection_state)
    if selection is None:
        return None
    objects = getattr(selection, "objects", None)
    if objects is None and isinstance(selection, Mapping):
        objects = selection.get("objects")
    if not isinstance(objects, Mapping):
        return None
    for layer_key in ("sensors", "sensor_halos"):
        items = objects.get(layer_key)
        if items and isinstance(items, list):
            first = items[0]
            if isinstance(first, Mapping) and first.get("device_id"):
                return str(first["device_id"])
    return None


def build_city_deck(
    sensor_rows: list[dict[str, Any]],
    *,
    view_state: Mapping[str, float],
    dark_mode: bool = True,
    show_buildings: bool = True,
    show_hub_links: bool = True,
    show_labels: bool = True,
) -> pdk.Deck:
    """Monta a cena 2.5D completa em Deck.gl sem dependência de tiles externos."""
    geo = build_base_geography(dark_mode=dark_mode)
    layers: list[pdk.Layer] = [
        pdk.Layer(
            "PolygonLayer",
            id="base_surfaces",
            data=geo["surfaces"],
            get_polygon="polygon",
            get_fill_color="fill_color",
            stroked=False,
            extruded=False,
            pickable=False,
        ),
        pdk.Layer(
            "PolygonLayer",
            id="district_zones",
            data=geo["zones"],
            get_polygon="polygon",
            get_fill_color="fill_color",
            get_line_color="line_color",
            line_width_min_pixels=1,
            stroked=True,
            extruded=False,
            pickable=False,
        ),
        pdk.Layer(
            "PathLayer",
            id="urban_roads",
            data=geo["roads"],
            get_path="path",
            get_color="color",
            get_width="width",
            width_scale=1,
            width_min_pixels=2,
            cap_rounded=True,
            joint_rounded=True,
            pickable=False,
        ),
    ]

    if show_buildings:
        layers.append(
            pdk.Layer(
                "PolygonLayer",
                id="buildings_25d",
                data=geo["buildings"],
                get_polygon="polygon",
                get_elevation="height",
                get_fill_color="fill_color",
                get_line_color=[148, 163, 184, 70] if dark_mode else [71, 85, 105, 65],
                extruded=True,
                wireframe=True,
                pickable=False,
            )
        )

    if show_hub_links and sensor_rows:
        active_links = [
            row for row in sensor_rows
            if row["status"] == pb.STATUS_ON or row["is_selected"]
        ]
        if active_links:
            layers.append(
                pdk.Layer(
                    "ArcLayer",
                    id="hub_links",
                    data=active_links,
                    get_source_position="coordinates",
                    get_target_position="hub_coordinates",
                    get_source_color="fill_color",
                    get_target_color=[56, 189, 248, 200],
                    get_width=2.5,
                    get_height=0.32,
                    pickable=False,
                )
            )

    # Núcleo Central (Paço Digital: Gateway + Hubs)
    layers.append(
        pdk.Layer(
            "ScatterplotLayer",
            id="central_hub_beacon",
            data=[{
                "coordinates": [CENTRAL_HUB_LON, CENTRAL_HUB_LAT],
                "name": "Paço Digital — Gateway & Hubs",
            }],
            get_position="coordinates",
            get_fill_color=[56, 189, 248, 95],
            get_line_color=[125, 211, 252, 245],
            get_radius=135,
            stroked=True,
            line_width_min_pixels=2,
            pickable=False,
        )
    )

    if sensor_rows:
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                id="sensor_halos",
                data=sensor_rows,
                get_position="coordinates",
                get_fill_color="halo_color",
                get_radius="halo_radius",
                stroked=True,
                get_line_color="fill_color",
                line_width_min_pixels=1,
                pickable=True,
            )
        )
        layers.append(
            pdk.Layer(
                "ColumnLayer",
                id="sensors",
                data=sensor_rows,
                get_position="coordinates",
                get_elevation="elevation",
                elevation_scale=1,
                radius=34,
                disk_resolution=12,
                get_fill_color="fill_color",
                extruded=True,
                pickable=True,
                auto_highlight=True,
                highlight_color=[255, 255, 255, 230],
            )
        )

    if show_labels:
        layers.append(
            pdk.Layer(
                "TextLayer",
                id="district_labels",
                data=geo["labels"],
                get_position="coordinates",
                get_text="text",
                get_size="size",
                get_color="color",
                get_angle=0,
                get_text_anchor="'middle'",
                get_alignment_baseline="'center'",
                billboard=True,
                pickable=False,
            )
        )

    deck_view = pdk.ViewState(
        longitude=float(view_state["longitude"]),
        latitude=float(view_state["latitude"]),
        zoom=float(view_state["zoom"]),
        pitch=float(view_state["pitch"]),
        bearing=float(view_state["bearing"]),
        min_zoom=12.0,
        max_zoom=16.8,
    )

    tooltip = {
        "html": (
            "<div style='font-family:system-ui,sans-serif;padding:4px 6px;'>"
            "<div style='font-weight:700;font-size:13px;margin-bottom:3px;'>{family_label}</div>"
            "<div><b>ID:</b> <code>{device_id}</code> ({language})</div>"
            "<div><b>Bairro:</b> {district_name}</div>"
            "<div><b>Status:</b> {status_text} · {control_text}</div>"
            "<div><b>Leitura:</b> {metric_display}</div>"
            "<div style='font-size:11px;opacity:0.8;margin-top:3px;'>Clique na torre para inspecionar ou atuar</div>"
            "</div>"
        ),
        "style": {
            "backgroundColor": "#0f172a" if dark_mode else "#f8fafc",
            "color": "#f8fafc" if dark_mode else "#0f172a",
            "border": "1px solid #38bdf8",
            "borderRadius": "8px",
        },
    }

    return pdk.Deck(
        layers=layers,
        initial_view_state=deck_view,
        map_style=None,
        tooltip=tooltip,
    )

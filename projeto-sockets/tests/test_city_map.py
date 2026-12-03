"""Regressões da cartografia 2.5D, posicionamento de sensores e serialização Pydeck."""

from __future__ import annotations

import json
import math
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

CLIENT_DIR = Path(__file__).resolve().parents[1] / "client"
sys.path.insert(0, str(CLIENT_DIR))

import messages_pb2 as pb
from city_map import (
    CAMERA_PRESETS,
    DISTRICTS,
    build_base_geography,
    build_city_deck,
    build_reference_fleet,
    coastline_lat,
    enrich_devices_for_map,
    extract_selected_device_id,
)


class CityMapDigitalTwinTests(unittest.TestCase):
    def test_reference_fleet_covers_66_devices_seven_families_and_six_districts(self) -> None:
        fleet = build_reference_fleet()
        self.assertEqual(len(fleet), 66)
        self.assertEqual(len({d["device_id"] for d in fleet}), 66)
        self.assertEqual(len({d["type"] for d in fleet}), 7)

        enriched = enrich_devices_for_map(fleet)
        self.assertEqual(len(enriched), 66)
        self.assertEqual({r["district_slug"] for r in enriched}, set(DISTRICTS.keys()))
        # Nenhum par de sensores compartilha exatamente o mesmo ponto (lon, lat)
        self.assertEqual(len({(r["lon"], r["lat"]) for r in enriched}), 66)

    def test_sensors_and_buildings_remain_on_land_south_of_coastline(self) -> None:
        enriched = enrich_devices_for_map(build_reference_fleet())
        for row in enriched:
            self.assertLess(
                row["lat"],
                coastline_lat(row["lon"]),
                f"{row['device_id']} caiu ao norte da linha de costa",
            )
            # Fora do núcleo aquático da Lagoa de Porangabussu
            dlon = (row["lon"] - (-38.5430)) / 0.0038
            dlat = (row["lat"] - (-3.7498)) / 0.0018
            self.assertGreaterEqual(dlon * dlon + dlat * dlat, 1.0)

        geo_dark = build_base_geography(dark_mode=True)
        geo_light = build_base_geography(dark_mode=False)
        self.assertGreater(len(geo_dark["buildings"]), 50)
        self.assertEqual(len(geo_dark["buildings"]), len(geo_light["buildings"]))
        for bldg in geo_dark["buildings"]:
            self.assertGreater(bldg["height"], 0)
            self.assertEqual(len(bldg["polygon"]), 4)

    def test_unknown_sector_and_large_fleet_use_expansion_district_deterministically(self) -> None:
        custom = [
            {
                "device_id": f"custom_aldeota_{i:02d}",
                "type": pb.DEVICE_TYPE_CAMERA,
                "status": pb.STATUS_ON if i % 2 == 0 else pb.STATUS_OFF,
                "ip_address": "127.0.0.1",
                "control_port": 5010,
                "is_controllable": True,
            }
            for i in range(1, 25)
        ]
        first = enrich_devices_for_map(custom)
        second = enrich_devices_for_map(reversed(custom))
        self.assertEqual(first, second)
        self.assertTrue(all(r["district_slug"] == "expansao" for r in first))
        self.assertEqual(len({(r["lon"], r["lat"]) for r in first}), 24)

    def test_metric_overlay_selection_and_offline_pydeck_serialization(self) -> None:
        fleet = build_reference_fleet()[:4]
        target = fleet[0]["device_id"]
        overlay = {fleet[0]["device_id"]: 10.0, fleet[1]["device_id"]: 90.0, fleet[2]["device_id"]: math.nan}

        rows = enrich_devices_for_map(
            fleet,
            selected_device_id=target,
            metric_overlay=overlay,
            metric_unit="C",
            metric_label="temperature",
        )
        by_id = {r["device_id"]: r for r in rows}
        self.assertTrue(by_id[target]["is_selected"])
        self.assertIn("10.00 C", by_id[target]["metric_display"])
        self.assertGreater(by_id[fleet[1]["device_id"]]["elevation"], 150)
        self.assertEqual(by_id[fleet[2]["device_id"]]["metric_display"], "Sem métrica projetada")

        deck = build_city_deck(
            rows,
            view_state=CAMERA_PRESETS["🏙️ Visão Geral (Nova Fortaleza)"],
            dark_mode=True,
            show_buildings=True,
            show_hub_links=True,
            show_labels=True,
        )
        serialized = json.loads(deck.to_json())
        self.assertIsNone(serialized.get("mapStyle"))
        layer_ids = {layer["id"] for layer in serialized["layers"]}
        self.assertTrue({"base_surfaces", "buildings_25d", "hub_links", "sensors"}.issubset(layer_ids))

    def test_extract_selected_device_id_handles_pydeck_state_and_empty_inputs(self) -> None:
        self.assertIsNone(extract_selected_device_id(None))
        self.assertIsNone(extract_selected_device_id(SimpleNamespace(selection=SimpleNamespace(objects={}))))

        mock_state = SimpleNamespace(
            selection=SimpleNamespace(objects={"sensors": [{"device_id": "water_centro_01"}]})
        )
        self.assertEqual(extract_selected_device_id(mock_state), "water_centro_01")

        dict_state = {"objects": {"sensor_halos": [{"device_id": "poste_benfica_02"}]}}
        self.assertEqual(extract_selected_device_id(dict_state), "poste_benfica_02")


if __name__ == "__main__":
    unittest.main()

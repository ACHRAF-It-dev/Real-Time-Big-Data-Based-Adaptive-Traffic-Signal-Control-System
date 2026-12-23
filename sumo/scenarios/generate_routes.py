"""Create the same cars for fixed and adaptive runs: 3 scenarios x 3 seeds."""
import random
import xml.etree.ElementTree as ET
from pathlib import Path

import sumolib
import yaml

ROOT = Path(__file__).resolve().parents[2]
NET = ROOT / "sumo/network/izmit_corridor.net.xml"
OUT = ROOT / "sumo/scenarios"


def find_route(net, start, end):
    path, _ = net.getOptimalPath(net.getEdge(start), net.getEdge(end), fastest=True)
    if path is None:
        raise ValueError(f"No route {start} -> {end}")
    return " ".join(edge.getID() for edge in path)


def rate_at(second, name, flow, scenario):
    """Cars per second for one flow at this moment."""
    rate = flow["vph"] / 3600
    if scenario and scenario["begin"] <= second < scenario["end"]:
        rate *= scenario.get("multiply", {}).get(name, 1.0)
    return rate


def make_departures(cfg, scenario, seed):
    rng = random.Random(seed)
    cars = []
    for second in range(cfg["sim_duration_sec"]):
        for name, flow in cfg["flows"].items():
            if rng.random() < rate_at(second, name, flow, scenario):
                cars.append((second, name))
    return cars


def write_xml(root, path):
    ET.indent(root)
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)


def write_routes(cfg, routes, scenario, cars, path):
    root = ET.Element("routes")
    ET.SubElement(root, "vType", id="car", **{k: str(v) for k, v in cfg["vehicle"].items()})
    for name, edges in routes.items():
        ET.SubElement(root, "route", id=name, edges=edges)

    trips = [(sec, f"{name}_{i}", name) for i, (sec, name) in enumerate(cars)]
    blocked = scenario.get("blocked_lane")
    if blocked:
        trips.append((scenario["begin"], "incident", None))

    for second, veh_id, name in sorted(trips, key=lambda t: t[0]):
        if veh_id == "incident":
            edge = blocked["lane"].rsplit("_", 1)[0]
            veh = ET.SubElement(root, "vehicle", id=veh_id, type="car", depart=str(second),
                                departLane=blocked["lane"].rsplit("_", 1)[1],
                                departPos="0", departSpeed="0")
            ET.SubElement(veh, "route", edges=edge)
            ET.SubElement(veh, "stop", lane=blocked["lane"], endPos=str(blocked["position"]),
                          until=str(scenario["end"]))
        else:
            ET.SubElement(root, "vehicle", id=veh_id, type="car", route=name, depart=str(second),
                          departLane="best", departSpeed="max")
    write_xml(root, path)


def write_config(cfg, seed, path):
    root = ET.Element("configuration")
    files = ET.SubElement(root, "input")
    ET.SubElement(files, "net-file", value="../../network/izmit_corridor.net.xml")
    ET.SubElement(files, "route-files", value=f"routes_seed{seed}.rou.xml")
    ET.SubElement(files, "additional-files", value="../../network/tls_plans.add.xml")
    write_xml(root, path)


def main():
    cfg = yaml.safe_load((ROOT / "config/scenarios.yaml").read_text(encoding="utf-8"))
    net = sumolib.net.readNet(str(NET))
    routes = {n: find_route(net, f["from"], f["to"]) for n, f in cfg["flows"].items()}

    for scenario_id, scenario in cfg["scenarios"].items():
        folder = OUT / scenario_id.lower()
        folder.mkdir(parents=True, exist_ok=True)
        for seed in cfg["seeds"]:
            cars = make_departures(cfg, scenario, seed)
            write_routes(cfg, routes, scenario, cars, folder / f"routes_seed{seed}.rou.xml")
            write_config(cfg, seed, folder / f"sim_seed{seed}.sumocfg")
            print(f"{scenario_id:<14} seed={seed:<5} cars={len(cars)}")


if __name__ == "__main__":
    main()
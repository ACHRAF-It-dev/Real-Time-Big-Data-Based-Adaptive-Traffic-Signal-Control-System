"""Build signal plans for K1-K3 from the phases SUMO already checked as safe."""
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
NET = ROOT / "sumo/network/izmit_corridor.net.xml"
OUT = ROOT / "sumo/network/tls_plans.add.xml"


def load_yaml(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def link_edges(net, tls_id):
    """Signal position in the state string -> edge the cars come from."""
    return {
        int(c.get("linkIndex")): c.get("from")
        for c in net.findall("connection")
        if c.get("tl") == tls_id
    }


def phase_group(state, links, main_edges):
    """'main' or 'side' for a green phase, None for yellow and all-red."""
    if "y" in state or "G" not in state:
        return None
    green = [links[i] for i, s in enumerate(state) if s in "Gg"]
    main = sum(edge in main_edges for edge in green)
    return "main" if main > len(green) / 2 else "side"


def split_green(base, total, min_green):
    """Share total seconds between phases, in proportion to their base length."""
    result = [max(min_green, round(total * b / sum(base))) for b in base]
    longest = result.index(max(result))
    result[longest] += total - sum(result)
    return result


def build_plan(phases, groups, plan, min_green):
    durations = [round(float(p.get("duration"))) for p in phases]
    lost = sum(d for d, g in zip(durations, groups) if g is None)
    green = plan["cycle_sec"] - lost
    main_total = round(green * plan["main_share"])
    for group, total in (("main", main_total), ("side", green - main_total)):
        idx = [i for i, g in enumerate(groups) if g == group]
        for i, sec in zip(idx, split_green([durations[i] for i in idx], total, min_green)):
            durations[i] = sec
    if min(d for d, g in zip(durations, groups) if g) < min_green:
        raise ValueError("cycle_sec is too short for min_green_sec")
    return durations


def main():
    net = ET.parse(NET).getroot()
    intersections = load_yaml(ROOT / "config/intersections.yaml")["intersections"]
    cfg = load_yaml(ROOT / "config/signal_plans.yaml")
    out = ET.Element("additional")

    for name, meta in intersections.items():
        tls_id = meta["osm_tls_id"]
        logic = next(t for t in net.findall("tlLogic") if t.get("id") == tls_id)
        phases = logic.findall("phase")
        links = link_edges(net, tls_id)
        groups = [phase_group(p.get("state"), links, meta["main_edges"]) for p in phases]

        for plan_id, plan in cfg["plans"].items():
            durations = build_plan(phases, groups, plan, cfg["min_green_sec"])
            tl = ET.SubElement(out, "tlLogic", id=tls_id, type="static",
                               programID=plan_id, offset="0")
            for phase, sec in zip(phases, durations):
                ET.SubElement(tl, "phase", duration=str(sec), state=phase.get("state"))
            main_sec = sum(d for d, g in zip(durations, groups) if g == "main")
            side_sec = sum(d for d, g in zip(durations, groups) if g == "side")
            print(f"{name} {plan_id:<15} cycle={sum(durations):>3}s "
                  f"main={main_sec:>2}s side={side_sec:>2}s")

    ET.indent(out)
    ET.ElementTree(out).write(OUT, encoding="utf-8", xml_declaration=True)


if __name__ == "__main__":
    main()
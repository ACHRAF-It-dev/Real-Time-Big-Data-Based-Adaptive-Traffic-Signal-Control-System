import sys
import sumolib

net = sumolib.net.readNet(sys.argv[1])

for tls in net.getTrafficLights():
    print(f"\nTLS: {tls.getID()}")
    for edge in sorted(tls.getEdges(), key=lambda e: e.getID()):
        print(f"  {edge.getID():<22} полос: {edge.getLaneNumber()}  "
              f"длина: {edge.getLength():>6.0f} м  {edge.getName()}")
package mesh

import rego.v1

deny contains msg if {
	some entry in input
	doc := entry.contents
	doc.kind == "NetworkPolicy"
	some rule in object.get(doc.spec, "ingress", [])
	some peer in object.get(rule, "from", [])
	not peer.ipBlock
	count(object.get(rule, "ports", [])) > 0
	not admits_hbone(rule)
	msg := sprintf("NetworkPolicy %s: ingress peers on app ports must also admit 15008/TCP for ambient HBONE traffic", [doc.metadata.name])
}

admits_hbone(rule) if {
	some port in rule.ports
	port.port == 15008
}

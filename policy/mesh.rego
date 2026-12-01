package mesh

import rego.v1

deny contains msg if {
	some entry in input
	doc := entry.contents
	doc.kind == "NetworkPolicy"
	some rule in object.get(doc.spec, "ingress", [])
	peer_rule(rule, "from")
	msg := sprintf("NetworkPolicy %s: ingress peers on app ports must also admit 15008/TCP for ambient HBONE traffic", [doc.metadata.name])
}

deny contains msg if {
	some entry in input
	doc := entry.contents
	doc.kind == "NetworkPolicy"
	some rule in object.get(doc.spec, "egress", [])
	peer_rule(rule, "to")
	not dns_only(rule)
	msg := sprintf("NetworkPolicy %s: egress to peers on app ports must also allow 15008/TCP for ambient HBONE traffic", [doc.metadata.name])
}

peer_rule(rule, side) if {
	some peer in object.get(rule, side, [])
	not peer.ipBlock
	count(object.get(rule, "ports", [])) > 0
	not admits_hbone(rule)
}

admits_hbone(rule) if {
	some port in rule.ports
	port.port == 15008
}

dns_only(rule) if {
	every port in rule.ports {
		port.port == 53
	}
}

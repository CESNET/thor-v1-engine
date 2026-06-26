package thormotor

// šablona uzlu (služby, krabičky)
#Node: {
	type: string
	inputs: {...}
	outputs?: {...}
}

#Collector: #Node & {}

#Classifier: #Node & {
	constants?: {
		[string]: number
	}
}

// katalog krabiček
#Registry: {
	ZoneCollector: #Collector & {
		type: "ZoneCollector"
		inputs: domain: string
		outputs?: {domain: string, zone_result: string}
	}

	DNSCollector: #Collector & {
		type: "DNSCollector"
		inputs: domain: string
		outputs?: {dns_result: string, resolved_ips: [...string]}
	}

	RDAPDNCollector: #Collector & {
		type: "RDAPDNCollector"
		inputs: domain: string
		outputs?: {rdap_domain_result: string}
	}

	WHOISCollector: #Collector & {
		type: "WHOISCollector"
		inputs: domain: string
		outputs?: {whois_result: string}
	}

	TLSCollector: #Collector & {
		type: "TLSCollector"
		inputs: target_ip: string
		outputs?: {tls_result: string}
	}

	HTMLCollector: #Collector & {
		type: "HTMLCollector"
		inputs: target_ip: string
		outputs?: {html: string}
	}

	SomeIPCollector: #Collector & {
		type: "SomeIPCollector"
		inputs: target_ip: string
		outputs?: {}
	}

	BlocklistFilter: #Classifier & {
		type: "BlocklistFilter"
		inputs: {
			domain: string
		}
		outputs?: {
			blocked: bool
		}
	}

	MagicClassifier: #Classifier & {
		type: "MagicClassifier"
		inputs: {
			dns_result:         string
			rdap_domain_result: string
		}
		outputs?: {
			probability: number
			label:       string
		}
		// constants: {
		// 	badnessThreshold: number
		// }
	}

	// ...
}

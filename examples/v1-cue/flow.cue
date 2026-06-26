package thormotor

#Flow: {
	// definice vstupního argumentu (doménové jméno)
	DN: string @tag(domain)

	// propojení uzlů
	nodes: {
		zone_collector: #Registry.ZoneCollector & {
			inputs: domain: DN
		}

		if zone_collector.outputs != _|_ {
			hybrid_analysis: #Registry.BlocklistFilter & {inputs: domain: DN}
			virus_total: #Registry.BlocklistFilter & {inputs: domain: DN}
		}

		rdap_dn_collector: #Registry.RDAPDNCollector & {
			inputs: domain: zone_collector.outputs.domain
		}

		if rdap_dn_collector.outputs == _|_ {
			whois_collector: #Registry.WHOISCollector & {
				inputs: domain: zone_collector.outputs.domain
			}
		}

		dns_collector: #Registry.DNSCollector & {
			inputs: domain: zone_collector.outputs.domain
		}

		if dns_collector.outputs != _|_ {
			// primární IP pro html a tls
			tls_collector: #Registry.TLSCollector & {inputs: target_ip: dns_collector.outputs.resolved_ips[0]}
			html_collector: #Registry.HTMLCollector & {inputs: target_ip: dns_collector.outputs.resolved_ips[0]}

			// pro všechny IP adresy
			ip_data_loops: {
				for _, ip_address in dns_collector.outputs.resolved_ips {
					// interpolace názvu ip adresou (výsledky pod klíči jako nerd_1.1.1.1, nerd_10.11.12.13)
					"nerd_\(ip_address)": #Registry.SomeIPCollector & {
						inputs: target_ip: ip_address
					}
					"geo_asn_\(ip_address)": #Registry.SomeIPCollector & {
						inputs: target_ip: ip_address
					}
					"rdap_ip_\(ip_address)": #Registry.SomeIPCollector & {
						inputs: target_ip: ip_address
					}
					"rtt_\(ip_address)": #Registry.SomeIPCollector & {
						inputs: target_ip: ip_address
					}
				}
			}
		}
	}

}

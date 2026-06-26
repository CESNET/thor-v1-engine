package thormotor

#Flow: {
	// definice vstupního argumentu (doménové jméno)
	DN: string

	// propojení uzlů
	nodes: {
		zone_collector: #Registry.ZoneCollector & {
			inputs: domain: DN
		}

		// Blocklist filter to quickly drop blocked domains
		if zone_collector.success {
			blocklist_filter: #Registry.BlocklistFilter & {
				inputs: domain: zone_collector.outputs.domain
			}
		}

		if zone_collector.success {
			hybrid_analysis: #Registry.HybridAnalysis & {inputs: domain: DN}
			kaspersky_tip: #Registry.KasperskyTip & {inputs: domain: DN}
			threat_fox: #Registry.ThreatFox & {inputs: domain: DN}
			virus_total: #Registry.VirusTotal & {inputs: domain: DN}
		}

		rdap_dn_collector: #Registry.RDAPDNCollector & {
			inputs: domain: zone_collector.outputs.domain
		}

		if !rdap_dn_collector.success {
			whois_collector: #Registry.WHOISCollector & {
				inputs: domain: zone_collector.outputs.domain
			}
		}

		dns_collector: #Registry.DNSCollector & {
			inputs: domain: zone_collector.outputs.domain
		}

		// Magic classifier for further analysis when not blocked
		if zone_collector.success && !blocklist_filter.blocked {
			magic_classifier: #Registry.MagicClassifier & {
				inputs: {
					dns_result:         dns_collector.outputs.dns_result
					rdap_domain_result: rdap_dn_collector.outputs.rdap_domain_result
				}
			}
		}

		if dns_collector.success {
			// primární IP pro html a tls
			tls_collector: #Registry.TLSCollector & {inputs: target_ip: dns_collector.outputs.resolved_ips[0]}
			html_collector: #Registry.HTMLCollector & {inputs: target_ip: dns_collector.outputs.resolved_ips[0]}

			// pro všechny IP adresy
			ip_data_loops: {
				for _, ip_address in dns_collector.outputs.resolved_ips {
					// interpolace názvu ip adresou (výsledky pod klíči jako nerd_1.1.1.1, nerd_10.11.12.13)
					"nerd_\(ip_address)": #Registry.NERDCollector & {
						inputs: target_ip: ip_address
					}
					"geo_asn_\(ip_address)": #Registry.GEOASNCollector & {
						inputs: target_ip: ip_address
					}
					"rdap_ip_\(ip_address)": #Registry.RDAPIPCollector & {
						inputs: target_ip: ip_address
					}
					"rtt_\(ip_address)": #Registry.RTTCollector & {
						inputs: target_ip: ip_address
					}
				}
			}
		}
	}
}

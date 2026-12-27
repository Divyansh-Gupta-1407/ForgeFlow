Alert rules live in Prometheus (docker/prometheus/rules.yml), not in Grafana.
This directory exists so Grafana's provisioning finds it (it logs an error
otherwise); YAML files placed here would provision Grafana-managed alerting.

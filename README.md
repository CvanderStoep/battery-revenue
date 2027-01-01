# Battery Revenue

Python-script om de financiële opbrengst van een thuisbatterij te berekenen op basis van:
- het batterijvermogen (laad/ontlaadvermogen)
- de actuele elektriciteitsprijs
- de tijdsperiode die je wilt analyseren

Het script leest data uit InfluxDB, berekent per kwartier de kosten/opbrengst en schrijft de resultaten weer terug als een measurement genaamd `battery_revenue`.

Belangrijk:
- lokaal staat de configuratie in `.env`
- die file mag niet in git terechtkomen
- de projectroot bevat de echte app; er is geen extra `src`-map nodig

Gebruik lokaal:

```bash
uv run python battery_revenue.py --days 7 --every-minutes 0 --dry-run --show
```

Gebruik in Docker:

```bash
docker compose up --build -d
```

Configuratie:
- `.env` bevat de standaardwaarden voor InfluxDB en de loopinstellingen
- in `docker-compose.yml` worden sommige waarden overschreven zodat de container correct communiceert met de juiste service in Docker
- het effect is dat dezelfde settings zowel lokaal op de Mac als in Docker kunnen werken
- `ENERGY_TAX_EUR_KWH` (standaard `0.1065`, tarief 2027): energiebelasting in EUR/kWh, incl. btw, die bij de marktprijs (al incl. btw) uit `energy_prices` wordt opgeteld. Kosten, opbrengst en winst rekenen met marktprijs + energiebelasting.
- `FEED_IN_COST_EUR_KWH` (standaard `0.0`): terugleverkosten in EUR/kWh. Zonder salderen is de terugleverprijs f = marktprijs − deze kosten.

Kosten en opbrengsten (measurement `energy_costs`, per kwartier, voor het Grafana-dashboard Overzicht), volgens de regels van dat moment: **met salderen t/m 31-12-2026** (energiebelasting € 0,11085, terugleverprijs = afnameprijs), **zonder salderen vanaf 2027**:

- `net_cost_eur`: afname × (marktprijs + energiebelasting) − teruglevering × terugleverprijs
- `solar_revenue_eur`: direct zelf gebruikte zon × (marktprijs + energiebelasting) + de rest × terugleverprijs, alsof er geen batterij is (zo telt het niet dubbel met de batterijwinst)
- `car_cost_eur`: geladen × (marktprijs + energiebelasting); zit al in `net_cost_eur`
- `import_kwh`, `export_kwh`, `solar_kwh`, `solar_self_kwh`, `car_kwh`, `house_kwh`

Winst (velden in measurement `battery_revenue`). Grafana toont `profit_verschoven_eur`:
- `profit_zonder_saldering_eur`: alleen ter vergelijking, altijd met de regels van 2027: (Gi′ − Gi) × a − (Ge′ − Ge) × f, met a = marktprijs + energiebelasting. Gi/Ge is de werkelijke afname/teruglevering, Gi′/Ge′ wat het net zonder batterij had gedaan.
- `profit_verschoven_eur`: de winst volgens de regels van dat moment, waarbij de laadkosten pas meetellen als de stroom de batterij verlaat (naar verhouding van de daling van het laadniveau). Laden op dag 1 en ontladen op dag 2 geeft dan geen verlies op dag 1. Van leeg tot leeg is de som gelijk aan de gewone winst.
- `stored_cost_eur`: laadkosten die nog in de batterij zitten, aan het eind van het kwartier. Een volgende berekening begint met deze stand; ontbreekt die, dan begint de telling als de batterij leeg is.
- `cost_eur`, `revenue_eur`: wat laden kostte en ontladen opbracht tegen prijs a; Grafana berekent hieruit de gemiddelde prijzen.
- `gi_kwh`, `ge_kwh`, `gi_zonder_batt_kwh`, `ge_zonder_batt_kwh`: de energie per kwartier achter die berekening. Deze wordt per minuut berekend en per kwartier opgeteld, omdat afname en teruglevering binnen één kwartier allebei kunnen voorkomen.

Oude punten in InfluxDB (tot de opschoning) hebben ook nog `profit_eur` en `profit_saldering_eur`; die worden niet meer geschreven.

## Commando's

```bash
# lokaal (altijd uv run; .env zet RUN_EVERY_MINUTES en INFLUX_URL, let op welke InfluxDB dat is)
uv run python battery_revenue.py --days 3 --every-minutes 0 --show --dry-run   # één keer, met tabel, schrijft niets

# op de Pi, in ~/battery-revenue
git pull && docker compose up --build -d
docker logs -f --tail 50 battery-revenue
```

Na het verplaatsen van de map klopt het pad in `.venv` niet meer ("No module named 'pandas'"):
`rm -rf .venv && uv sync`.

docker logs -f --tail 50 battery-revenue
git pull
scp .env pi@raspberrypi400.local:~/battery-revenue/.env
docker compose up --build -d
uv run python battery_revenue.py --days 3 --every-minutes 0 --show --dry-run   # eenmalige dry-run met tabel, schrijft niets
uv run python battery_revenue.py --days 3 --every-minutes 1 --show --dry-run   # service-modus lokaal, elke minuut
uv run python battery_revenue.py --days 3 --dry-run --plot --every-minutes 0   # eenmalige dry-run met grafiek (--plot plot.png slaat hem op)
uv run python battery_revenue.py --days 3 --dry-run --serve-port 8050 --every-minutes 1   # grafiek in de browser op http://localhost:8050/
python battery_revenue.py --every-minutes 15 --days 3   # standaard run IN de Docker-container op de Pi (schrijft naar InfluxDB); lokaal: uv run
ssh pi@raspberrypi400.local 'cd ~/battery-revenue && git pull && docker compose up --build -d && docker logs -f --tail 50 battery-revenue'   # Pi bijwerken vanaf de Mac (Ctrl+C stopt alleen het meekijken)

# Lokaal altijd `uv run python ...` gebruiken: uv kiest zelf de .venv van deze map, ook als in de terminal
# nog een andere omgeving actief is. Kale `python ...` werkt alleen als .venv van deze map geactiveerd is.
#
# "ModuleNotFoundError: No module named 'pandas'" na het hernoemen/verplaatsen van de map
# (zoals battery -> battery-revenue op 2026-11-28): de .venv heeft het oude pad nog ingebakken.
rm -rf .venv && uv sync                       # .venv opnieuw aanmaken (veilig: uv.lock bepaalt de inhoud)
deactivate; source .venv/bin/activate         # in een terminal waar de oude omgeving nog actief is
echo $VIRTUAL_ENV; which python               # controleren welke omgeving/Python de terminal gebruikt
# VS Code: Cmd+Shift+P -> "Python: Select Interpreter" -> battery-revenue/.venv/bin/python, daarna een nieuwe terminal.

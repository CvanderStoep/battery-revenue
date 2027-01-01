#!/usr/bin/env python3
"""
Opbrengst thuisbatterij per kwartier en per dag.

Gerekend wordt met de regels van dat moment (zie tarieven): met salderen t/m 2026,
zonder salderen vanaf 2027-01-01:
  winst = (Gi' - Gi) * a - (Ge' - Ge) * f
  a = marktprijs + energiebelasting, f = terugleverprijs (bij salderen gelijk aan a),
  Gi/Ge = werkelijke afname/teruglevering, Gi'/Ge' = zonder batterij.

Daarnaast de winst met verschoven laadkosten: wat laden kostte, telt pas mee
als de stroom uit de batterij gaat (zie winst_met_voorraad).

Ook berekend, voor het Grafana-dashboard Overzicht (measurement 'energy_costs'):
nettokosten van het net, opbrengst van de zon en laadkosten van de auto
(zie kosten_per_kwartier).

Bronnen (Home Assistant -> InfluxDB 2.x):
  - sensor.plug_in_battery_power                          vermogen batterij (W)
  - sensor.plug_in_battery_state_of_charge                laadniveau batterij (%)
  - energy_prices (geschreven door ev-charging)           prijs EUR/kWh (per uur)

  - zonnepanelen, netmeting (Tibber Pulse) en laadpaal    vermogen (W)

Resultaat wordt teruggeschreven als measurements 'battery_revenue' en
'energy_costs' voor Grafana.

Installeren:  pip install influxdb-client pandas
Draaien:      python battery_revenue.py --days 7 --dry-run
"""
import argparse
import os
import time
import warnings

import pandas as pd
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.warnings import MissingPivotFunction
from influxdb_client.client.write_api import SYNCHRONOUS

warnings.simplefilter("ignore", MissingPivotFunction)

# Lees .env automatisch als python-dotenv geïnstalleerd is (handig op de Mac).
# Bestaande omgevingsvariabelen winnen, dus in Docker blijven de compose-waarden gelden.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# --------------------------------------------------------------------------
# CONFIG
# --------------------------------------------------------------------------
INFLUX_URL = os.getenv("INFLUX_URL", "")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "home")

BUCKET_SOURCE = os.getenv("INFLUX_BUCKET", "localdatadb2")
BUCKET_TARGET = os.getenv("INFLUX_BUCKET_TARGET", BUCKET_SOURCE)

# Flux-filters per signaal.
# Home Assistant schrijft: tag entity_id (zonder "sensor."), field "value".
FILTER_BATTERY = 'r.entity_id == "plug_in_battery_power" and r._field == "value"'
FILTER_SOC = 'r.entity_id == "plug_in_battery_state_of_charge" and r._field == "value"'
# Uurprijzen, geschreven door ev-charging; dezelfde bron als de prijsgrafieken in Grafana. Niet de prijssensor
# van Home Assistant: die bleef op 9 en 10-12-2026 uren op een oude prijs staan.
FILTER_PRICE = 'r._measurement == "energy_prices" and r._field == "price"'
# Zonnepanelen komen niet uit HA maar uit een eigen measurement (in W).
# De logger schrijft soms nep-punten (16880 W); boven 4000 W kan niet.
FILTER_SOLAR = 'r._measurement == "solarpanel" and r._field == "power" and r._value < 4000.0'
# Netmeting (Tibber Pulse op de P1-poort), beide in W en altijd >= 0:
# Gi = afname van het net, Ge = teruglevering aan het net.
FILTER_GRID_IMPORT = 'r.entity_id == "tibber_pulse_scheepmakersingel_1_power" and r._field == "value"'
FILTER_GRID_EXPORT = 'r.entity_id == "tibber_pulse_scheepmakersingel_1_power_production" and r._field == "value"'
# Laadvermogen auto (laadpaal via HA), in W.
FILTER_CAR = 'r.entity_id == "marielle_van_ooi_charge_power" and r._field == "value"'

POWER_TO_W = 1.0            # 1.0 als de sensor in W meet, 1000 bij kW
CHARGE_IS_POSITIVE = True   # True: positief vermogen = laden, negatief = ontladen

# energy_prices bevat de marktprijs incl. btw; energiebelasting (ook incl. btw)
# komt erbij (EUR/kWh).
ENERGY_TAX = float(os.getenv("ENERGY_TAX_EUR_KWH", "0.1065"))  # tarief 2027 incl. btw
# Zonder salderen: terugleverprijs f = marktprijs - terugleverkosten (EUR/kWh).
FEED_IN_COST = float(os.getenv("FEED_IN_COST_EUR_KWH", "0.0"))
# Salderen gold t/m 31-12-2026: teruglevering telde toen tegen dezelfde prijs als afname,
# met de energiebelasting van 2026 (0,0916 excl. btw).
ENERGY_TAX_2026 = 0.11085

# Winst met verschoven laadkosten: tot en met dit laadniveau (%) is de batterij leeg.
SOC_LEEG = 1.0
# Minder laden dan dit per kwartier (kWh) is stand-by, geen echte laadbeurt.
STANDBY_KWH = 0.02

TIMEZONE = "Europe/Amsterdam"
EINDE_SALDEREN = pd.Timestamp("2027-01-01", tz=TIMEZONE)
# --------------------------------------------------------------------------

print(f"Influx: {INFLUX_URL} | org={INFLUX_ORG} | bucket={BUCKET_SOURCE}")


def flux(filter_expr: str, fn: str, days: int) -> str:
    """
    Brengt een signaal naar een vast kwartierraster. Home Assistant schrijft
    alleen bij een wijziging, dus de laatste waarde blijft gelden tot er een
    nieuwe komt.
      - "mean": eerst naar 1 minuut (waarde vasthouden), dan gemiddelde per
        kwartier = tijdgewogen gemiddeld vermogen.
      - "last": laatste waarde per kwartier, vasthouden bij gaten (prijs).
      - "minute": alleen het 1-minuutraster (waarde vasthouden), voor de
        berekening zonder salderen.
    """
    head = f'''
from(bucket: "{BUCKET_SOURCE}")
  |> range(start: -{days + 2}d)
  |> filter(fn: (r) => {filter_expr})
'''
    if fn == "minute":
        body = '''
  |> aggregateWindow(every: 1m, fn: last, createEmpty: true, timeSrc: "_start")
  |> fill(usePrevious: true)
'''
    elif fn == "mean":
        body = '''
  |> aggregateWindow(every: 1m, fn: last, createEmpty: true, timeSrc: "_start")
  |> fill(usePrevious: true)
  |> aggregateWindow(every: 15m, fn: mean, createEmpty: false, timeSrc: "_start")
'''
    else:
        body = '''
  |> aggregateWindow(every: 15m, fn: last, createEmpty: true, timeSrc: "_start")
  |> fill(usePrevious: true)
'''
    return head + body + '  |> keep(columns: ["_time", "_value"])\n'


def query_series(client: InfluxDBClient, query: str, name: str) -> pd.Series:
    df = client.query_api().query_data_frame(query, org=INFLUX_ORG)
    if isinstance(df, list):
        df = pd.concat(df) if df else pd.DataFrame()
    if df.empty:
        return pd.Series(name=name, dtype=float)
    s = df.set_index("_time")["_value"].astype(float)
    s.index = pd.to_datetime(s.index, utc=True)
    s = s[~s.index.duplicated(keep="last")]
    s.name = name
    return s


def energie_per_kwartier(minuut: pd.DataFrame) -> pd.DataFrame:
    """
    Energie per kwartier (kWh), per minuut berekend en dan opgeteld. Per minuut
    omdat laden/ontladen en afname/teruglevering binnen één kwartier allebei
    kunnen voorkomen; eerst per kwartier netto nemen zou dat wegstrepen. Een
    lopend kwartier telt alleen de minuten die al voorbij zijn.

    minuut: kolommen batt_w, gi_w, ge_w (W, één rij per minuut).
    Geeft per kwartier:
      charged_kwh, discharged_kwh            batterij (alleen batt_w nodig)
      gi_kwh, ge_kwh                         net, werkelijk
      gi_zonder_batt_kwh, ge_zonder_batt_kwh net zonder batterij
    De netkolommen tellen alleen minuten waarin batterij én net bekend zijn.
    """
    b = minuut["batt_w"] * POWER_TO_W / 1000 / 60      # kWh per minuut, + = laden
    if not CHARGE_IS_POSITIVE:
        b = -b
    compleet = minuut[["batt_w", "gi_w", "ge_w"]].notna().all(axis=1)
    gi = (minuut["gi_w"] / 1000 / 60).where(compleet)
    ge = (minuut["ge_w"] / 1000 / 60).where(compleet)
    n_zonder = gi - ge - b                              # N' = N + Bd - Bc
    out = pd.DataFrame({
        "charged_kwh": b.clip(lower=0),
        "discharged_kwh": (-b).clip(lower=0),
        "gi_kwh": gi,
        "ge_kwh": ge,
        "gi_zonder_batt_kwh": n_zonder.clip(lower=0),
        "ge_zonder_batt_kwh": (-n_zonder).clip(lower=0),
    })
    return out.resample("15min").sum(min_count=1)


def tarieven(markt: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Prijs voor afname (a) en teruglevering (f) in EUR/kWh, volgens de regels die op dat moment golden."""
    salderen = pd.Series(markt.index < EINDE_SALDEREN, index=markt.index)
    a = markt + ENERGY_TAX
    a = a.where(~salderen, markt + ENERGY_TAX_2026)
    return a, (markt - FEED_IN_COST).where(~salderen, a)


def kosten_per_kwartier(minuut: pd.DataFrame, prijs_markt: pd.Series) -> pd.DataFrame:
    """
    Kosten en opbrengsten per kwartier (EUR en kWh), met a en f uit tarieven(). Net als in
    energie_per_kwartier eerst per minuut, dan opgeteld.

    minuut: kolommen batt_w, gi_w, ge_w, solar_w, car_w (W, één rij per minuut).
    prijs_markt: marktprijs per kwartier (EUR/kWh).
      net_cost_eur       afname x a - teruglevering x f
      solar_revenue_eur  direct zelf gebruikt x a + rest x f, alsof er geen batterij
                         is; wat de batterij daar bovenop oplevert, zit al in de
                         batterijwinst en telt zo niet dubbel
      car_cost_eur       geladen x a (deel van net_cost_eur, geen extra bedrag)
      house_kwh          net + zon - batterij - auto
    Een kolom blijft leeg (NaN) zolang een benodigd signaal ontbreekt.
    """
    kwh = minuut / 1000 / 60
    b = kwh["batt_w"] * POWER_TO_W * (1 if CHARGE_IS_POSITIVE else -1)      # + = laden
    zon = kwh["solar_w"].clip(lower=0)
    verbruik = (kwh["gi_w"] - kwh["ge_w"] + zon - b).clip(lower=0)          # huis + auto
    q = pd.DataFrame({
        "import_kwh": kwh["gi_w"],
        "export_kwh": kwh["ge_w"],
        "solar_kwh": zon,
        "solar_self_kwh": zon.where(zon < verbruik, verbruik).where(zon.notna() & verbruik.notna()),
        "car_kwh": kwh["car_w"],
        "house_kwh": (verbruik - kwh["car_w"]).clip(lower=0),
    }).resample("15min").sum(min_count=1)
    markt = prijs_markt.reindex(q.index)
    a, f = tarieven(markt)
    q["net_cost_eur"] = q["import_kwh"] * a - q["export_kwh"] * f
    q["solar_revenue_eur"] = q["solar_self_kwh"] * a + (q["solar_kwh"] - q["solar_self_kwh"]) * f
    q["car_cost_eur"] = q["car_kwh"] * a
    return q


def maak_punten(measurement: str, df: pd.DataFrame) -> list[Point]:
    """Eén InfluxDB-punt per rij; lege waarden (NaN) worden overgeslagen."""
    points = []
    for ts, r in df.iterrows():
        velden = {k: float(v) for k, v in r.items() if pd.notna(v)}
        if velden:
            p = Point(measurement).time(ts.to_pydatetime(), WritePrecision.S)
            for k, v in velden.items():
                p = p.field(k, v)
            points.append(p)
    return points


def winst_met_voorraad(df: pd.DataFrame, voorraad: float | None) -> pd.DataFrame:
    """
    Winst per kwartier waarbij de laadkosten pas meetellen als de stroom de
    batterij verlaat. Laden zet de kosten in de voorraad (EUR). Daalt het
    laadniveau, dan gaat hetzelfde deel van de voorraad eruit als kosten; is de
    batterij leeg, dan alles. Laad- en stand-byverlies zit daar dus in.
    Over een periode van leeg tot leeg is de som gelijk aan de gewone winst.

    df: kolommen charged_kwh, discharged_kwh, winst (EUR, gewone winst),
        soc_begin, soc_eind (%), één rij per kwartier.
    voorraad: laadkosten in de batterij vóór de eerste rij; None = onbekend, dan
        begint de telling pas als de batterij leeg is (eerdere rijen blijven NaN).
    """
    winst, stand = [], []
    kolommen = ["charged_kwh", "discharged_kwh", "winst", "soc_begin", "soc_eind"]
    for geladen, ontladen, gewoon, begin, eind in df[kolommen].itertuples(index=False):
        if voorraad is None:
            winst.append(float("nan"))
            stand.append(float("nan"))
            if eind <= SOC_LEEG and geladen < STANDBY_KWH:
                voorraad = 0.0                          # leeg: vanaf het volgende kwartier bekend
            continue
        gewoon = 0.0 if pd.isna(gewoon) else gewoon     # geen netdata: ook in de gewone winst niet geteld
        if geladen >= ontladen:
            voorraad -= gewoon                          # laden: kosten naar de voorraad
            w = 0.0
        else:
            w = gewoon                                  # ontladen: opbrengst
        if eind <= SOC_LEEG and (eind < begin or geladen < STANDBY_KWH):
            deel = 1.0
        elif eind < begin:
            deel = (begin - eind) / begin
        else:
            deel = 0.0                                  # ook als het laadniveau onbekend is
        w -= voorraad * deel
        voorraad -= voorraad * deel
        winst.append(w)
        stand.append(voorraad)
    return pd.DataFrame({"profit_verschoven_eur": winst, "stored_cost_eur": stand}, index=df.index, dtype=float)


def lees_voorraad(client: InfluxDBClient, tijd: pd.Timestamp) -> float | None:
    """Voorraad (EUR) van het laatste kwartier vóór `tijd` uit een eerdere berekening, anders None."""
    q = f'''
from(bucket: "{BUCKET_TARGET}")
  |> range(start: {(tijd - pd.Timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")}, stop: {tijd.strftime("%Y-%m-%dT%H:%M:%SZ")})
  |> filter(fn: (r) => r._measurement == "battery_revenue" and r._field == "stored_cost_eur")
  |> last()
  |> keep(columns: ["_time", "_value"])
'''
    s = query_series(client, q, "stored_cost_eur").dropna()
    return None if s.empty else float(s.iloc[-1])


def run(args) -> None:
    """Eén berekening over de laatste `args.days` dagen."""
    with InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=60_000) as client:
        # Batterij en net per minuut (nodig voor 'zonder salderen');
        # het kwartiergemiddelde volgt daar zelf uit.
        batt_m = query_series(client, flux(FILTER_BATTERY, "minute", args.days), "batt_w")
        gi_m = query_series(client, flux(FILTER_GRID_IMPORT, "minute", args.days), "gi_w")
        ge_m = query_series(client, flux(FILTER_GRID_EXPORT, "minute", args.days), "ge_w")
        soc = query_series(client, flux(FILTER_SOC, "last", args.days), "soc_eind")
        price = query_series(client, flux(FILTER_PRICE, "last", args.days), "price_market")
        solar_m = query_series(client, flux(FILTER_SOLAR, "minute", args.days), "solar_w")
        car_m = query_series(client, flux(FILTER_CAR, "minute", args.days), "car_w")
        solar, car = solar_m.resample("15min").mean(), car_m.resample("15min").mean()

        for s in (batt_m, soc, price, solar_m, gi_m, ge_m, car_m):
            if s.dropna().empty:
                print(f"  {s.name}: GEEN data")
            else:
                first = s.dropna().index.min().tz_convert(TIMEZONE)
                print(f"  {s.name}: data vanaf {first:%Y-%m-%d %H:%M}")

        minuut = pd.concat([batt_m, gi_m, ge_m], axis=1, sort=True)
        kwartier = minuut.resample("15min").mean()       # tijdgewogen gemiddeld vermogen
        batt, gi, ge = kwartier["batt_w"], kwartier["gi_w"], kwartier["ge_w"]
        energie = energie_per_kwartier(minuut)

        df = pd.concat([batt, price], axis=1, sort=True).dropna()
        if df.empty:
            raise SystemExit(
                "Geen data gevonden: controleer INFLUX_BUCKET en de filters in het CONFIG-blok."
            )
        start = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=args.days)
        df = df[df.index >= start].copy()
        # Zon en net alleen ter informatie (--show): pas na dropna toevoegen,
        # zodat een gat in die data de berekening niet beïnvloedt.
        for s in (solar, gi, ge, car):
            df[s.name] = s.reindex(df.index)

        df = df.join(energie)

        kosten = kosten_per_kwartier(
            pd.concat([batt_m, gi_m, ge_m, solar_m, car_m], axis=1, sort=True), price)
        kosten = kosten[kosten.index >= start]

        # Kosten van laden en opbrengst van ontladen tegen prijs a (voor de gemiddelde prijzen in Grafana).
        df["price"], df["price_feed_in"] = tarieven(df["price_market"])     # a, f
        df["cost_eur"] = df["charged_kwh"] * df["price"]
        df["revenue_eur"] = df["discharged_kwh"] * df["price"]

        # Minder afname tegen a, minder teruglevering tegen f.
        # Kwartieren zonder netdata blijven leeg (NaN) en worden niet geschreven.
        minder_afname = df["gi_zonder_batt_kwh"] - df["gi_kwh"]
        minder_terug = df["ge_zonder_batt_kwh"] - df["ge_kwh"]
        df["winst"] = minder_afname * df["price"] - minder_terug * df["price_feed_in"]
        # Ter vergelijking: altijd met de regels van 2027, ook voor 2026 (niet in Grafana).
        df["profit_zonder_saldering_eur"] = (
            minder_afname * (df["price_market"] + ENERGY_TAX)
            - minder_terug * (df["price_market"] - FEED_IN_COST)
        )

        # Winst met verschoven laadkosten; laadniveau aan het begin = eind van het vorige kwartier.
        df["soc_eind"] = soc.reindex(df.index)
        df["soc_begin"] = soc.shift(1).reindex(df.index)
        voorraad = lees_voorraad(client, df.index[0])
        df = df.join(winst_met_voorraad(df, voorraad))
        if voorraad is None:
            eerste = df["stored_cost_eur"].first_valid_index()
            print("  Verschoven winst: geen eerdere voorraad, " + (
                "batterij is in deze periode niet leeg geweest: niet berekend" if eerste is None
                else f"telt vanaf {eerste.tz_convert(TIMEZONE):%Y-%m-%d %H:%M} (batterij leeg)"))

        cols = ["charged_kwh", "discharged_kwh", "cost_eur", "revenue_eur", "profit_zonder_saldering_eur",
                "profit_verschoven_eur", "stored_cost_eur",
                "gi_kwh", "ge_kwh", "gi_zonder_batt_kwh", "ge_zonder_batt_kwh"]
        local = df.tz_convert(TIMEZONE)

        if args.show:
            with pd.option_context("display.max_rows", None, "display.width", 250):
                print("\nKwartierdata (lokale tijd, tijd = begin van het kwartier):")
                print(local[["solar_w", "gi_w", "ge_w", "car_w", "batt_w", "price_market", "price"]
                            + cols].round(4).to_string())
        dagcols = ["charged_kwh", "discharged_kwh", "gi_kwh", "ge_kwh",
                   "gi_zonder_batt_kwh", "ge_zonder_batt_kwh", "profit_zonder_saldering_eur",
                   "profit_verschoven_eur"]
        daily = local.groupby(local.index.date)[dagcols].sum()
        daily["stored_cost_eur"] = local.groupby(local.index.date)["stored_cost_eur"].last()
        with pd.option_context("display.width", 250):
            print()
            print(daily.round(3).to_string())
        print(f"\nWinst zonder salderen: {daily['profit_zonder_saldering_eur'].sum():6.2f} EUR "
              f"(energiebelasting {ENERGY_TAX:.4f}, terugleverkosten {FEED_IN_COST:.4f} EUR/kWh)")
        print(f"Volgens de regels van dat moment, met verschoven laadkosten: {daily['profit_verschoven_eur'].sum():6.2f} EUR "
              f"(nog in de batterij: {df['stored_cost_eur'].iloc[-1]:.2f} EUR)")
        kosten_lokaal = kosten.tz_convert(TIMEZONE)
        with pd.option_context("display.width", 250):
            print("\nKosten en opbrengsten per dag:")
            print(kosten_lokaal.groupby(kosten_lokaal.index.date).sum().round(3).to_string())

        if args.dry_run:
            return

        points = maak_punten("battery_revenue", df[cols]) + maak_punten("energy_costs", kosten)
        client.write_api(write_options=SYNCHRONOUS).write(
            bucket=BUCKET_TARGET, org=INFLUX_ORG, record=points
        )
        print(f"{len(points)} punten geschreven naar '{BUCKET_TARGET}'.")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=int(os.getenv("LOOKBACK_DAYS", "7")),
                    help="aantal dagen terug (env: LOOKBACK_DAYS)")
    ap.add_argument("--dry-run", action="store_true", help="niet naar InfluxDB schrijven")
    ap.add_argument("--show", action="store_true", help="print alle kwartierwaarden (ter controle)")
    ap.add_argument("--every-minutes", type=int, default=int(os.getenv("RUN_EVERY_MINUTES", "0")),
                    help="0 = één keer draaien; >0 = blijven draaien en elke N minuten herhalen "
                         "(env: RUN_EVERY_MINUTES)")
    args = ap.parse_args()

    if args.every_minutes <= 0:
        run(args)
        return

    print(f"Service-modus: elke {args.every_minutes} min, laatste {args.days} dagen.", flush=True)
    while True:
        try:
            run(args)
        except (Exception, SystemExit) as e:   # een fout mag de container niet stoppen
            print(f"Fout: {e}", flush=True)
        time.sleep(args.every_minutes * 60)


if __name__ == "__main__":
    main()
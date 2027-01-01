#!/usr/bin/env python3
"""
Eenmalig: vult energy_costs, battery_revenue en energy_prices voor 2026 aan, van vóór de metingen in
InfluxDB begonnen (17-11-2026 19:15). Hoort niet bij de container.

Bron: uurstatistieken van Home Assistant (CSV, zie BRONNEN) en het zonnevermogen in InfluxDB. Elk uur wordt
in vier gelijke kwartieren geschreven, zodat de dashboards geen verschil zien met de echte kwartiercijfers.
Het is een benadering: binnen een uur is niet bekend wat tegelijk gebeurde.

Zonder --doel wordt niets geschreven. Het doel is bewust los van INFLUX_URL (daar komt de zon vandaan): de zware
jaarquery hoort op de Mac te draaien, niet op de Pi.
  INFLUX_URL=http://127.0.0.1:8086 uv run python eenmalig/historie_2026.py stat.csv [--doel http://127.0.0.1:8086]
Volgorde: dit script, dan battery_revenue.py over de periode vanaf 17-11-2026 (die heeft de prijzen nodig die hier
geschreven worden), dan dit script nog een keer (voor de verschoven winst tot 3-12-2026).
Terugdraaien: punten van vóór 2026-11-17T18:00:00Z uit de drie measurements verwijderen.
"""
import argparse
import sys
from pathlib import Path

import pandas as pd
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import battery_revenue as b  # noqa: E402

# naam in de CSV -> statistic_id; kolommen CSV: n,ts,mean,state,sum (tabel 'statistics', alleen lezen)
BRONNEN = {
    "auto_w": "sensor.marielle_van_ooi_charge_power", "meter": "sensor.marielle_van_ooi_energy_meter",
    "prijs": "sensor.energyzero_today_energy_current_hour_price",
    "imp": "sensor.tibber_pulse_scheepmakersingel_1_last_meter_consumption",
    "exp": "sensor.tibber_pulse_scheepmakersingel_1_last_meter_production",
    "bi": "sensor.plug_in_battery_energy_import", "be": "sensor.plug_in_battery_energy_export",
    "soc": "sensor.plug_in_battery_state_of_charge",
}
BEGIN = pd.Timestamp("2025-12-31 23:00", tz="UTC")           # 1 januari 2026, Nederlandse tijd
EIND = pd.Timestamp("2026-11-17 18:00", tz="UTC")            # daarna echte kwartiercijfers
EIND_PRIJS = pd.Timestamp("2026-11-28 23:00", tz="UTC")      # daarna schrijft ev-charging de prijzen
VERSCHOVEN_LIVE = pd.Timestamp("2026-12-03 19:15", tz="UTC")  # vanaf hier bestaat profit_verschoven_eur


def zon_per_uur(client) -> pd.Series:
    """Opgewekt per uur (kWh). Gaten van de logger: stijging van de dagteller, verdeeld als op de dagen eromheen."""
    def q(veld, fn):
        return b.query_series(client, f'''from(bucket: "{b.BUCKET_SOURCE}")
  |> range(start: 2025-12-31T23:00:00Z, stop: 2026-12-31T23:00:00Z)
  |> filter(fn: (r) => r._measurement == "solarpanel" and r._field == "{veld}" and r._value < 4000.0)
  |> aggregateWindow(every: 1h, fn: {fn}, createEmpty: false, timeSrc: "_start")
  |> keep(columns: ["_time", "_value"])''', veld)
    zon, teller = q("power", "mean") / 1000, q("power today", "last")
    uren = pd.date_range(BEGIN, zon.index[-1], freq="h")
    zon = zon.reindex(uren)
    gat = zon.isna()
    for _, g in gat[gat].groupby([(~gat).cumsum()[gat], gat[gat].index.date]):
        dag = teller[teller.index.date == g.index[0].date()]
        voor, na = dag[dag.index < g.index[0]], dag[dag.index > g.index[-1]]
        erbij = (na.iloc[0] if len(na) else 0) - (voor.iloc[-1] if len(voor) else 0)
        buurt = zon[g.index[0] - pd.Timedelta("7D"):g.index[-1] + pd.Timedelta("7D")]
        vorm = buurt.groupby(buurt.index.hour).mean().reindex(g.index.hour).fillna(0).to_numpy()
        zon[g.index] = vorm / vorm.sum() * erbij if 0 < erbij < 40 and vorm.sum() > 0.05 else 0.0
        if 0 < erbij < 40 and vorm.sum() > 0.05:
            print(f"  zon: gat {g.index[0]:%d-%m %H:%M} ({len(g)} uur) gevuld met {erbij:.1f} kWh")
    return zon


def lees_uren(pad: str, zon: pd.Series) -> pd.DataFrame:
    ruw = pd.read_csv(pad)
    ruw["t"] = pd.to_datetime(ruw.ts, unit="s", utc=True)
    uren = pd.date_range(BEGIN, zon.index[-1], freq="h")

    def s(n, kolom):
        x = ruw[ruw.n == n].drop_duplicates("t", keep="last").set_index("t")[kolom].astype(float)
        return x.diff().reindex(uren) if kolom != "mean" else x.reindex(uren)

    u = pd.DataFrame({"imp": s("imp", "sum"), "exp": s("exp", "sum"), "auto": s("auto_w", "mean") / 1000,
                      "meter": s("meter", "state"), "bi": s("bi", "sum"), "be": s("be", "sum"),
                      "soc": s("soc", "mean"), "markt": s("prijs", "mean").ffill().bfill(), "zon": zon})
    # Home Assistant lag stil: tellers staan uren op 0 en springen daarna. Verdeel die sprong over de storing.
    stil = u.imp.fillna(0) + u.exp.fillna(0) == 0
    for _, g in stil[stil].groupby((~stil).cumsum()[stil]):
        if len(g) < 2 or g.index[-1] >= uren[-1]:
            continue
        rij = pd.date_range(g.index[0] - pd.Timedelta("1h"), g.index[-1] + pd.Timedelta("1h"), freq="h")
        rij = rij[rij >= BEGIN]
        for k in ("imp", "exp", "bi", "be"):
            u.loc[rij, k] = u.loc[rij, k].sum() / len(rij)
        vermogen = u.auto.get(rij[0], 0.0)
        rest = u.meter.reindex(rij[1:].union([rij[-1] + pd.Timedelta("1h")])).sum()
        for t in rij[1:]:                                    # laden ging door tot de meterstand bereikt was
            u.loc[t, "auto"] = min(vermogen, rest)
            rest -= u.loc[t, "auto"]
        print(f"  storing {rij[0]:%d-%m %H:%M} t/m {rij[-1]:%d-%m %H:%M} UTC: net {u.imp[rij].sum():.1f} kWh, "
              f"auto {u.auto[rij].sum():.1f} kWh")
    return u.fillna({k: 0.0 for k in ("imp", "exp", "auto", "bi", "be", "zon")})


def bereken(u: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Zelfde formules als battery_revenue.py, maar per uur. Geeft (energy_costs, battery_revenue)."""
    a, f = b.tarieven(u.markt)
    netto = u.imp - u.exp - (u.bi - u.be)                    # net zonder batterij
    overschot = (-netto).clip(lower=0)
    ge_zonder = pd.concat([u.exp, pd.concat([u.exp + u.bi, overschot], axis=1).min(axis=1)], axis=1).max(axis=1)
    gi_zonder = (netto + ge_zonder).clip(lower=0)
    zelf = (u.zon - ge_zonder).clip(lower=0)
    k = pd.DataFrame({"import_kwh": u.imp, "export_kwh": u.exp, "solar_kwh": u.zon, "solar_self_kwh": zelf,
                      "car_kwh": u.auto, "house_kwh": (netto + u.zon - u.auto).clip(lower=0),
                      "net_cost_eur": u.imp * a - u.exp * f,
                      "solar_revenue_eur": zelf * a + (u.zon - zelf) * f, "car_cost_eur": u.auto * a})
    r = pd.DataFrame({"charged_kwh": u.bi, "discharged_kwh": u.be, "cost_eur": u.bi * a, "revenue_eur": u.be * a,
                      "winst": (gi_zonder - u.imp) * a - (ge_zonder - u.exp) * f,
                      "profit_zonder_saldering_eur": (gi_zonder - u.imp) * (u.markt + b.ENERGY_TAX)
                      - (ge_zonder - u.exp) * (u.markt - b.FEED_IN_COST),
                      "gi_kwh": u.imp, "ge_kwh": u.exp, "gi_zonder_batt_kwh": gi_zonder,
                      "ge_zonder_batt_kwh": ge_zonder})
    r = r[u.soc.first_valid_index():]
    soc = u.soc.reindex(r.index).ffill()
    r = r.join(b.winst_met_voorraad(r.assign(soc_begin=soc.shift(1).fillna(0.0), soc_eind=soc), 0.0))
    return k, r.drop(columns="winst")


def kwartieren(uur: pd.DataFrame, eind: pd.Timestamp) -> pd.DataFrame:
    """Elk uur in vier gelijke kwartieren; stored_cost_eur is een stand en blijft gelijk."""
    q = uur[uur.index < eind].copy()
    delen = [c for c in q if c != "stored_cost_eur"]
    q[delen] = q[delen] / 4
    return pd.concat([q.set_axis(q.index + pd.Timedelta(minutes=m)) for m in (0, 15, 30, 45)]).sort_index()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("csv")
    ap.add_argument("--doel", help="InfluxDB-URL om naar te schrijven; zonder deze optie alleen tonen")
    args = ap.parse_args()
    with InfluxDBClient(url=b.INFLUX_URL, token=b.INFLUX_TOKEN, org=b.INFLUX_ORG, timeout=90_000) as c:
        u = lees_uren(args.csv, zon_per_uur(c))
    k, r = bereken(u)
    for naam, d in (("energy_costs", k), ("battery_revenue", r)):
        lokaal = d[d.index < EIND].tz_convert(b.TIMEZONE)
        m = lokaal.drop(columns="stored_cost_eur", errors="ignore").groupby(lokaal.index.month).sum()
        m.loc["totaal"] = m.sum()
        print(f"\n{naam} tot {EIND:%d-%m}:\n{m.round(2).to_string()}")
    if not args.doel:
        return
    punten = b.maak_punten("energy_costs", kwartieren(k, EIND)) + b.maak_punten("battery_revenue", kwartieren(r, EIND))
    # De verschoven winst begint in de kwartiercijfers pas later; vul alleen die twee velden tot dan.
    v = kwartieren(r[["profit_verschoven_eur", "stored_cost_eur"]], VERSCHOVEN_LIVE + pd.Timedelta("1h"))
    punten += b.maak_punten("battery_revenue", v[(v.index >= EIND) & (v.index <= VERSCHOVEN_LIVE)])
    punten += [Point("energy_prices").tag("source", "energyzero").time(t.to_pydatetime(), WritePrecision.S)
               .field("price", float(p)) for t, p in u.markt[u.index < EIND_PRIJS].items()]
    with InfluxDBClient(url=args.doel, token=b.INFLUX_TOKEN, org=b.INFLUX_ORG, timeout=60_000) as c:
        w = c.write_api(write_options=SYNCHRONOUS)
        for i in range(0, len(punten), 5000):
            w.write(bucket=b.BUCKET_TARGET, org=b.INFLUX_ORG, record=punten[i:i + 5000])
    print(f"\n{len(punten)} punten geschreven naar {args.doel}")


if __name__ == "__main__":
    main()
